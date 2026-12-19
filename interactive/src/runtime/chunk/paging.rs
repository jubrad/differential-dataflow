//! Paging sealed DDIR arrangements on one Timely worker.
//!
//! # Ownership
//!
//! A trace can keep a chunk for hours. A merge needs its columns just until it
//! publishes its output. [`TraceChunk`] owns the long-lived handle. A reader
//! calls [`TraceChunk::pin`] to get an ordinary [`CorgiChunk`]. Its reference
//! count keeps the payload alive for the entire lifetime of the borrowing heap.
//!
//! ```text
//! open chunk ── settle ──► resident page ── evict ──► scratch image
//!                               │                          │
//!                            Rc clone              reload or reuse pin
//!                               └──────► CorgiChunk ◄──────┘
//! ```
//!
//! # What must hold
//!
//! * Sealing changes storage only. A reload preserves physical key order,
//!   collision hashes, timestamp lanes (including zero lanes) and signed diffs.
//! * A write publishes the image only after the complete payload is written.
//!   A read checks the length, checksum, frames and row counts before use.
//! * Compaction creates fresh outputs. An old image can never supply the
//!   advanced times of a new chunk. Dropping the last handle removes its file.
//! * Failure to read a chunk must stop the computation. The fallible methods
//!   return I/O errors. Infallible trace and operator callbacks panic.
//!
//! # What it costs
//!
//! One [`Pager`] tracks the encoded size of sealed resident payloads across
//! arrangements. It evicts in insertion order. Each cold read loads a whole
//! chunk. Overlapping pins share the read. A join can pin many inputs at once,
//! so the budget excludes active pins, operator workspace and the OS file cache.
use super::{pack, Chunk, ColTime, ColTimes, CorgiChunk, Inner, Key};
use crate::runtime::LOCAL;
use corgi::ValidatedValue;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    rc::{Rc, Weak},
};
use tempfile::{NamedTempFile, TempPath};
use timely::progress::{frontier::AntichainRef, Antichain};

thread_local! {
    static ACTIVE: RefCell<Option<Pager>> = const { RefCell::new(None) };
}

/// Worker-local accounting in logical bytes. Scratch images live until the
/// last trace handle drops. Simultaneous pins of the same image share one read.
#[derive(Clone, Copy, Debug, Default)]
pub struct Stats {
    pub resident: usize,
    pub scratch: usize,
    pub peak_scratch: usize,
    pub writes: usize,
    pub reads: usize,
}

trait Evict {
    fn spill(&self) -> io::Result<()>;
}

struct Pool {
    dir: PathBuf,
    limit: usize,
    next: Cell<u64>,
    fifo: RefCell<BTreeMap<u64, Weak<dyn Evict>>>,
    stats: Cell<Stats>,
}

/// One budget shared across all arrangements on a worker.
#[derive(Clone)]
pub struct Pager(Rc<Pool>);

impl Pager {
    /// The directory must exist and remain available for the worker's lifetime.
    pub fn new(dir: impl AsRef<Path>, bytes: usize) -> Self {
        Self(Rc::new(Pool {
            dir: dir.as_ref().to_owned(),
            limit: bytes,
            next: Cell::new(0),
            fifo: RefCell::default(),
            stats: Cell::default(),
        }))
    }

    /// Run on this worker, restoring its previous pager even on unwind.
    /// Include the worker stepping loop, not just dataflow construction.
    pub fn enter<A>(&self, run: impl FnOnce() -> A) -> A {
        struct Restore(Option<Pager>);
        impl Drop for Restore {
            fn drop(&mut self) {
                ACTIVE.replace(self.0.take());
            }
        }
        let _restore = Restore(ACTIVE.replace(Some(self.clone())));
        run()
    }

    pub fn stats(&self) -> Stats {
        self.0.stats.get()
    }

    fn update(&self, f: impl FnOnce(&mut Stats)) {
        let mut s = self.stats();
        f(&mut s);
        self.0.stats.set(s);
    }

    /// Admit a sealed chunk. Drop the oldest resident references first.
    /// This explicit entry point also works outside a worker scope.
    pub fn seal<T: ColTime>(&self, data: CorgiChunk<T, i64>) -> io::Result<TraceChunk<T>> {
        let layout = Layout::of(&data)?;
        let id = self.0.next.get();
        self.0.next.set(id + 1);
        let page = Rc::new(Page {
            id,
            layout,
            owner: self.clone(),
            state: RefCell::new(State::Resident(data)),
        });
        self.update(|s| s.resident += layout.bytes());
        // A chunk larger than the entire budget cannot benefit from evicting its neighbours.
        if layout.bytes() > self.0.limit {
            page.spill()?;
            return Ok(TraceChunk(Storage::Sealed(page)));
        }
        let item: Rc<dyn Evict> = Rc::<Page<T>>::clone(&page);
        self.0.fifo.borrow_mut().insert(id, Rc::downgrade(&item));
        while self.stats().resident > self.0.limit {
            let oldest = self
                .0
                .fifo
                .borrow()
                .first_key_value()
                .unwrap()
                .1
                .upgrade()
                .unwrap();
            oldest.spill()?;
        }
        Ok(TraceChunk(Storage::Sealed(page)))
    }
}

// All sizes and the checksum stay with the handle. No allocation depends on
// untrusted file headers. Scratch is local to this process and native-endian.
#[derive(Clone, Copy)]
struct Layout {
    rows: usize,
    keys: usize,
    vals: usize,
    width: usize,
    hashed: bool,
}

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

impl Layout {
    fn of<T>(c: &CorgiChunk<T, i64>) -> io::Result<Self> {
        Ok(Self {
            rows: c.times().len(),
            keys: c.keys().encoded().map_err(invalid)?.len(),
            vals: c.vals().encoded().map_err(invalid)?.len(),
            width: c.times().raw_lanes().len(),
            hashed: c.hashed(),
        })
    }

    fn bytes(self) -> usize {
        self.keys + self.vals + self.rows * 8 * (1 + self.width + usize::from(self.hashed))
    }

    fn write<T>(self, dir: &Path, data: &CorgiChunk<T, i64>) -> io::Result<Image> {
        let mut file = NamedTempFile::new_in(dir)?;
        let mut hash = crc32fast::Hasher::new();
        let mut send = |bytes: &[u8]| -> io::Result<()> {
            file.write_all(bytes)?;
            hash.update(bytes);
            Ok(())
        };
        send(&data.keys().encoded().map_err(invalid)?)?;
        send(&data.vals().encoded().map_err(invalid)?)?;
        if let Some(hashes) = &data.0.keys.hashes {
            send(bytemuck::cast_slice(hashes))?;
        }
        for lane in data.times().raw_lanes() {
            send(bytemuck::cast_slice(lane))?;
        }
        send(bytemuck::cast_slice(data.diffs()))?;
        file.flush()?;
        if file.as_file().metadata()?.len() != self.bytes() as u64 {
            return Err(invalid("unexpected sealed chunk size"));
        }
        Ok(Image {
            path: file.into_temp_path(),
            crc: hash.finalize(),
        })
    }

    fn load<T>(self, image: &Image) -> io::Result<CorgiChunk<T, i64>> {
        let mut file = File::open(&image.path)?;
        if file.metadata()?.len() != self.bytes() as u64 {
            return Err(invalid("truncated or oversized trace chunk"));
        }
        let mut hash = crc32fast::Hasher::new();
        let mut read = |buf: &mut [u8]| -> io::Result<()> {
            file.read_exact(buf)?;
            hash.update(buf);
            Ok(())
        };
        let mut key = vec![0u64; self.keys / 8];
        let mut val = vec![0u64; self.vals / 8];
        read(bytemuck::cast_slice_mut(&mut key))?;
        read(bytemuck::cast_slice_mut(&mut val))?;
        let mut hashes = self.hashed.then(|| vec![0i64; self.rows]);
        if let Some(ids) = &mut hashes {
            read(bytemuck::cast_slice_mut(ids))?;
        }
        let mut lanes = vec![vec![0u64; self.rows]; self.width];
        for lane in &mut lanes {
            read(bytemuck::cast_slice_mut(lane))?;
        }
        let mut diffs = vec![0i64; self.rows];
        read(bytemuck::cast_slice_mut(&mut diffs))?;
        if hash.finalize() != image.crc {
            return Err(invalid("trace chunk checksum mismatch"));
        }
        let keys = Key {
            data: ValidatedValue::from_words(key, LOCAL)
                .map_err(invalid)?
                .into(),
            hashes,
        };
        let vals = ValidatedValue::from_words(val, LOCAL).map_err(invalid)?;
        if keys.data.len() != self.rows || vals.len() != self.rows {
            return Err(invalid("trace row count mismatch"));
        }
        Ok(CorgiChunk(Rc::new(Inner {
            keys,
            vals: vals.into(),
            times: ColTimes::from_raw_lanes(lanes, self.rows),
            diffs,
        })))
    }
}

struct Image {
    path: TempPath,
    crc: u32,
}
enum State<T> {
    Resident(CorgiChunk<T, i64>),
    Spilled(Image, Weak<Inner<T, i64>>),
}

struct Page<T> {
    id: u64,
    layout: Layout,
    owner: Pager,
    state: RefCell<State<T>>,
}

impl<T> Evict for Page<T> {
    fn spill(&self) -> io::Result<()> {
        let mut state = self.state.borrow_mut();
        let State::Resident(data) = &*state else {
            return Ok(());
        };
        let image = self.layout.write(&self.owner.0.dir, data)?;
        *state = State::Spilled(image, Rc::downgrade(&data.0));
        self.owner.0.fifo.borrow_mut().remove(&self.id);
        self.owner.update(|s| {
            s.resident -= self.layout.bytes();
            s.scratch += self.layout.bytes();
            s.peak_scratch = s.peak_scratch.max(s.scratch);
            s.writes += 1;
        });
        Ok(())
    }
}

impl<T> Drop for Page<T> {
    fn drop(&mut self) {
        match self.state.get_mut() {
            State::Resident(_) => {
                self.owner.0.fifo.borrow_mut().remove(&self.id);
                self.owner.update(|s| s.resident -= self.layout.bytes());
            }
            State::Spilled(..) => self.owner.update(|s| s.scratch -= self.layout.bytes()),
        }
    }
}

enum Storage<T> {
    Open(CorgiChunk<T, i64>),
    Sealed(Rc<Page<T>>),
}

/// The arrangement owns this handle. Readers own short-lived pins.
pub struct TraceChunk<T>(Storage<T>);

impl<T> Default for TraceChunk<T> {
    fn default() -> Self {
        Self::from(CorgiChunk::default())
    }
}

impl<T> Clone for TraceChunk<T> {
    fn clone(&self) -> Self {
        match &self.0 {
            Storage::Open(c) => Self::from(c.clone()),
            Storage::Sealed(page) => Self(Storage::Sealed(Rc::clone(page))),
        }
    }
}

impl<T> From<CorgiChunk<T, i64>> for TraceChunk<T> {
    fn from(c: CorgiChunk<T, i64>) -> Self {
        Self(Storage::Open(c))
    }
}

impl<T> TraceChunk<T> {
    /// A pin keeps all the columns alive, even across eviction.
    pub fn pin(&self) -> io::Result<CorgiChunk<T, i64>> {
        let page = match &self.0 {
            Storage::Open(c) => return Ok(c.clone()),
            Storage::Sealed(page) => page,
        };
        match &mut *page.state.borrow_mut() {
            State::Resident(c) => Ok(c.clone()),
            State::Spilled(image, cached) => {
                if let Some(pin) = cached.upgrade() {
                    return Ok(CorgiChunk(pin));
                }
                let data = page.layout.load(image)?;
                page.owner.update(|s| s.reads += 1);
                *cached = Rc::downgrade(&data.0);
                Ok(data)
            }
        }
    }

    // Chunk and tactic callbacks cannot return I/O errors. Fail the worker
    // before it can emit an incomplete result or advance its frontier.
    pub(crate) fn read(&self) -> CorgiChunk<T, i64> {
        self.pin().expect("DDIR trace pin failed")
    }

    fn take(self) -> CorgiChunk<T, i64> {
        match self.0 {
            Storage::Open(data) => data,
            Storage::Sealed(_) => self.read(),
        }
    }
}

impl<T: ColTime> Chunk for TraceChunk<T> {
    type Time = T;
    const TARGET: usize = CorgiChunk::<T, i64>::TARGET;

    fn len(&self) -> usize {
        match &self.0 {
            Storage::Open(data) => data.len(),
            Storage::Sealed(page) => page.layout.rows,
        }
    }

    fn merge(a: &mut VecDeque<Self>, b: &mut VecDeque<Self>, out: &mut VecDeque<Self>) {
        let mut left = VecDeque::from([a.pop_front().unwrap().take()]);
        let mut right = VecDeque::from([b.pop_front().unwrap().take()]);
        let mut merged = VecDeque::new();
        CorgiChunk::merge(&mut left, &mut right, &mut merged);
        if let Some(rest) = left.pop_front() {
            a.push_front(rest.into());
        }
        if let Some(rest) = right.pop_front() {
            b.push_front(rest.into());
        }
        out.extend(merged.into_iter().map(Self::from));
    }

    fn extract(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<T>,
        residual: &mut Antichain<T>,
        keep: &mut VecDeque<Self>,
        ship: &mut VecDeque<Self>,
    ) {
        let Some(chunk) = input.pop_front() else {
            return;
        };
        let mut one = VecDeque::from([chunk.take()]);
        let (mut kept, mut shipped) = (VecDeque::new(), VecDeque::new());
        CorgiChunk::extract(&mut one, frontier, residual, &mut kept, &mut shipped);
        keep.extend(kept.into_iter().map(Self::from));
        ship.extend(shipped.into_iter().map(Self::from));
    }

    fn advance(
        input: &mut VecDeque<Self>,
        frontier: AntichainRef<T>,
        done: bool,
        out: &mut VecDeque<Self>,
    ) {
        let mut chunks = input.drain(..).map(Self::take).collect();
        let mut advanced = VecDeque::new();
        CorgiChunk::advance(&mut chunks, frontier, done, &mut advanced);
        input.extend(chunks.into_iter().map(Self::from));
        out.extend(advanced.into_iter().map(Self::from));
    }

    fn settle(input: &mut VecDeque<Self>, done: bool, out: &mut VecDeque<Self>) {
        let pager = ACTIVE.with_borrow(Clone::clone);
        pack(
            input,
            done,
            out,
            |run| CorgiChunk::combine(run.into_iter().map(Self::take).collect()).into(),
            |chunk, n| {
                let (left, right) = CorgiChunk::split(chunk.take(), n);
                (left.into(), right.into())
            },
            |chunk| match (chunk.0, &pager) {
                (Storage::Open(data), Some(pool)) => {
                    pool.seal(data).expect("DDIR trace spill failed")
                }
                (storage, _) => Self(storage),
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ir::Time,
        runtime::fixtures::{ints, product, unit},
    };
    use std::fs;

    fn data() -> CorgiChunk<u64, i64> {
        CorgiChunk::from_columns(
            ints([1, 2]),
            ints([10, 20]),
            [1, 2].into_iter().collect(),
            vec![1, -1],
        )
    }

    #[test]
    fn shared_pin_survives_eviction_and_releases_scratch() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = Layout::of(&data()).unwrap().bytes();
        let pool = Pager::new(dir.path(), bytes);
        let a = pool.seal(data()).unwrap();
        let retained = a.pin().unwrap();
        let b = pool.seal(data()).unwrap();
        assert_eq!(pool.stats().resident, bytes);
        assert_eq!(pool.stats().scratch, bytes);
        assert!(Rc::ptr_eq(&retained.0, &a.pin().unwrap().0));
        drop(retained);
        let alias = a.clone();
        assert_eq!(alias.len(), 2);
        assert_eq!(pool.stats().reads, 0);
        let pin = alias.pin().unwrap();
        let second = a.pin().unwrap();
        assert!(Rc::ptr_eq(&pin.0, &second.0));
        assert_eq!(pool.stats().reads, 1);
        drop((a, b, alias));
        assert_eq!(pool.stats().scratch, 0);
        assert_eq!(pool.stats().resident, 0);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
        assert_eq!(pin.diffs(), &[1, -1]);
    }

    #[test]
    fn nested_times_and_structured_keys_survive_compaction() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::new(dir.path(), 0);
        let t =
            |x, y| <Time as crate::runtime::col_times::Lanes>::from_coordinates([x, y].into_iter());
        let c = CorgiChunk::from_columns(
            product(vec![ints([9, 9, 9]), ints([2, 2, 2])]),
            unit(3),
            [t(0, 1), t(1, 0), t(1, 3)].into_iter().collect(),
            vec![1, -1, 2],
        );
        let ids = c.ids().into_owned();
        assert!(c.hashed());
        let original = pool.seal(c).unwrap();
        let mut input = VecDeque::from([original.clone()]);
        let mut advanced = VecDeque::new();
        let frontier = Antichain::from_elem(t(2, 2));
        TraceChunk::advance(&mut input, frontier.borrow(), true, &mut advanced);
        let mut result = VecDeque::new();
        pool.enter(|| TraceChunk::settle(&mut advanced, true, &mut result));
        let pin = result[0].pin().unwrap();
        assert_eq!(pin.times().to_vec(), [t(2, 3)]);
        assert_eq!(pin.diffs(), &[2]);
        assert_eq!(pin.ids().as_ref(), &ids[..1]);
        let prior = original.pin().unwrap();
        assert_eq!(prior.times().to_vec(), [t(0, 1), t(1, 0), t(1, 3)]);
        assert_eq!(prior.ids(), ids);
    }

    #[test]
    fn spill_and_pin_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::new(dir.path(), 0);
        let a = pool.seal(data()).unwrap();
        let path = dir
            .path()
            .read_dir()
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert_eq!(a.pin().err().unwrap().kind(), io::ErrorKind::InvalidData);
        fs::write(&path, &bytes[..8]).unwrap();
        assert_eq!(a.pin().err().unwrap().kind(), io::ErrorKind::InvalidData);
        assert_eq!(pool.stats().reads, 0);
        drop(a);
        dir.close().unwrap();
        assert!(pool.seal(data()).is_err());
        assert_eq!(pool.stats().resident, 0);
        assert_eq!(pool.stats().scratch, 0);
    }

    #[test]
    fn merge_reloads_only_the_cold_front_and_consolidates() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::new(dir.path(), 0);
        let mut a = VecDeque::from([pool.seal(data()).unwrap(), pool.seal(data()).unwrap()]);
        let other = CorgiChunk::from_columns(
            ints([1, 3]),
            ints([10, 30]),
            [1u64, 3].into_iter().collect(),
            vec![-1, 2],
        );
        let mut b = VecDeque::from([TraceChunk::from(other)]);
        let mut output = VecDeque::new();
        TraceChunk::merge(&mut a, &mut b, &mut output);
        assert_eq!(pool.stats().reads, 1);
        assert_eq!(a.len(), 1);
        assert_eq!(output.len(), 1);
        assert_eq!(output[0].read().ids().as_ref(), &[2]);
        assert_eq!(output[0].read().diffs(), &[-1]);
        assert_eq!(b[0].read().ids().as_ref(), &[3]);
    }
}
