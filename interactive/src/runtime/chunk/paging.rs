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
//! * Compaction can share immutable images across handles. Each handle owns
//!   its time advance. Dropping the last handle removes the scratch file.
//! * Failure to read a chunk must stop the computation. The fallible methods
//!   return I/O errors. Infallible trace and operator callbacks panic.
//!
//! # What it costs
//!
//! One [`Pager`] tracks the encoded size of sealed resident payloads across
//! arrangements. It evicts in insertion order. Sparse joins use a range index
//! to read selected frames. Other operations load the full chunk. Overlapping
//! full pins can share the read. The budget excludes frame directories, active
//! pins, operator workspace and the OS file cache.
use super::{pack, Chunk, ColTime, ColTimes, CorgiChunk, Inner, Key};
use crate::runtime::LOCAL;
use corgi::ValidatedValue;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{self, BufWriter, Cursor, Read, Seek, SeekFrom, Write},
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
    pub read_bytes: usize,
    pub write_bytes: usize,
    pub index_bytes: usize,
}

trait Evict {
    fn spill(&self) -> io::Result<()>;
}

struct Pool {
    dir: PathBuf,
    limit: usize,
    frame_bytes: usize,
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
        Self::with_frame_bytes(dir, bytes, 16 << 10)
    }

    /// Approximate the target from the mean row size. Variable-width values
    /// can exceed the target. Use usize::MAX for one frame per sealed chunk.
    pub fn with_frame_bytes(dir: impl AsRef<Path>, bytes: usize, frame_bytes: usize) -> Self {
        assert!(frame_bytes > 0);
        Self(Rc::new(Pool {
            frame_bytes,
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
            return Ok(TraceChunk(Storage::Sealed(page), None));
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
        Ok(TraceChunk(Storage::Sealed(page), None))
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

    fn write<T>(self, file: &mut impl Write, data: &CorgiChunk<T, i64>) -> io::Result<u32> {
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
        Ok(hash.finalize())
    }

    fn decode<T>(self, bytes: &[u8]) -> io::Result<CorgiChunk<T, i64>> {
        let mut file = Cursor::new(bytes);
        let mut read = |buf: &mut [u8]| file.read_exact(buf);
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

// These bounds include both endpoints. Repeated identifiers, including hash
// collisions, may straddle any number of frames. The join still compares keys.
struct Frame {
    low: i64,
    high: i64,
    offset: usize,
    layout: Layout,
    crc: u32,
}

struct Image {
    path: TempPath,
    frames: Vec<Frame>,
    unique: bool,
    bytes: usize,
}

impl Image {
    fn write<T: ColTime>(
        pool: &Pool,
        layout: Layout,
        data: &CorgiChunk<T, i64>,
    ) -> io::Result<Self> {
        let mut file = NamedTempFile::new_in(&pool.dir)?;
        let mut writer = BufWriter::with_capacity(256 << 10, &mut file);
        let row_bytes = layout.bytes().div_ceil(layout.rows.max(1)).max(1);
        let step = (pool.frame_bytes / row_bytes).max(1);
        let ids = data.ids();
        let mut frames = Vec::with_capacity(layout.rows.div_ceil(step));
        let mut bytes = 0;
        for lo in (0..layout.rows).step_by(step) {
            let hi = lo.saturating_add(step).min(layout.rows);
            let part;
            let slice = if lo == 0 && hi == layout.rows {
                data
            } else {
                let mut h = corgi::Heap::new();
                let kv = data.kv(&mut h);
                let rows = h.gather_spans(&[&kv], &[0], &[lo], corgi::Lens::All(hi - lo));
                let mut times = ColTimes::new();
                times.push_range(data.times(), lo, hi);
                part = CorgiChunk::from_kv(&mut h, rows, times, data.diffs()[lo..hi].to_vec());
                &part
            };
            let layout = Layout::of(slice)?;
            let crc = layout.write(&mut writer, slice)?;
            frames.push(Frame {
                low: ids[lo],
                high: ids[hi - 1],
                offset: bytes,
                layout,
                crc,
            });
            bytes += layout.bytes();
        }
        writer.flush()?;
        drop(writer);
        if file.as_file().metadata()?.len() != bytes as u64 {
            return Err(invalid("unexpected sealed chunk size"));
        }
        Ok(Self {
            path: file.into_temp_path(),
            frames,
            unique: ids.windows(2).all(|pair| pair[0] < pair[1]),
            bytes,
        })
    }

    fn index_bytes(&self) -> usize {
        self.frames.capacity() * std::mem::size_of::<Frame>()
    }

    // Each probe lane and the directory are sorted. Skip entire non-overlapping
    // ranges on either side, without copying or sorting all the probe rows.
    fn matching(&self, lanes: &[std::borrow::Cow<'_, [i64]>]) -> Option<Vec<usize>> {
        if self.frames.is_empty() {
            return Some(Vec::new());
        }
        let low = self.frames[0].low;
        let high = self.frames.last().unwrap().high;
        let mut matches = Vec::new();
        for lane in lanes {
            let mut ids = &lane[lane.partition_point(|&id| id < low)..];
            let mut next = 0;
            while let Some(&id) = ids.first() {
                if id > high {
                    break;
                }
                next += self.frames[next..].partition_point(|f| f.high < id);
                while next < self.frames.len() && self.frames[next].low <= id {
                    matches.push(next);
                    next += 1;
                }
                if next == self.frames.len() {
                    break;
                }
                // The next frame's low bound is strictly above this id.
                ids = &ids[ids.partition_point(|&k| k < self.frames[next].low)..];
            }
            // Multiple contributing batches can hit the same frame. Keep
            // scratch space proportional to the directory even with many probes.
            if matches.len() >= self.frames.len() {
                matches.sort_unstable();
                matches.dedup();
                if matches.len() == self.frames.len() {
                    return None;
                }
            }
        }
        if lanes.len() > 1 {
            matches.sort_unstable();
            matches.dedup();
        }
        Some(matches)
    }

    fn read<T>(
        &self,
        pager: &Pager,
        indices: impl Iterator<Item = usize>,
        out: &mut Vec<CorgiChunk<T, i64>>,
    ) -> io::Result<()> {
        let mut file = File::open(&self.path)?;
        if file.metadata()?.len() != self.bytes as u64 {
            return Err(invalid("truncated or oversized trace chunk"));
        }
        let mut position = 0;
        let mut buf = Vec::new();
        let mut bytes = 0;
        for index in indices {
            let frame = &self.frames[index];
            if position != frame.offset {
                file.seek(SeekFrom::Start(frame.offset as u64))?;
            }
            buf.resize(frame.layout.bytes(), 0);
            file.read_exact(&mut buf)?;
            if crc32fast::hash(&buf) != frame.crc {
                return Err(invalid("trace chunk checksum mismatch"));
            }
            out.push(frame.layout.decode(&buf)?);
            position = frame.offset + buf.len();
            bytes += buf.len();
        }
        pager.update(|s| {
            s.reads += 1;
            s.read_bytes += bytes;
        });
        Ok(())
    }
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

impl<T: ColTime> Evict for Page<T> {
    fn spill(&self) -> io::Result<()> {
        let mut state = self.state.borrow_mut();
        let State::Resident(data) = &*state else {
            return Ok(());
        };
        let image = Image::write(&self.owner.0, self.layout, data)?;
        let bytes = image.bytes;
        let index_bytes = image.index_bytes();
        *state = State::Spilled(image, Rc::downgrade(&data.0));
        self.owner.0.fifo.borrow_mut().remove(&self.id);
        self.owner.update(|s| {
            s.resident -= self.layout.bytes();
            s.scratch += bytes;
            s.index_bytes += index_bytes;
            s.peak_scratch = s.peak_scratch.max(s.scratch);
            s.writes += 1;
            s.write_bytes += bytes;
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
            State::Spilled(image, _) => self.owner.update(|s| {
                s.scratch -= image.bytes;
                s.index_bytes -= image.index_bytes();
            }),
        }
    }
}

enum Storage<T> {
    Open(CorgiChunk<T, i64>),
    Sealed(Rc<Page<T>>),
}

/// The arrangement owns this handle. Readers own short-lived pins.
pub struct TraceChunk<T>(Storage<T>, Option<Rc<T>>);

impl<T> Default for TraceChunk<T> {
    fn default() -> Self {
        Self::from(CorgiChunk::default())
    }
}

impl<T> Clone for TraceChunk<T> {
    fn clone(&self) -> Self {
        match &self.0 {
            Storage::Open(c) => Self::from(c.clone()),
            Storage::Sealed(page) => Self(Storage::Sealed(Rc::clone(page)), self.1.clone()),
        }
    }
}

impl<T> From<CorgiChunk<T, i64>> for TraceChunk<T> {
    fn from(c: CorgiChunk<T, i64>) -> Self {
        Self(Storage::Open(c), None)
    }
}

impl<T: ColTime> TraceChunk<T> {
    // Only use this shortcut on immutable scratch. Strict inequalities
    // exclude ties, including hash collisions across a chunk boundary.
    fn range(&self) -> Option<(i64, i64, bool)> {
        let Storage::Sealed(page) = &self.0 else {
            return None;
        };
        let state = page.state.borrow();
        let State::Spilled(image, _) = &*state else {
            return None;
        };
        Some((
            image.frames.first()?.low,
            image.frames.last()?.high,
            image.unique,
        ))
    }

    fn apply_floor(&self, data: &mut CorgiChunk<T, i64>) {
        if let Some(floor) = self.1.as_deref() {
            let len = data.len();
            Rc::make_mut(&mut data.0)
                .times
                .advance_by(AntichainRef::new(std::slice::from_ref(floor)), len);
        }
    }

    /// None means use the complete chunk, even if it spills later. A selection
    /// names immutable frames and stays valid across iterator yields.
    pub(crate) fn select_frames(&self, ids: &[std::borrow::Cow<'_, [i64]>]) -> Option<Vec<usize>> {
        let Storage::Sealed(page) = &self.0 else {
            return None;
        };
        let state = page.state.borrow();
        let State::Spilled(image, _) = &*state else {
            return None;
        };
        image.matching(ids)
    }

    pub(crate) fn spilled(&self) -> bool {
        matches!(&self.0, Storage::Sealed(page) if matches!(*page.state.borrow(), State::Spilled(..)))
    }

    pub(crate) fn read_frames(
        &self,
        indices: &[usize],
        out: &mut Vec<CorgiChunk<T, i64>>,
    ) -> io::Result<()> {
        if indices.is_empty() {
            return Ok(());
        }
        let Storage::Sealed(page) = &self.0 else {
            return Err(invalid("missing sealed chunk"));
        };
        let state = page.state.borrow();
        let State::Spilled(image, _) = &*state else {
            return Err(invalid("missing scratch image"));
        };
        let start = out.len();
        image.read(&page.owner, indices.iter().copied(), out)?;
        for frame in &mut out[start..] {
            self.apply_floor(frame);
        }
        Ok(())
    }

    /// A pin keeps all the columns alive, even across eviction.
    pub fn pin(&self) -> io::Result<CorgiChunk<T, i64>> {
        let mut data = self.raw_pin()?;
        self.apply_floor(&mut data);
        Ok(data)
    }

    fn raw_pin(&self) -> io::Result<CorgiChunk<T, i64>> {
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
                let mut frames = Vec::with_capacity(image.frames.len());
                image.read(&page.owner, 0..image.frames.len(), &mut frames)?;
                let data = match frames.len() {
                    0 => CorgiChunk::default(),
                    1 => frames.pop().unwrap(),
                    _ => CorgiChunk::combine(frames),
                };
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
        if let (Some((lo_a, hi_a, _)), Some((lo_b, hi_b, _))) = (a[0].range(), b[0].range()) {
            if hi_a < lo_b {
                out.push_back(a.pop_front().unwrap());
                return;
            }
            if hi_b < lo_a {
                out.push_back(b.pop_front().unwrap());
                return;
            }
        }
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
        // A strictly increasing identifier lane has one time per key, so
        // advancing cannot reorder or cancel rows. Delay the frontier until
        // read. Withhold the last chunk until the next boundary is known.
        while let Some((_, high, true)) = input.front().and_then(Self::range) {
            if input.len() == 1 {
                if !done {
                    return;
                }
            } else if !input[1].range().is_some_and(|(low, _, _)| high < low) {
                break;
            }
            let mut chunk = input.pop_front().unwrap();
            // In ColTime's product lattice, advancing joins a time with
            // the coordinate-wise meet of the frontier. Successive such
            // advances compose by join, without changing another handle.
            if let Some(mut floor) = frontier.iter().cloned().reduce(|a, b| a.meet(&b)) {
                if let Some(previous) = chunk.1.as_deref() {
                    floor.join_assign(previous);
                }
                if floor != T::minimum() {
                    chunk.1 = Some(Rc::new(floor));
                }
            }
            out.push_back(chunk);
        }
        if input.is_empty() {
            return;
        }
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
                (storage, _) => Self(storage, chunk.1),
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

    #[test]
    fn selective_read_keeps_ties_across_frames_and_checks_only_touched_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::with_frame_bytes(dir.path(), 0, 1);
        let data = CorgiChunk::from_columns(
            ints([-2, 4, 4, 4, 6, 7]),
            ints([1, 1, 2, 3, 4, 4]),
            (0..6u64).collect(),
            vec![1, -1, 2, -3, 4, -5],
        );
        let a = pool.seal(data).unwrap();
        assert!(a
            .select_frames(&[std::borrow::Cow::Borrowed(&[-3, 3, 5, 8])])
            .unwrap()
            .is_empty());
        let frames = a
            .select_frames(&[std::borrow::Cow::Borrowed(&[4, 4, 5])])
            .unwrap();
        assert_eq!(frames, [1, 2, 3]);
        let mut out = Vec::new();
        a.read_frames(&frames, &mut out).unwrap();
        assert_eq!(
            out.iter().map(|c| c.diffs()[0]).collect::<Vec<_>>(),
            [-1, 2, -3]
        );
        assert!(pool.stats().read_bytes < pool.stats().scratch);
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
        fs::write(&path, bytes).unwrap();
        a.read_frames(&frames, &mut Vec::new()).unwrap();
        assert!(a.read_frames(&[5], &mut Vec::new()).is_err());
        assert!(a.pin().is_err());
        drop(a);
        assert_eq!(pool.stats().index_bytes, 0);
    }

    #[test]
    fn disjoint_ranges_reuse_images_and_advance_only_the_new_handle() {
        use crate::server::host_point;
        let t = |x, y| host_point([x, y]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::with_frame_bytes(dir.path(), 0, 1);
        let seal = |k| {
            pool.seal(CorgiChunk::from_columns(
                ints([k, k + 1]),
                unit(2),
                [t(0, 3), t(1, 0)].into_iter().collect(),
                vec![1, -1],
            ))
            .unwrap()
        };
        let original = seal(1);
        let mut left = VecDeque::from([seal(3)]);
        let mut right = VecDeque::from([original.clone()]);
        let mut merged = VecDeque::new();
        let mut out = VecDeque::new();
        TraceChunk::merge(&mut left, &mut right, &mut merged);
        assert!(right.is_empty());
        let frontier = Antichain::from(vec![t(2, 5), t(4, 2)]);
        TraceChunk::advance(&mut merged, frontier.borrow(), false, &mut out);
        assert!(out.is_empty());
        merged.append(&mut left);
        TraceChunk::advance(&mut merged, frontier.borrow(), false, &mut out);
        assert_eq!(out.len(), 1);
        TraceChunk::advance(&mut merged, frontier.borrow(), true, &mut out);
        assert_eq!(out.len(), 2);
        let mut twice = VecDeque::new();
        TraceChunk::advance(
            &mut out,
            Antichain::from_elem(t(3, 1)).borrow(),
            true,
            &mut twice,
        );
        assert_eq!(pool.stats().reads, 0);
        assert_eq!(pool.stats().writes, 2);
        let mut partial = Vec::new();
        twice[0].read_frames(&[0], &mut partial).unwrap();
        assert_eq!(partial[0].times().to_vec(), [t(3, 3)]);
        assert_eq!(twice[0].read().times().to_vec(), [t(3, 3), t(3, 2)]);
        assert_eq!(original.read().times().to_vec(), [t(0, 3), t(1, 0)]);
    }

    #[test]
    fn equal_boundary_falls_back_and_cancels() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Pager::with_frame_bytes(dir.path(), 0, 1);
        let mut input = VecDeque::from([
            pool.seal(data()).unwrap(),
            pool.seal(CorgiChunk::from_columns(
                ints([2, 3]),
                ints([20, 30]),
                [3u64, 4].into_iter().collect(),
                vec![1, 2],
            ))
            .unwrap(),
        ]);
        let mut out = VecDeque::new();
        TraceChunk::advance(&mut input, Antichain::from_elem(4).borrow(), true, &mut out);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].read().ids().as_ref(), &[1, 3]);
        assert_eq!(out[0].read().diffs(), &[1, 2]);
    }
}
