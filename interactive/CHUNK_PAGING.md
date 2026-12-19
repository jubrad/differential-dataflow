# Paging sealed chunks in DDIR

An arrangement can outlive the operation that built it by hours. A worker should be able to release an idle chunk's columns while the trace still owns the chunk. The experiment uses Differential's existing [seal hook](../differential-dataflow/src/trace/chunk/mod.rs) and Corgi's frame codec. It changes neither the language nor the kernels.

**[Scaling results and reproduction commands](bench/paging/README.md)** cover sparse joins, memory budgets, input order and frame sizes.

## Where paging fits

The [DDIR backend](src/backend/corgi.rs) stores a `TraceChunk` in each arrangement. Sorting and consolidation still produce ordinary `CorgiChunk` values. Once the packer settles a chunk, the worker can spill it as one immutable unit. Sealing here avoids paging temporary runs that the packer is about to combine or split.

```text
                     seal                     evict
  open CorgiChunk ───────────► resident page ──────────► scratch image
                                   │                         │
                            clone reference            load and verify
                                   │                         │
                                   └──────────► pin ◄────────┘
                                                 │
                                        borrow in a Heap
```

The [pager](src/runtime/chunk/paging.rs) owns a queue of weak references. The trace decides how long a chunk lives. The pager decides how long its bytes stay resident. A [join](src/runtime/join.rs) shares its pins across key search and value gathering for one iterator call, then releases them before yielding to the worker.

## Try it

Enable the `interactive/chunk-paging` feature. Create a pager **inside each Timely worker** and keep its scope active while stepping the worker.

```rust
use interactive::runtime::chunk::paging::Pager;

let pager = Pager::new(std::env::temp_dir(), 64 << 20);
pager.enter(|| {
    // Install, feed, step and query the server here.
});
eprintln!("{:?}", pager.stats());
```

With the feature off, the trace stores the original `CorgiChunk`. With the feature on, a worker outside a pager scope keeps newly sealed chunks in memory. Each worker has a separate budget. A zero budget forces every nonempty sealed chunk to spill.

## Ownership and failure

- The [trace handle](src/runtime/chunk/paging.rs) retains the row count. Clones and length checks never read scratch. The worker releases its oldest resident payloads when their combined encoded size exceeds the budget. Oversized chunks bypass the queue.
- A pin returns an ordinary `CorgiChunk`. Its reference count protects the key and value columns, optional hash lane, timestamp lanes and signed 64-bit differences while the heap borrows them. Overlapping full pins can share a reload. Selective reads decode their own frames. A spilled chunk keeps only a weak reference after a read.
- When the two front chunks on disk have strictly disjoint identifier ranges, a merge forwards the earlier handle. Overlapping ranges use the resident merge. A shared image remains immutable. The last trace handle removes the temporary file, even if a reader still holds a pin.
- Scratch uses one temporary file per evicted chunk. The handle stores frame offsets, sizes, identifier bounds and a CRC per frame. A read checks the file size and validates every frame it touches, including its CRC and row counts. Explicit `pin` and `seal` return I/O errors. Differential's infallible callbacks currently panic on failure. Treat that worker as failed. Scratch is disposable and cannot restore a process.

## Sparse joins and compaction

Each file holds independently readable frames. The pager estimates rows per frame from the mean encoded row size. The default target is 16 KiB. Use `Pager::with_frame_bytes` to change it. A large individual value can exceed the target.

A join borrows the smaller input's sorted identifier lanes. On the larger side, it skips any frame whose inclusive identifier range cannot contain a match. A repeated identifier can span many frames. Hash collisions remain candidates until the ordinary join compares actual keys. The selection stays fixed across iterator yields so saved row offsets remain valid even if another chunk spills.

For an evicted run with strictly increasing identifiers, advancing time cannot reorder rows or consolidate two values of a key. Once the next chunk proves the boundary disjoint, the trace can record the advance on its own handle and apply it to the frames it reads. The last chunk waits until the next boundary or the end of input. For product times, advancing joins each time with the coordinate-wise meet of the frontier. Successive advances compose by joining these lower bounds. Older handles continue to see their original times. Equal boundaries and repeated identifiers take the ordinary advance path.

## Reproduce

Run from the repository root.

```sh
cargo test -p interactive --features chunk-paging --tests
cargo test -p interactive --features chunk-paging --test bitemporal evicted_arrangements -- --nocapture
cargo test -p interactive --release --features chunk-paging --test chunk_paging -- --ignored --nocapture
```

The [bitemporal test](tests/bitemporal.rs) checks four exports against an independent reference as frontiers advance. With forced eviction, 1,472 point and export comparisons passed across one worker and two workers with shared inputs. The queries exercise counts, joins, minimums and recursive reachability through late updates and compaction.

The [probe experiment](tests/chunk_paging.rs) joins 64 changing keys against 262,144 stable keys for 12 epochs. Timing starts after feeding and sealing the dimension. It includes the subsequent worker steps, 12 snapshot reads, result checks and trims. Each configuration runs once to warm up and nine more times in rotating order.

The [larger sweep](bench/paging/README.md) uses columnar ingestion and separates initial construction from timed updates. Its timings are independent of the 12-epoch smoke test above.

## What still limits scale

The worker budget covers retained sealed payloads. It excludes the frame directory, active pins, input sorting, merge buffers, operator workspace, metadata and the OS file cache. Reductions, half joins and overlapping compaction still load complete chunks. A broad join can touch most frames at once. A selectively read chunk checks the remaining frames only when they are accessed.

The next storage work is to bound active reads during wide joins and merges. The current file-per-chunk layout also adds open and close costs when probes span many chunks. A host-visible error channel would let a supervisor restart the affected computation on scratch failure.
