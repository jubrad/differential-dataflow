# Paging sealed chunks in DDIR

An arrangement can outlive the operation that built it by hours. A worker should be able to release an idle chunk's columns while the trace still owns the chunk. The experiment uses Differential's existing [seal hook](../differential-dataflow/src/trace/chunk/mod.rs) and Corgi's frame codec. It changes neither the language nor the kernels.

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
- A pin returns an ordinary `CorgiChunk`. Its reference count protects the key and value columns, optional hash lane, timestamp lanes and signed 64-bit differences while the heap borrows them. Overlapping readers share the same reload. A spilled chunk keeps only a weak reference after a read.
- A merge pins the two front chunks and delegates to the resident implementation. Compaction produces fresh outputs. A shared image remains immutable. The last trace handle removes the temporary file, even if a reader still holds a pin.
- Scratch uses one temporary file per evicted chunk. Sizes and a CRC stay with the in-memory handle. Reads validate the file size, CRC, Corgi frames and row counts. Explicit `pin` and `seal` return I/O errors. Differential's infallible callbacks currently panic on failure. Treat that worker as failed. Scratch is disposable and cannot restore a process.

## Reproduce

Run from the repository root.

```sh
cargo test -p interactive --features chunk-paging --tests
cargo test -p interactive --features chunk-paging --test bitemporal evicted_arrangements -- --nocapture
cargo test -p interactive --release --features chunk-paging --test chunk_paging -- --ignored --nocapture
```

The [bitemporal test](tests/bitemporal.rs) checks four exports against an independent reference as frontiers advance. With forced eviction, 1,472 point and export comparisons passed across one worker and two workers with shared inputs. The queries exercise counts, joins, minimums and recursive reachability through late updates and compaction.

The [probe experiment](tests/chunk_paging.rs) joins 64 changing keys against 262,144 stable keys for 12 epochs. Timing starts after feeding and sealing the dimension. It includes the subsequent worker steps, 12 snapshot reads, result checks and trims. Each configuration runs once to warm up and nine more times in rotating order.

The table reports the range of medians across four local Apple Silicon release runs based on upstream `master-next` at `032192c0`. Each time covers all 12 epochs. The feature was compiled in for all three settings.

| Sealed payload budget | Time | Peak logical scratch | Writes | Reloads |
|---|---:|---:|---:|---:|
| No pager installed | 1.88–1.94 ms | 0 | 0 | 0 |
| 64 MiB | 1.59–1.76 ms | 0 | 0 | 0 |
| 1 MiB | 8.02–10.64 ms | 8 MiB + 64 bytes | 1 | 12 |

The 1 MiB run reloaded the dimension once per epoch. Join search and gather share a pin, and an exhausted window needs no further reads. The sub-millisecond difference between the in-memory cases is too small to infer a general speedup. This is a focused probe test with a warm filesystem cache.

## What still limits scale

The budget covers retained sealed payloads. Pins, input sorting, merge buffers, operator workspace, metadata and the OS file cache can take additional memory. A single 8 MiB chunk can still require an 8 MiB read for a tiny probe. Join and reduce tactics may pin many chunks together. The counters measure logical file sizes and reloads, including reads served by the OS cache.

The next experiment should bound the bytes per sealed chunk, keep a small searchable key directory in memory, and gather values from just the matching chunks. For wider types, a row limit alone leaves the byte size unpredictable. A host-visible error channel would let a supervisor restart the affected computation on scratch failure.
