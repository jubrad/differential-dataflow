# How far can a DDIR join spill?

One worker joined **4,294,967,296 keys** on a 64 GiB machine. Scratch peaked at **128.52 GiB** and the process peaked at **683 MiB RSS**. Replacing 64 scattered keys took **9.33 ms median** and **11.45 ms p95**. Each epoch retracted the previous batch and added a new one. Every snapshot was checked against a separately computed multiset.

[Design and invariants](../../CHUNK_PAGING.md) · [Raw results](results.csv) · [Rust workload](../../examples/paging_scale.rs) · [Sweep runner](sweep.py)

## What changed

The original pager reloaded every chunk on the large side. Now a sparse join uses the small side's identifiers to select individually checksummed frames. Compaction can reuse sealed files for non-overlapping key ranges and delay timestamp advancement for unique identifiers. Neither optimization assumes that a hash uniquely identifies a key.

Here is a paired run with 16,777,216 ordered keys, 64 scattered probes and 31 measured updates. The baseline is the [first pager](https://github.com/jubrad/differential-dataflow/commit/0ee96725) with the same workload and byte counters.

| Configuration | Build | Median update | p95 | Peak RSS | Peak scratch | Total written | Read per update |
|--|--:|--:|--:|--:|--:|--:|--:|
| Whole chunks, 8 MiB | 795 ms | 40.875 ms | 43.203 ms | 699 MiB | 576 MiB | 1,600 MiB | 512 MiB |
| Indexed frames, 8 MiB | 184 ms | 0.625 ms | 0.680 ms | 109 MiB | 514 MiB | 514 MiB | 1.94 MiB |
| Current code, pager off | 477 ms | 0.127 ms | 0.149 ms | 1,068 MiB | 0 | 0 | 0 |

This case gained **65×** in median latency over the first pager. The in-memory join still has a **4.9×** advantage for scattered probes. The faster build with spilling depends on disjoint ranges bypassing compaction work.

## Growing the arrangement

Ordered input, 8 MiB worker budget, 16 KiB frame target, 64 scattered probes. The largest directory alone used 595 MiB. These are high-water marks for process memory and live logical scratch files. OS file cache is outside the process.

| Keys | Peak scratch | Peak RSS | Build | Median update | p95 |
|--:|--:|--:|--:|--:|--:|
| 262,144 | 8.03 MiB | 32 MiB | 4.5 ms | 0.292 ms | 0.327 ms |
| 1,048,576 | 32.13 MiB | 106 MiB | 16.6 ms | 0.354 ms | 0.457 ms |
| 4,194,304 | 128.52 MiB | 107 MiB | 56.6 ms | 0.442 ms | 0.507 ms |
| 16,777,216 | 514.07 MiB | 111 MiB | 200 ms | 0.652 ms | 0.742 ms |
| 67,108,864 | 2.01 GiB | 119 MiB | 741 ms | 1.221 ms | 1.366 ms |
| 134,217,728 | 4.02 GiB | 127 MiB | 1.47 s | 1.615 ms | 2.111 ms |
| 536,870,912 | 16.06 GiB | 184 MiB | 5.94 s | 3.811 ms | 5.602 ms |
| 2,147,483,648 | 64.26 GiB | 385 MiB | 24.02 s | 10.585 ms | 14.407 ms |
| 4,294,967,296 | 128.52 GiB | 683 MiB | 51.85 s | 9.328 ms | 11.452 ms |

Beyond 16 million keys the pager reads about 1.94 MiB per update throughout. Those reads spread from 16 files to about 126. The largest two points are single runs. Cache state and storage latency can vary, so the small reversal at the end is insufficient evidence of a speedup. The largest run is the tested extent, not a capacity limit.

## Where latency jumps

### The first eviction

With 4,194,304 keys, each dimension chunk contains about 32 MiB of encoded data. At 129 MiB the steady working set fits. At 128 MiB the extra bytes for headers and small inputs push a chunk out, and the median rises by 2.7×. At zero even the tiny changing inputs spill.

| Worker budget | Steady scratch | Median update | p95 | Mean read per update |
|--:|--:|--:|--:|--:|
| Pager off | 0 | 0.058 ms | 0.067 ms | 0 |
| 256 MiB | 0 | 0.057 ms | 0.068 ms | 0 |
| 129 MiB | 0 | 0.057 ms | 0.068 ms | 0 |
| 128 MiB | 32 MiB | 0.154 ms | 0.192 ms | 498 KiB |
| 65 MiB | 64 MiB | 0.244 ms | 0.288 ms | 966 KiB |
| 33 MiB | 96 MiB | 0.335 ms | 0.393 ms | 1,454 KiB |
| 8 MiB | 129 MiB | 0.438 ms | 0.513 ms | 1,979 KiB |
| 0 | 129 MiB | 0.713 ms | 1.157 ms | 1,998 KiB |

### Scattering the same number of probes

On the same 4,194,304 keys with 8 MiB, a random batch of 8,192 keys and its retractions touch about 86% of the scratch bytes. A contiguous batch reads about 0.4%. An intermediate implementation switched to a full scan beyond 8,192 replacements. The current selection follows the actual ranges at both widths.

| Replaced per epoch | Clustered median | Scattered median | Scattered, pager off | Scattered reads |
|--:|--:|--:|--:|--:|
| 1 | 0.052 ms | 0.057 ms | 0.026 ms | 31 KiB |
| 16 | 0.058 ms | 0.164 ms | 0.039 ms | 498 KiB |
| 64 | 0.067 ms | 0.523 ms | 0.065 ms | 1.93 MiB |
| 256 | 0.101 ms | 1.659 ms | 0.134 ms | 7.55 MiB |
| 1,024 | 0.246 ms | 5.623 ms | 0.387 ms | 27.65 MiB |
| 4,096 | 0.783 ms | 17.337 ms | 1.424 ms | 79.75 MiB |
| 8,192 | 1.464 ms | 23.969 ms | 2.500 ms | 110.08 MiB |
| 8,193 | 1.509 ms | 22.992 ms | 2.501 ms | 110.10 MiB |

### A 100 ms tick

Each update finishes before the next one starts. A p95 under 100 ms leaves only the remaining time for ingestion, other operators and delivery. These runs do not measure queueing under sustained load.

| Scratch | Scattered replacements | Mean reads | Mean file loads | Median | p95 | Slowest |
|--:|--:|--:|--:|--:|--:|--:|
| 16.06 GiB | 64 | 1.94 MiB | 113 | 3.81 ms | 5.60 ms | 6.59 ms |
| 16.06 GiB | 1,024 | 31.10 MiB | 502 | 53.46 ms | 94.96 ms | 125.57 ms |
| 128.52 GiB | 64 | 1.95 MiB | 126 | 9.33 ms | 11.45 ms | 12.75 ms |
| 128.52 GiB | 1,024 | 31.12 MiB | 1,610 | 147.73 ms | 206.83 ms | 263.50 ms |

At 16 GiB the wider batch already missed the deadline at least once. At 128.52 GiB even its median exceeded 100 ms. The exact crossing between 64 and 1,024 replacements is unmeasured. File loads count opens by the pager, which can each read several frames. They do not count physical SSD operations.

### Overlapping input ranges

The striped variant sends every Nth key in each block, with N equal to the number of blocks. It produces the same final dimension and the same probe stream. Key ranges now overlap, so the disjoint merge shortcut cannot simply forward each input file.

| Keys | Input | Build | First probe | Peak RSS | Peak scratch | Cumulative writes | Median update |
|--:|--|--:|--:|--:|--:|--:|--:|
| 16.78 M | Ordered | 0.18 s | 0.79 ms | 109 MiB | 514 MiB | 514 MiB | 0.625 ms |
| 16.78 M | Striped | 1.67 s | 76.26 ms | 1,163 MiB | 578 MiB | 1,639 MiB | 2.132 ms |
| 67.11 M | Ordered | 0.74 s | 1.28 ms | 119 MiB | 2.01 GiB | 2.01 GiB | 1.221 ms |
| 67.11 M | Striped | 9.53 s | 73.03 ms | 1,147 MiB | 2.20 GiB | 10.13 GiB | 3.879 ms |

At 67 million keys, interleaving costs **13×** in build time and **5×** in writes. Compaction can still materialize complete overlapping chunks. The large ordered run cannot establish a memory bound for arbitrary ingestion orders, reductions, skewed keys or joins between two large inputs.

## Frame sizing

Four million ordered keys, 64 scattered probes, 8 MiB budget. A smaller frame trades faster selective reads for a larger resident directory and more encoding work.

| Frame target | Directory | Build | Read per update | Median update |
|--:|--:|--:|--:|--:|
| 4 KiB | 2.32 MiB | 72 ms | 503 KiB | 0.310 ms |
| 8 KiB | 1.16 MiB | 56 ms | 996 KiB | 0.342 ms |
| 16 KiB | 0.58 MiB | 51 ms | 1,979 KiB | 0.428 ms |
| 32 KiB | 0.29 MiB | 51 ms | 3,921 KiB | 0.598 ms |
| 64 KiB | 0.15 MiB | 49 ms | 7,728 KiB | 0.889 ms |

The default stays at 16 KiB. A useful next experiment is to group reads into fewer files and issue a bounded number concurrently. For interleaved data, the priority is a merge that streams frames and carries unfinished equal-key groups across frame boundaries. Both changes need a budget for active work as well as retained bytes.

## Method

- Apple M5 Max, 64 GiB unified memory, local temporary storage, Rust 1.98.1 release profile. One Timely worker per fresh process. File cache was left enabled and uncontrolled. The data files are disposable. No durability flush is timed.
- The [example](../../examples/paging_scale.rs) builds a dimension of integer pairs (k, 3k) in blocks of up to 1,048,576 rows and seals its input. Build includes generating the dimension and stepping the worker. The first probe can pay for pending work. It is recorded separately.
- Every epoch replaces the previous probe set. Clustered probes start at a pseudorandom key and wrap around. Scattered probes use a deterministic generator with replacement. Timing starts at column submission and ends on receiving the snapshot. Probe generation, independent comparison with multiplicities and trimming are outside the timer. The first five epochs are checked and excluded from steady latency statistics.
- The [CSV](results.csv) includes 155 processes and 9,050 verified snapshots including warmups. For small, budget and frame sweeps there are three processes of 61 measured updates per point. Tables show the median of each statistic across processes and maximum peak RSS. Other sweeps run once per point, with the sample count in the epochs column. Each p95 uses the nearest rank within one process. Small tables use different runs for different experiments.
- The worker budget only counts retained sealed payloads. It excludes the frame directory, temporary pins, sort and merge buffers, other operator state and allocator overhead. Peak RSS comes from wait4. End RSS comes from ps. Disk fields are encoded bytes tracked by the pager, excluding filesystem overhead. The original baseline leaves unavailable fields blank.
- This microbenchmark tests one incremental DDIR join. It measures neither end-to-end SQL performance nor the performance of a deployed service.

## Reproduce

From the repository root on macOS or Linux with Python 3.9+ and Rust installed, run these commands. Each invocation prints CSV. Set TMPDIR to choose the scratch volume.

```sh
cargo build -p interactive --release --features chunk-paging --example paging_scale
sweep() { python3 interactive/bench/paging/sweep.py target/release/examples/paging_scale "$@"; }
sweep --budget off 8 --pattern scattered --epochs 31
sweep --budget off 8 --epochs 61 --repeat 3
sweep --rows 4194304 --budget off 256 129 128 97 65 33 32 8 0 --pattern scattered --epochs 61 --repeat 3
sweep --rows 4194304 --budget off 8 --width 1 16 64 256 1024 4096 8192 8193
for frame in 4 8 16 32 64; do
    sweep --rows 4194304 --budget 8 --pattern scattered --frame "$frame" --epochs 61 --repeat 3
done
sweep --rows 4194304 16777216 --order striped --budget 8 --pattern scattered
sweep --rows 33554432 67108864 --order striped --budget 8 --pattern scattered --epochs 61
sweep --rows 67108864 134217728 536870912 --budget 8 --epochs 101
```

The following optional runs write hundreds of GiB cumulatively. Allow more than 129 GiB of free space plus headroom on the temporary volume. Keep the budget enabled for these sizes.

```sh
sweep --rows 2147483648 4294967296 --budget 8 --pattern scattered --epochs 101
sweep --rows 536870912 4294967296 --budget 8 --pattern scattered --width 1024 --epochs 61
```
