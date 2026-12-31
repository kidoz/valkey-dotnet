# Performance baseline

These **local** measurements cover encoding, parsing and [cluster slot updates](#cluster-slot-updates).
They exclude network round trips.

Separate [real-server cache/lock observations](roundtrip-performance.md) now cover round trips,
shared-socket contention, request latency percentiles, and process-wide managed allocations.
They use a different measurement contract and are not directly comparable with these codec numbers.
The expanded round-trip profile also records [isolated acquisition/release observations](roundtrip-performance.md#isolated-acquisition-and-release).

Separate [notification observations](notification-performance.md) cover publish acknowledgment/delivery
throughput and default/BCAST tracking delivery latency, with the same bounded owned-server topology.

Separate [GET/pipeline allocation observations](allocation-profile.md) identify allocation stacks
and record the buffered bulk-length optimization: 64 fewer bytes per unfragmented 1 KiB reply,
with paired before/after codec and real-server measurements. The original two measurements below
remain historical and unchanged.

## Codec measurement environment

| Field | Value |
|---|---|
| Harness | BenchmarkDotNet 0.15.8, short run |
| Date | 4 September 2026 |
| Runtime | .NET 10.0.11 |
| Hardware | Apple M4 Max (Arm64) |

## Results

| Operation | Mean | Allocated per operation |
| --- | ---: | ---: |
| Encode a 1 KiB binary-safe `SET` command | 63.32 ns | 1.09 KiB |
| Parse a four-entry RESP3 map | 506.25 ns | 1.15 KiB |

The harness summary, including error, standard deviation, and GC-generation columns, is retained
outside the published tree in `.agents/research/BENCHMARK_RECORD.md`.

## Reproducing

```bash
just bench --filter '*'
```

Equivalent to `dotnet run -c Release --project benchmarks/ValkeyDotNet.Benchmarks -- --filter '*'`.
Release configuration is required; a Debug run does not produce meaningful numbers.

Mean times are hardware-specific. Re-run the suite on the target deployment hardware before using
these figures for capacity planning. Allocation figures are stable across machines and are the more
useful regression signal.

## Known characteristics

Command encoding computes the exact wire length first and allocates only the returned payload. The
1.09 KiB allocation for the 1 KiB command is therefore the encoded command itself, including RESP
framing, with no temporary writer buffer or header strings.

The parser measurement is steady-state: one reader and its 8 KiB connection buffer are created in
global setup, then a repeating stream supplies frames. The reported allocation is the decoded reply
graph and temporary scalar parsing data, not per-connection setup. The previous 12.38 KiB figure
included a new reader and stream in every measured operation and is not directly comparable.

Remaining allocation work is concentrated in fragmented long lines, streamed strings, verbatim
strings, and scalar text parsing. Any change there must preserve the response-byte, decoded-element,
and nesting bounds described in [Client options](client-options.md) and the binary safety described
in [RESP values](resp-values.md).

Complete unsigned decimal bulk-length headers now parse directly from the existing connection
buffer. The entire header is charged to the frame budget before payload allocation. Other forms
and incomplete headers retain the existing bounded line parser; returned payloads remain owned
arrays, not pooled or borrowed connection memory.

## Cluster slot updates

On 1 January 2027, two BenchmarkDotNet 0.15.8 ShortRun executions compared the previous flat array
with the [paged slot map](../explanation/connection-model.md#one-client-is-one-socket) on an Apple
M4 Max, macOS arm64, .NET 10.0.16. One writer changed one slot per operation and alternated
destinations after every 16,384 updates. Both strategies used atomic publication.

| Strategy | Median time per update, run 1 | Median time per update, run 2 | Allocated per update, both runs |
|---|---:|---:|---:|
| Clone the entire array | 23.120 µs | 23.843 µs | 384.11 KiB |
| Copy the affected page and index | 226.36 ns | 254.40 ns | 4.07 KiB |

Each run used one launch, three warmup iterations and three measured iterations. The medians
summarize iteration averages. Allocation fell by 98.9% in both runs. These results cover only
publication of a changed slot after `MOVED`. They exclude contention, ordinary lookups, full
refreshes and end-to-end migration latency.

Reproduce with `just bench --filter '*ClusterSlotBenchmarks*'`.
