# RingState

English | [简体中文](./README.zh-CN.md)

A unified batch-and-streaming compute engine for time-series and cross-sectional workloads. Write expressions in a declarative DSL, compile them once in Rust with global common subexpression elimination, and run batch, incremental streaming, and live single-entity updates in Python and TypeScript/WASM.

- **Documentation**: [English](https://jitrs.github.io/ringstate-docs/) · [简体中文](https://jitrs.github.io/ringstate-docs/zh-cn/)
- **Python SDK**: [ringstate-py](https://github.com/jitrs/ringstate-py)
- **TypeScript / WASM SDK**: [ringstate-ts](https://github.com/jitrs/ringstate-ts)
- **Operator Catalog**: [167 Built-in Operators JSON](https://jitrs.github.io/ringstate-docs/operators.json)

## Highlights

- **One script, three consistent modes**: A single immutable `Plan` drives `BatchEngine`, `StreamEngine`, and `LiveEngine`. Algebraic, rolling, regression, and cross-sectional operators produce bit-exact results across modes and languages; option-pricing `exp`/`ln` transcendentals stay within `1.4e-14` between `x86_64` and `wasm32`.
- **Static compilation and fixed-capacity state**: Schema checks, global common subexpression elimination, and lookahead rejection happen at compile time. Streaming and live engines use fixed-capacity ring buffers for `O(1)` per-cross-section updates with no internal global thread pool.
- **Built-in operators, presets, and LSP**: Ships with 167 operators and 33 presets across 9 domains, covering rolling statistics, online regression, cross-sectional ranking, option pricing, and custom window frames. Both Python and TypeScript SDKs include a built-in language server (LSP).

## Execution Modes

RingState preserves row counts from input to output. Row-preserving grouped calculations use `.over(...)`; row-changing aggregations, joins, and filtering stay in upstream systems.

| Engine         | Best For                                                              | Lookahead Ops            | Runtimes                                    |
| -------------- | --------------------------------------------------------------------- | ------------------------ | ------------------------------------------- |
| `BatchEngine`  | Historical panel backtests and offline recomputation                  | Supported                | Native Python (Linux / Windows `x86_64`)    |
| `StreamEngine` | Timestamp-aligned incremental cross-section streaming                 | Rejected at compile time | Native Python, Browser, Node.js, Bun (WASM) |
| `LiveEngine`   | Intra-cycle single-entity revisions, live previews, and batch commits | Rejected at compile time | Native Python, Browser, Node.js, Bun (WASM) |

In single-thread benchmarks, `StreamEngine` reaches tens of microseconds per cross-section, `LiveEngine.put()` runs **2–30×** faster than full-cross-section streaming, and TypeScript/WASM sustains over 1.2 million rows/s on rolling regression workloads. See [Benchmarks](https://jitrs.github.io/ringstate-docs/internals/benchmarks/) for full results.

## Quick Start

### Python

```bash
pip install ringstate
```

```python
import pyarrow as pa
import ringstate as rs

script = """
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}

key entity = "symbol"
key time = "timestamp"

let ret1 = pct_change($close, 1).over("symbol")
export mom_2 = rolling_mean(ret1, 2).over("symbol")
export cs_rank = rank(mom_2).over("timestamp")
"""

plan = rs.compile(script)
ticks = [
    {"timestamp": [1, 1], "symbol": ["A", "B"], "close": [10.0, 20.0]},
    {"timestamp": [2, 2], "symbol": ["A", "B"], "close": [11.0, 19.0]},
    {"timestamp": [3, 3], "symbol": ["A", "B"], "close": [12.1, 20.9]},
]
full_panel = {
    "timestamp": [1, 1, 2, 2, 3, 3],
    "symbol":    ["A", "B", "A", "B", "A", "B"],
    "close":     [10.0, 20.0, 11.0, 19.0, 12.1, 20.9],
}

batch_out = rs.BatchEngine.build(plan).eval(full_panel)
stream_eng = rs.StreamEngine.build(plan)
assert batch_out.equals(pa.concat_tables([stream_eng.step(t) for t in ticks]))

live_eng = rs.LiveEngine.build(plan)
live_eng.put({"timestamp": 1, "symbol": "A", "close": 9.8})
live_eng.put({"timestamp": 1, "symbol": "A", "close": 10.0})
live_eng.put({"timestamp": 1, "symbol": "B", "close": 20.0})
f1 = live_eng.commit()
```

### TypeScript / WebAssembly

```bash
npm install ringstate
```

```ts
import { init, compile, StreamEngine, LiveEngine } from "ringstate";

await init();

const script = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}

key entity = "symbol"
key time = "timestamp"

let ret1 = pct_change($close, 1).over("symbol")
export mom_2 = rolling_mean(ret1, 2).over("symbol")
export cs_rank = rank(mom_2).over("timestamp")
`;

const plan = compile(script);

const streamEng = StreamEngine.build(plan);
const s1 = streamEng.step([
  { timestamp: 1n, symbol: "A", close: 10.0 },
  { timestamp: 1n, symbol: "B", close: 20.0 },
]);

const liveEng = LiveEngine.build(plan);
liveEng.put({ timestamp: 1n, symbol: "A", close: 9.8 });
liveEng.put({ timestamp: 1n, symbol: "A", close: 10.0 });
liveEng.put({ timestamp: 1n, symbol: "B", close: 20.0 });
const f1 = liveEng.commit();

liveEng.free();
streamEng.free();
plan.free();
```

## Documentation

- [Use Cases & Mode Selection](https://jitrs.github.io/ringstate-docs/introduction/overview/) · [Consistency & Platform Support](https://jitrs.github.io/ringstate-docs/introduction/consistency-and-languages/)
- [Quick Start](https://jitrs.github.io/ringstate-docs/examples/quickstart/) · [Data Inputs](https://jitrs.github.io/ringstate-docs/examples/inputs/) · [Industry Presets](https://jitrs.github.io/ringstate-docs/examples/presets/)
- [Syntax & Explicit `.over()`](https://jitrs.github.io/ringstate-docs/dsl/syntax/) · [Operators](https://jitrs.github.io/ringstate-docs/dsl/operators/) · [Types & Diagnostics](https://jitrs.github.io/ringstate-docs/dsl/types-and-errors/)
- [Python API](https://jitrs.github.io/ringstate-docs/api/python/) · [TypeScript / WASM API](https://jitrs.github.io/ringstate-docs/api/typescript/)
- [Architecture & Engine](https://jitrs.github.io/ringstate-docs/internals/architecture/) · [Benchmarks](https://jitrs.github.io/ringstate-docs/internals/benchmarks/)

## License

RingState documentation and SDKs are licensed under the [Apache License 2.0](./LICENSE). See [License & Notices](https://jitrs.github.io/ringstate-docs/license/) for third-party notices and acknowledgements.
