<div align="center">

# RingState

**Dynamic Scripts · Instant Compile · Static Optimization · Formal Verification**
**Unified Batch & Stream · Bit-Exact · Rust-Powered · Multi-Language**

**English** · [简体中文](./README.zh-CN.md)

[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](./LICENSE)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://github.com/jitrs/ringstate-py)
[![TypeScript / WASM](https://img.shields.io/badge/TypeScript-WASM-3178C6.svg)](https://github.com/jitrs/ringstate-ts)
[![Operators](https://img.shields.io/badge/Operators-222-0f766e.svg)](https://jitrs.github.io/ringstate-docs/operators.json)
[![Presets](https://img.shields.io/badge/Industry%20Presets-34-0f766e.svg)](https://jitrs.github.io/ringstate-docs/examples/presets/)
[![Lean 4](https://img.shields.io/badge/Formal%20Verification-Lean%204-7c3aed.svg)](https://jitrs.github.io/ringstate-docs/internals/architecture/)

[Documentation](https://jitrs.github.io/ringstate-docs/) · [AI-Native Design](https://jitrs.github.io/ringstate-docs/introduction/ai-friendly/) · [AI Guide](https://jitrs.github.io/ringstate-docs/how-to/) · [Built-in LSP](https://jitrs.github.io/ringstate-docs/dsl/lsp/) · [222 Operators JSON](https://jitrs.github.io/ringstate-docs/operators.json) · [Python SDK](https://github.com/jitrs/ringstate-py) · [TypeScript / WASM SDK](https://github.com/jitrs/ringstate-ts)

</div>

---

**RingState** is a unified batch-and-streaming compute engine for time-series and cross-sectional workloads. Write feature and metric logic once in a declarative DSL, compile it in Rust with global common subexpression elimination (CSE) and Lean 4 formal verification, and drive **Batch**, **incremental Streaming**, and **Live single-entity preview** modes with bit-exact parity across native Python and TypeScript / WebAssembly.

## AI-Native

Using an AI coding assistant? Send this prompt directly:

```text
Fetch and follow instructions from https://jitrs.github.io/ringstate-docs/how-to.md
```

[AI-Native Design](https://jitrs.github.io/ringstate-docs/introduction/ai-friendly/) · [AI Guide](https://jitrs.github.io/ringstate-docs/how-to/) · [llms.txt](https://jitrs.github.io/ringstate-docs/en/llms.txt) · [llms-full.txt](https://jitrs.github.io/ringstate-docs/en/llms-full.txt) · [operators.json](https://jitrs.github.io/ringstate-docs/operators.json)

## Why RingState?

| Pain Points in Time-Series & Cross-Sectional Compute | How RingState Solves Them |
| --- | --- |
| **Separate batch and streaming codebases that drift apart** | One script compiles into an immutable `Plan` driving `Batch`, `Stream`, and `Live` engines with bit-exact parity across modes and languages (option-pricing transcendentals within `≤ 1.4e-14` across architectures) |
| **Lookahead data leakage inflating offline metrics and breaking online** | Lookahead dependencies are classified as `OfflineOnly` at compile time and rejected by `Stream` / `Live`; automated Lean 4 formal verification covers pre-compile, post-compile, and post-optimization consistency during development, while `plan.verify_lean()` / `plan.verifyLean()` verifies the compiled plan at runtime |
| **High streaming window latency and unbounded state growth** | Fixed-capacity state rings sustain `O(1)` incremental updates per entity per operator on most core rolling statistics, with no internal global thread pool |
| **LLM hallucinations and fragile verification on complex scripts** | Single canonical syntax + built-in pure-Rust [Language Server (LSP)](https://jitrs.github.io/ringstate-docs/dsl/lsp/) with real-time diagnostics and one-shot repair hints form a closed "generate → LSP diagnose → compile → verify" loop |

## End-to-End Pipeline

```mermaid
flowchart TD
    A["RingState DSL<br/>schema · key · fn · for · views · .over()"] --> B["Built-in Pure-Rust LSP<br/>Diagnostics · Completion · Hover · Signatures"]
    B --> C["Rust Static Compile & Global CSE<br/>Type Promotion · Stage Scheduling · OfflineOnly Check"]
    C --> D["Lean 4 Formal Verification<br/>DAG Acyclicity · Type Safety · Causality"]
    D --> E["Immutable Plan"]
    E --> F["BatchEngine<br/>Offline Batch (Python)"]
    E --> G["StreamEngine<br/>Cross-Section Streaming (Py / TS·WASM)"]
    E --> H["LiveEngine<br/>Single-Entity Live Preview (Py / TS·WASM)"]
```

## Benchmark Snapshot

Single-thread measurements — see [Benchmarks](https://jitrs.github.io/ringstate-docs/internals/benchmarks/) for full results and reproduction scripts:

| Metric | Measured Result | Notes |
| --- | --- | --- |
| **Streaming tick latency** | **`36.2–110.9 µs`** | Single-thread `StreamEngine` per-tick latency across high-frequency and multi-metric presets |
| **Streaming throughput** | **`7.82–8.76M rows/s`** | Single-thread incremental streaming throughput (up to **9.39M rows/s** in `BatchEngine`) |
| **Single-entity live preview** | **`13–46×` faster / `1.5–9.5 µs`** | `LiveEngine.put()` speedup vs full-cross-section streaming, with intra-cycle revisions and batch commit |
| **WebAssembly speed & precision** | **`up to 2.28M rows/s` / `≤ 1.4e-14`** | Browser / Node.js / Bun WASM commit & streaming throughput, bit-exact with native Python |

## 30-Second Quick Start

One declarative script supports compile-time pure functions (`fn`), template loops (`for`), unidirectional derived views (`resample`, `volume_bar`/`dollar_bar`/`tick_bar`, `group_view`, `event_view`), and explicit `.over(...)` partitions — validated end-to-end via **LSP diagnostics → static compilation → runtime Lean verification → bit-exact three-mode execution**:

### Python

```bash
pip install ringstate
```

```python
import pyarrow as pa
import ringstate as rs
from ringstate import lsp

script = """
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}

key entity = "symbol"
key time = "timestamp"

fn mom(x, w = 2) {
    let ret1 = pct_change(x, 1)
    rolling_mean(ret1, w)
}

export mom_2 = mom($close, 2).over("symbol")
export cs_rank = rank(mom_2).over("timestamp")
"""

assert not any(d.severity == 1 for d in lsp.analyze(script))  # 1. Built-in LSP diagnostics
plan = rs.compile(script)                                     # 2. Rust static compile + global CSE
assert plan.verify_lean().passed                              # 3. Runtime Lean 4 verification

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

# 4. Bit-exact Batch vs Stream parity
batch_out = rs.BatchEngine.build(plan).eval(full_panel)
stream_eng = rs.StreamEngine.build(plan)
assert batch_out.equals(pa.concat_tables([stream_eng.step(t) for t in ticks]))

# 5. LiveEngine intra-cycle single-entity revisions + batch commit
live_eng = rs.LiveEngine.build(plan)
live_eng.put({"timestamp": 1, "symbol": "A", "close": 9.8})
live_eng.put({"timestamp": 1, "symbol": "A", "close": 10.0})
live_eng.put({"timestamp": 1, "symbol": "B", "close": 20.0})
f1 = live_eng.commit()
```

<details>
<summary><b>TypeScript / WebAssembly Example</b> (click to expand)</summary>

```bash
npm install ringstate
```

```ts
import { init, analyzeScript, compile, StreamEngine, LiveEngine } from "ringstate";

await init();

const script = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}

key entity = "symbol"
key time = "timestamp"

fn mom(x, w = 2) {
    let ret1 = pct_change(x, 1)
    rolling_mean(ret1, w)
}

export mom_2 = mom($close, 2).over("symbol")
export cs_rank = rank(mom_2).over("timestamp")
`;

if (analyzeScript(script).some((d) => d.severity === 1)) {
  throw new Error("DSL diagnostics found errors");
}
const plan = compile(script);
if (!plan.verifyLean().passed) {
  throw new Error("Lean verification failed");
}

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

</details>

## 9 Domains · 34 Presets · 222 Built-in Operators

Covers **Quantitative Finance** (Alpha101/158/191/360, LOB, Option Chains), **Risk & Fraud**, **Industrial IoT**, **Observability (SRE / APM)**, **Energy**, **Weather**, **Supply Chain**, **Healthcare**, and **Gaming**:

- Browse all 34 runnable scripts: [Industry Presets](https://jitrs.github.io/ringstate-docs/examples/presets/)
- Explore all 222 operators: [Operators Reference](https://jitrs.github.io/ringstate-docs/dsl/operators/) · [Machine-Readable JSON](https://jitrs.github.io/ringstate-docs/operators.json)

## Documentation

| Topic | Links |
| --- | --- |
| **Overview** | [Use Cases & Mode Selection](https://jitrs.github.io/ringstate-docs/introduction/overview/) · [Consistency & Platform Support](https://jitrs.github.io/ringstate-docs/introduction/consistency-and-languages/) · [AI-Native Design](https://jitrs.github.io/ringstate-docs/introduction/ai-friendly/) |
| **Getting Started** | [Quick Start](https://jitrs.github.io/ringstate-docs/examples/quickstart/) · [Data Inputs](https://jitrs.github.io/ringstate-docs/examples/inputs/) · [Industry Presets](https://jitrs.github.io/ringstate-docs/examples/presets/) · [AI Guide](https://jitrs.github.io/ringstate-docs/how-to/) |
| **DSL & LSP** | [Syntax & Explicit `.over()`](https://jitrs.github.io/ringstate-docs/dsl/syntax/) · [Language Server (LSP)](https://jitrs.github.io/ringstate-docs/dsl/lsp/) · [Operators](https://jitrs.github.io/ringstate-docs/dsl/operators/) · [Types & Diagnostics](https://jitrs.github.io/ringstate-docs/dsl/types-and-errors/) |
| **SDK API** | [Python API (`ringstate-py`)](https://jitrs.github.io/ringstate-docs/api/python/) · [TypeScript / WASM API (`ringstate-ts`)](https://jitrs.github.io/ringstate-docs/api/typescript/) |
| **Internals** | [Architecture & Engine](https://jitrs.github.io/ringstate-docs/internals/architecture/) · [Benchmarks](https://jitrs.github.io/ringstate-docs/internals/benchmarks/) · [C-MAPSS Parity & Performance](https://jitrs.github.io/ringstate-docs/internals/cmapss-parity/) |

## License

RingState documentation and SDKs are licensed under the [Apache License 2.0](./LICENSE). See [License & Notices](https://jitrs.github.io/ringstate-docs/license/) for third-party notices and acknowledgements.
