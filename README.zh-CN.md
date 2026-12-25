<div align="center">

# RingState

**动态脚本 · 即时编译 · 静态优化 · 形式化验证**
**流批一体 · 逐位一致 · Rust 驱动 · 多语言支持**

[English](./README.md) · **简体中文**

[![License](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](./LICENSE)
[![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB.svg)](https://github.com/jitrs/ringstate-py)
[![TypeScript / WASM](https://img.shields.io/badge/TypeScript-WASM-3178C6.svg)](https://github.com/jitrs/ringstate-ts)
[![Operators](https://img.shields.io/badge/Operators-222-0f766e.svg)](https://jitrs.github.io/ringstate-docs/operators.json)
[![Presets](https://img.shields.io/badge/Industry%20Presets-34-0f766e.svg)](https://jitrs.github.io/ringstate-docs/zh-cn/examples/presets/)
[![Lean 4](https://img.shields.io/badge/Formal%20Verification-Lean%204-7c3aed.svg)](https://jitrs.github.io/ringstate-docs/zh-cn/internals/architecture/)

[在线文档](https://jitrs.github.io/ringstate-docs/zh-cn/) · [AI 原生设计](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/ai-friendly/) · [AI 编写指南](https://jitrs.github.io/ringstate-docs/zh-cn/how-to/) · [内置 LSP](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/lsp/) · [222 算子目录](https://jitrs.github.io/ringstate-docs/operators.json) · [Python SDK](https://github.com/jitrs/ringstate-py) · [TypeScript / WASM SDK](https://github.com/jitrs/ringstate-ts)

</div>

---

**RingState** 是面向时序与截面计算的通用流批一体计算引擎。用声明式 DSL 写一次特征与指标逻辑，经 Rust 静态编译、全局公共子表达式消除（CSE）与 Lean 4 形式化检验后，直接驱动 **批处理（Batch）**、**增量流（Stream）** 与 **实时单实体预览（Live）** 三种执行模式，在 Python 原生与 TypeScript / WebAssembly 间保持逐位一致。

## AI 原生友好

使用 AI 编程助手？直接发送以下提示词：

```text
Fetch and follow instructions from https://jitrs.github.io/ringstate-docs/zh-cn/how-to.md
```

[AI 原生设计](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/ai-friendly/) · [AI 导读指南](https://jitrs.github.io/ringstate-docs/zh-cn/how-to/) · [llms.txt](https://jitrs.github.io/ringstate-docs/zh-cn/llms.txt) · [llms-full.txt](https://jitrs.github.io/ringstate-docs/zh-cn/llms-full.txt) · [operators.json](https://jitrs.github.io/ringstate-docs/operators.json)

## 为什么选择 RingState？

| 传统时序与截面计算痛点 | RingState 的解法 |
| --- | --- |
| **离线批处理一套代码，在线流式重写一套，结果漂移** | 一份脚本编译为不可变 `Plan`，直接驱动 `Batch` / `Stream` / `Live` 三引擎，批流与跨语言逐位一致（期权超越函数跨架构差异 `≤ 1.4e-14`） |
| **前视数据泄漏（Data Leakage）难以发现，离线评估虚高、线上失效** | 编译期识别前视依赖并标为 `OfflineOnly`，`Stream` / `Live` 硬拒绝准入；开发与构建期覆盖编译前、编译后与优化后三阶段一致的自动化 Lean 4 形式化检验，运行时可通过 `plan.verify_lean()` / `plan.verifyLean()` 校验已编译计划 |
| **流式窗口延迟高、内存随历史无限膨胀** | 固定容量状态环维持多数基础滚动统计每实体每算子 `O(1)` 增量更新，内部不创建全局线程池 |
| **AI 生成复杂计算脚本易幻觉、难校验** | 无歧义单一规范语法 + 内置纯 Rust [语言服务（LSP）](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/lsp/)实时诊断与一步纠错 `hint`，天然形成“生成 → LSP 诊断 → 编译 → 形式化检验”闭环 |

## 全链路架构

```mermaid
flowchart TD
    A["RingState DSL<br/>schema · key · fn · for · views · .over()"] --> B["内置纯 Rust LSP<br/>实时诊断 · 补全 · 悬停 · 签名"]
    B --> C["Rust 静态编译 & 全局 CSE<br/>类型提升 · 阶段调度 · OfflineOnly 判定"]
    C --> D["Lean 4 形式化检验<br/>DAG 无环 · 类型安全 · 因果校验"]
    D --> E["不可变 Plan"]
    E --> F["BatchEngine<br/>离线批处理 (Python)"]
    E --> G["StreamEngine<br/>逐截面增量流 (Py / TS·WASM)"]
    E --> H["LiveEngine<br/>单实体热更新预览 (Py / TS·WASM)"]
```

## 实测性能速览

单线程实测口径，完整数据与复现方式见 [性能基准](https://jitrs.github.io/ringstate-docs/zh-cn/internals/benchmarks/)：

| 指标 | 实测表现 | 说明 |
| --- | --- | --- |
| **流式单截面延迟** | **`36.2–110.9 µs`** | `StreamEngine` 单线程逐 tick 延迟（涵盖高频流式与多指标预置） |
| **流式吞吐** | **`782–876 万行/秒`** | 单线程增量流吞吐（`BatchEngine` 批处理最高可达 **939 万行/秒**） |
| **单实体热更新预览** | **`13–46×` 加速 / `1.5–9.5 µs`** | `LiveEngine.put()` 较全截面流计算提速，支持周期内高频覆写与按批提交 |
| **WebAssembly 性能与精度** | **`最高 228 万行/秒` / `≤ 1.4e-14`** | 浏览器 / Node.js / Bun WASM 提交与流式吞吐，与原生 Python 逐位对齐 |

## 30 秒上手

一份声明式脚本同时支持编译期纯函数 `fn`、模板循环 `for`、单向派生视图（`resample`、`volume_bar`/`dollar_bar`/`tick_bar`、`group_view`、`event_view`）与显式 `.over(...)` 分区，经过 **LSP 诊断 → 静态编译 → 运行时 Lean 检验 → 三引擎逐位一致执行**：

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

assert not any(d.severity == 1 for d in lsp.analyze(script))  # 1. 内置 LSP 静态诊断
plan = rs.compile(script)                                     # 2. Rust 静态编译 + 全局 CSE
assert plan.verify_lean().passed                              # 3. 运行时 Lean 4 检验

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

# 4. Batch 与 Stream 逐位一致
batch_out = rs.BatchEngine.build(plan).eval(full_panel)
stream_eng = rs.StreamEngine.build(plan)
assert batch_out.equals(pa.concat_tables([stream_eng.step(t) for t in ticks]))

# 5. LiveEngine 周期内单实体高频覆写 + 按批提交
live_eng = rs.LiveEngine.build(plan)
live_eng.put({"timestamp": 1, "symbol": "A", "close": 9.8})
live_eng.put({"timestamp": 1, "symbol": "A", "close": 10.0})
live_eng.put({"timestamp": 1, "symbol": "B", "close": 20.0})
f1 = live_eng.commit()
```

<details>
<summary><b>查看 TypeScript / WebAssembly 示例</b>（点击展开）</summary>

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

## 9 大行业 · 34 套开箱预置 · 222 个内置算子

覆盖 **量化金融**（Alpha101/158/191/360、高频盘口、期权链）、**风控反欺诈**、**工业物联网（IoT）**、**可观测性（SRE / APM）**、**能源电力**、**气象环保**、**供应链物流**、**医疗监护** 与 **游戏反作弊** 9 大领域：

- 浏览全部 34 套可运行预置：[行业预置脚本](https://jitrs.github.io/ringstate-docs/zh-cn/examples/presets/)
- 查阅全部 222 个算子：[全量算子参考](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/operators/) · [机器可读 JSON](https://jitrs.github.io/ringstate-docs/operators.json)

## 文档导航

| 主题 | 入口 |
| --- | --- |
| **了解 RingState** | [应用场景与选型](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/overview/) · [一致性与平台支持](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/consistency-and-languages/) · [AI 原生设计](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/ai-friendly/) |
| **快速上手** | [快速上手](https://jitrs.github.io/ringstate-docs/zh-cn/examples/quickstart/) · [数据接入与输入格式](https://jitrs.github.io/ringstate-docs/zh-cn/examples/inputs/) · [行业预置脚本](https://jitrs.github.io/ringstate-docs/zh-cn/examples/presets/) · [AI 编写指南](https://jitrs.github.io/ringstate-docs/zh-cn/how-to/) |
| **DSL 与 LSP** | [语法与显式 `.over()`](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/syntax/) · [内置语言服务（LSP）](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/lsp/) · [全量算子参考](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/operators/) · [类型系统与诊断码](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/types-and-errors/) |
| **SDK API** | [Python API (`ringstate-py`)](https://jitrs.github.io/ringstate-docs/zh-cn/api/python/) · [TypeScript / WASM API (`ringstate-ts`)](https://jitrs.github.io/ringstate-docs/zh-cn/api/typescript/) |
| **原理与基准** | [编译架构与执行引擎](https://jitrs.github.io/ringstate-docs/zh-cn/internals/architecture/) · [性能基准](https://jitrs.github.io/ringstate-docs/zh-cn/internals/benchmarks/) · [C-MAPSS 一致性与性能](https://jitrs.github.io/ringstate-docs/zh-cn/internals/cmapss-parity/) |

## 许可协议

RingState 文档与 SDK 采用 [Apache License 2.0](./LICENSE) 许可，第三方组件声明与致谢见 [授权与第三方声明](https://jitrs.github.io/ringstate-docs/zh-cn/license/)。
