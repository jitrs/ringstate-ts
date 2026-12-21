# RingState

[English](./README.md) | 简体中文

面向时序与截面计算的流批一体计算引擎。以声明式 DSL 编写表达式，经 Rust 静态编译与全局公共子表达式消除，在 Python 和 TypeScript/WASM 上驱动批处理、增量流与实时单实体更新。

- **在线文档**：[English](https://jitrs.github.io/ringstate-docs/) · [简体中文](https://jitrs.github.io/ringstate-docs/zh-cn/)
- **Python SDK**：[ringstate-py](https://github.com/jitrs/ringstate-py)
- **TypeScript / WASM SDK**：[ringstate-ts](https://github.com/jitrs/ringstate-ts)
- **算子目录**：[167 个内置算子 JSON](https://jitrs.github.io/ringstate-docs/operators.json)

## 核心特性

- **一份脚本，三种模式一致**：同一份静态编译产物 `Plan` 直接复用于 `BatchEngine`、`StreamEngine` 与 `LiveEngine`，代数、滚动、回归与截面算子在批流与跨语言间逐位一致，期权超越函数 `exp`/`ln` 跨架构差异不大于 `1.4e-14`。
- **静态编译、固定容量状态与 Lean 4 形式化验证**：编译期完成 Schema 校验、全局公共子表达式消除与 `OfflineOnly` 前视判定，并在编译前、编译后与优化后全链路支持自动化 Lean 4 形式化验证（`plan.verify_lean()` / `plan.verifyLean()`）；流式与实时引擎以固定容量状态环维持多数基础滚动统计每实体每算子 `O(1)` 增量更新，不在内部创建全局线程池。
- **开箱即用的算子、预置与内置 LSP**：内置 167 个算子与 9 个行业的 33 套预置脚本，覆盖滚动统计、在线回归、截面排序、期权定价与自定义窗口帧；Python 与 TypeScript SDK 均内置纯 Rust [语言服务（LSP）](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/lsp/)与 `ringstate-lsp` 命令行工具。

## 三种执行模式

RingState 保持输入与输出行数一致，不改变行数的分组计算通过 `.over(...)` 完成，汇总、关联与过滤留给上游系统。

| 引擎           | 适用场景                                     | 前视算子   | 运行环境                                 |
| -------------- | -------------------------------------------- | ---------- | ---------------------------------------- |
| `BatchEngine`  | 历史面板回测、离线特征重算                   | 支持       | 原生 Python，Linux / Windows `x86_64`    |
| `StreamEngine` | 按时间戳对齐的逐截面增量流                   | `OfflineOnly` 拒绝准入 | 原生 Python、浏览器、Node.js 与 Bun WASM |
| `LiveEngine`   | 周期内单实体高频覆写与实时预览，按批提交截面 | `OfflineOnly` 拒绝准入 | 原生 Python、浏览器、Node.js 与 Bun WASM |

单线程实测口径下，`StreamEngine` 单截面可达数十微秒级，`LiveEngine.put()` 较全截面流计算再快 **10–49×**，WebAssembly 复杂回归流式吞吐仍超过 120 万行/秒。完整实测数据见 [性能基准](https://jitrs.github.io/ringstate-docs/zh-cn/internals/benchmarks/)。

## 快速开始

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

## 文档导航

- [应用场景与选型](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/overview/) · [一致性与平台支持](https://jitrs.github.io/ringstate-docs/zh-cn/introduction/consistency-and-languages/)
- [快速上手](https://jitrs.github.io/ringstate-docs/zh-cn/examples/quickstart/) · [数据接入与输入格式](https://jitrs.github.io/ringstate-docs/zh-cn/examples/inputs/) · [行业预置脚本](https://jitrs.github.io/ringstate-docs/zh-cn/examples/presets/)
- [DSL 语法与显式 `.over()`](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/syntax/) · [内置语言服务（LSP）](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/lsp/) · [全量算子参考](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/operators/) · [类型系统与诊断码](https://jitrs.github.io/ringstate-docs/zh-cn/dsl/types-and-errors/)
- [Python API](https://jitrs.github.io/ringstate-docs/zh-cn/api/python/) · [TypeScript / WASM API](https://jitrs.github.io/ringstate-docs/zh-cn/api/typescript/)
- [编译架构与执行引擎](https://jitrs.github.io/ringstate-docs/zh-cn/internals/architecture/) · [性能基准](https://jitrs.github.io/ringstate-docs/zh-cn/internals/benchmarks/)

## 许可协议

RingState 文档与 SDK 采用 [Apache License 2.0](./LICENSE) 许可，第三方组件声明与致谢见 [授权与第三方声明](https://jitrs.github.io/ringstate-docs/zh-cn/license/)。
