// Self-contained core functional suite for ringstate-ts (zero external deps beyond apache-arrow).
// 1:1 isomorphic with packages/ringstate-py/tests/test_core.py for Plan, StreamEngine, and LiveEngine.
import assert from "node:assert/strict";
import {
  Float64,
  Table,
  TimestampMillisecond,
  Utf8,
  makeData,
  makeVector,
  vectorFromArray,
} from "apache-arrow";
import {
  LiveEngine,
  Plan,
  RingStateError,
  StreamEngine,
  compile,
  init,
  live,
  stream,
} from "../dist/index.js";

const ROLLING_AND_CS_SCRIPT = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

export ma2 = rolling_mean($close, 2).over("symbol")
export cs_rank = rank(ma2).over("timestamp")
`;

const DOMAIN_SCRIPT = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
    high: Float64
    low: Float64
}
key entity = "symbol"
key time = "timestamp"

const W = 4
let ret1 = pct_change($close, 1).over("symbol")
export ma_w = rolling_mean($close, W).over("symbol")
export std_w = rolling_std($close, W).over("symbol")
export ema_w = ewm_mean($close, span=W).over("symbol")
export beta_hl = rolling_beta($high, $low, W).over("symbol")
export r2_hl = rolling_rsquare_xy($high, $low, W).over("symbol")
export cs_mean = mean(ma_w).over("timestamp")
export cs_rank = rank(ma_w).over("timestamp")
for k in [2, 3] {
    export lag_{k} = lag($close, k).over("symbol")
}
`;

const OPTION_SCRIPT = `
schema {
    timestamp: Int64
    symbol: String
    spot: Float64
    strike: Float64
    tau: Float64
    rate: Float64
    div_yield: Float64
    vol: Float64
    is_call: Bool
}
key entity = "symbol"
key time = "timestamp"

export price = opt_price($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export delta = opt_delta($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
export gamma = opt_gamma($is_call, $spot, $strike, $tau, $rate, $div_yield, $vol, model="bsm")
`;

const SAMPLE_ROWS = [
  {
    timestamp: 1n,
    symbol: "A",
    close: 10.0,
    high: 11.0,
    low: 9.5,
    unused: 0.0,
  },
  {
    timestamp: 1n,
    symbol: "B",
    close: 20.0,
    high: 21.5,
    low: 19.0,
    unused: 0.0,
  },
  {
    timestamp: 2n,
    symbol: "A",
    close: 14.0,
    high: 15.0,
    low: 13.0,
    unused: 0.0,
  },
  {
    timestamp: 2n,
    symbol: "B",
    close: 18.0,
    high: 19.0,
    low: 17.0,
    unused: 0.0,
  },
  {
    timestamp: 3n,
    symbol: "A",
    close: 16.0,
    high: 17.5,
    low: 15.0,
    unused: 0.0,
  },
  {
    timestamp: 3n,
    symbol: "B",
    close: 22.0,
    high: 23.0,
    low: 21.0,
    unused: 0.0,
  },
  {
    timestamp: 4n,
    symbol: "A",
    close: 20.0,
    high: 21.0,
    low: 19.0,
    unused: 0.0,
  },
  {
    timestamp: 4n,
    symbol: "B",
    close: 16.0,
    high: 17.5,
    low: 15.0,
    unused: 0.0,
  },
];

function fieldNames(schema) {
  return schema.fields.map((f) => f.name);
}

function rowsToPanelTable(rows) {
  return new Table({
    timestamp: makeVector(BigInt64Array.from(rows.map((r) => r.timestamp))),
    symbol: vectorFromArray(
      rows.map((r) => r.symbol),
      new Utf8(),
    ),
    close: vectorFromArray(
      rows.map((r) => r.close),
      new Float64(),
    ),
    high: vectorFromArray(
      rows.map((r) => r.high),
      new Float64(),
    ),
    low: vectorFromArray(
      rows.map((r) => r.low),
      new Float64(),
    ),
    unused: vectorFromArray(
      rows.map((r) => r.unused),
      new Float64(),
    ),
  });
}

function colValues(table, name) {
  const vec = table.getChild(name);
  assert.ok(vec, `missing column ${name}`);
  const out = [];
  for (let i = 0; i < vec.length; i++) {
    out.push(vec.get(i));
  }
  return out;
}

function assertTablesBitEqual(a, b) {
  assert.deepEqual(fieldNames(a.schema), fieldNames(b.schema));
  assert.equal(a.numRows, b.numRows);
  for (const name of fieldNames(a.schema)) {
    const va = colValues(a, name);
    const vb = colValues(b, name);
    for (let i = 0; i < va.length; i++) {
      if (va[i] === null || vb[i] === null) {
        assert.equal(va[i], vb[i], `null mismatch in ${name}[${i}]`);
      } else if (Number.isNaN(va[i]) && Number.isNaN(vb[i])) {
        continue;
      } else {
        assert.ok(
          Object.is(va[i], vb[i]),
          `value mismatch in ${name}[${i}]: ${va[i]} vs ${vb[i]}`,
        );
      }
    }
  }
}

function concatTables(tables) {
  const cols = {};
  for (const f of tables[0].schema.fields) {
    const vals = [];
    for (const t of tables) {
      vals.push(...colValues(t, f.name));
    }
    cols[f.name] = vectorFromArray(vals, f.type);
  }
  return new Table(cols);
}

async function main() {
  await init();

  // 1. Plan metadata, opt* limits, and no explain()
  {
    const plan = compile(ROLLING_AND_CS_SCRIPT, {
      optIterLimit: 8,
      optNodeLimit: 10000,
    });
    assert.ok(plan instanceof Plan);
    assert.equal(plan.entityCol, "symbol");
    assert.equal(plan.timeCol, "timestamp");
    assert.equal(plan.isStreaming, true);
    assert.equal(typeof plan.explain, "undefined");

    assert.deepEqual(
      new Set(fieldNames(plan.inputSchema)),
      new Set(["timestamp", "symbol", "close"]),
    );
    assert.ok(!fieldNames(plan.inputSchema).includes("unused"));
    assert.deepEqual(
      new Set(fieldNames(plan.outputSchema)),
      new Set(["timestamp", "symbol", "ma2", "cs_rank"]),
    );
    plan.free();
  }

  // 2. Engine build, convenience constructors, and cross-engine plan() reuse
  {
    const plan = compile(ROLLING_AND_CS_SCRIPT);
    const s1 = StreamEngine.build(plan);
    const l1 = LiveEngine.build(plan);
    const s2 = stream(ROLLING_AND_CS_SCRIPT);
    const l2 = live(ROLLING_AND_CS_SCRIPT);

    for (const eng of [s1, l1, s2, l2]) {
      assert.equal(eng.entityCol, "symbol");
      assert.equal(eng.timeCol, "timestamp");
      assert.deepEqual(
        new Set(fieldNames(eng.inputSchema)),
        new Set(["timestamp", "symbol", "close"]),
      );
      assert.deepEqual(
        new Set(fieldNames(eng.outputSchema)),
        new Set(["timestamp", "symbol", "ma2", "cs_rank"]),
      );
      assert.equal(typeof eng.explain, "undefined");
    }

    const pFromS = s2.plan();
    assert.ok(pFromS instanceof Plan);
    assert.equal(pFromS.isStreaming, true);
    const lFromS = LiveEngine.build(pFromS);
    const pFromL = lFromS.plan();
    const sFromL = StreamEngine.build(pFromL);

    const table = rowsToPanelTable(SAMPLE_ROWS);
    assertTablesBitEqual(s2.step(table), sFromL.step(table));

    for (const h of [sFromL, pFromL, lFromS, pFromS, l2, s2, l1, s1, plan]) {
      h.free();
    }
  }

  // 3. Domain operators + Stream single-tick vs multi-tick vs Live full-tick parity
  {
    const plan = compile(DOMAIN_SCRIPT);
    assert.equal(plan.isStreaming, true);
    const fullTable = rowsToPanelTable(SAMPLE_ROWS);

    const sSingle = StreamEngine.build(plan);
    const parts = [1n, 2n, 3n, 4n].map((t) =>
      sSingle.step(
        rowsToPanelTable(SAMPLE_ROWS.filter((r) => r.timestamp === t)),
      ),
    );
    const singleOut = concatTables(parts);

    const sMulti = StreamEngine.build(plan);
    const m1 = sMulti.step(
      rowsToPanelTable(SAMPLE_ROWS.filter((r) => r.timestamp === 1n)),
    );
    const m234 = sMulti.step(
      rowsToPanelTable(SAMPLE_ROWS.filter((r) => r.timestamp >= 2n)),
    );
    assertTablesBitEqual(singleOut, concatTables([m1, m234]));

    const lEng = LiveEngine.build(plan);
    const liveOut = lEng.step(fullTable);
    assertTablesBitEqual(singleOut, liveOut);

    lEng.free();
    sMulti.free();
    sSingle.free();
    plan.free();
  }

  // 4. Option pricing BSM + put-call parity
  {
    const eng = stream(OPTION_SCRIPT);
    const out = eng.step({
      timestamp: new BigInt64Array([1n, 1n]),
      symbol: ["CALL_ATM", "PUT_ATM"],
      spot: new Float64Array([100.0, 100.0]),
      strike: new Float64Array([100.0, 100.0]),
      tau: new Float64Array([0.5, 0.5]),
      rate: new Float64Array([0.05, 0.05]),
      div_yield: new Float64Array([0.0, 0.0]),
      vol: new Float64Array([0.2, 0.2]),
      is_call: [true, false],
    });
    const prices = colValues(out, "price");
    const deltas = colValues(out, "delta");
    const gammas = colValues(out, "gamma");
    assert.ok(prices[0] > 0 && prices[1] > 0);
    assert.ok(
      Math.abs(
        prices[0] - prices[1] - (100.0 - 100.0 * Math.exp(-0.05 * 0.5)),
      ) < 1e-10,
    );
    assert.ok(Math.abs(deltas[0] - deltas[1] - 1.0) < 1e-10);
    assert.ok(Math.abs(gammas[0] - gammas[1]) < 1e-10);
    eng.free();
  }

  // 5. LiveEngine put, revision, commit, commitAt, null-padding, and guards
  {
    const plan = compile(ROLLING_AND_CS_SCRIPT);
    const liveEng = LiveEngine.build(plan);

    const p1A = liveEng.put({ timestamp: 1n, symbol: "A", close: 10.0 });
    assert.equal(p1A.ma2, 10.0);
    assert.equal(p1A.cs_rank, null);

    // Guard: step() must fail without mutating state while uncommitted put() exists
    assert.throws(
      () =>
        liveEng.step([
          { timestamp: 2n, symbol: "A", close: 14.0 },
          { timestamp: 2n, symbol: "B", close: 18.0 },
        ]),
      (err) =>
        err instanceof RingStateError &&
        err.message.includes("uncommitted put"),
    );

    liveEng.put({ timestamp: 1n, symbol: "B", close: 20.0 });
    assert.equal(liveEng.numEntities, 2n);
    const c1 = liveEng.commit();
    assert.deepEqual(colValues(c1, "ma2"), [10.0, 20.0]);
    assert.deepEqual(colValues(c1, "cs_rank"), [1.0, 2.0]);

    // Guard: empty commit() fails
    assert.throws(
      () => liveEng.commit(),
      (err) => err instanceof RingStateError,
    );

    // Tick 2: A revised 12.0 -> 14.0; B missing -> null-padded on commit
    liveEng.put({ timestamp: 2n, symbol: "A", close: 12.0 });
    const p2Rev = liveEng.put({ timestamp: 2n, symbol: "A", close: 14.0 });
    assert.equal(p2Rev.ma2, 12.0);
    assert.equal(p2Rev.cs_rank, null);
    const c2 = liveEng.commit();

    // Tick 3: empty tick via commitAt(3n)
    const c3 = liveEng.commitAt(3n);

    // Sparse parity against StreamEngine
    const streamSparse = StreamEngine.build(plan).step([
      { timestamp: 1n, symbol: "A", close: 10.0 },
      { timestamp: 1n, symbol: "B", close: 20.0 },
      { timestamp: 2n, symbol: "A", close: 14.0 },
      { timestamp: 2n, symbol: "B", close: null },
      { timestamp: 3n, symbol: "A", close: null },
      { timestamp: 3n, symbol: "B", close: null },
    ]);
    assertTablesBitEqual(streamSparse, concatTables([c1, c2, c3]));

    liveEng.free();
    plan.free();
  }

  // 6. Diagnostics (E202, E204, E205, E301) and OfflineOnly guard
  {
    const baseSchema =
      "schema {\n    timestamp: Int64\n    symbol: String\n    close: Float64\n}\n";
    assert.throws(
      () =>
        compile(
          `${baseSchema}key entity = "symbol"\nkey time = "timestamp"\nexport x = rolling_mean($close, 3)`,
        ),
      (err) => err instanceof RingStateError && err.message.includes("E202"),
    );

    const badSchemaScript =
      "schema {\n    timestamp: Int64\n    symbol: String\n    items: List(Float64)\n}\n" +
      'key entity = "symbol"\nkey time = "timestamp"\nexport x = $items\n';
    assert.throws(
      () => compile(badSchemaScript),
      (err) => err instanceof RingStateError && err.message.includes("E204"),
    );

    assert.throws(
      () =>
        compile(
          `${baseSchema}export x = rolling_mean($close, 2).over("symbol")`,
        ),
      (err) => err instanceof RingStateError && err.message.includes("E205"),
    );

    assert.throws(
      () =>
        compile(
          `${baseSchema}key entity = "symbol"\nkey time = "timestamp"\nexport x = unknown_var + 1.0`,
        ),
      (err) => err instanceof RingStateError && err.message.includes("E301"),
    );

    const offlinePlan = compile(
      `${baseSchema}key entity = "symbol"\nkey time = "timestamp"\nexport lead = lag($close, -1).over("symbol")`,
    );
    assert.equal(offlinePlan.isStreaming, false);
    assert.throws(
      () => StreamEngine.build(offlinePlan),
      (err) =>
        err instanceof RingStateError && /offline|streaming/i.test(err.message),
    );
    assert.throws(
      () => LiveEngine.build(offlinePlan),
      (err) =>
        err instanceof RingStateError && /offline|streaming/i.test(err.message),
    );
    offlinePlan.free();
  }

  // 7. Script-only schema { ... } and missing-schema E205
  {
    const inlineScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

export ma2 = rolling_mean($close, 2, min_samples=1).over("symbol")
export cs_rank = rank(ma2).over("timestamp")
`;
    const plan = compile(inlineScript, { fastMath: false });
    assert.equal(plan.entityCol, "symbol");
    assert.equal(plan.timeCol, "timestamp");
    assert.equal(plan.isStreaming, true);
    assert.deepEqual(
      new Set(fieldNames(plan.inputSchema)),
      new Set(["timestamp", "symbol", "close"]),
    );
    plan.free();

    const sEng = stream(inlineScript);
    const lEng = live(inlineScript);
    const rows = [
      { timestamp: 1n, symbol: "A", close: 10.0 },
      { timestamp: 1n, symbol: "B", close: 20.0 },
      { timestamp: 2n, symbol: "A", close: 14.0 },
      { timestamp: 2n, symbol: "B", close: 18.0 },
    ];
    const sOut = sEng.step(rows);
    const lOut = lEng.step(rows);
    assertTablesBitEqual(sOut, lOut);

    const sEng2 = StreamEngine.compile(inlineScript);
    const lEng2 = LiveEngine.compile(inlineScript);
    assertTablesBitEqual(sOut, sEng2.step(rows));
    assertTablesBitEqual(sOut, lEng2.step(rows));

    const noSchemaScript =
      'key entity = "symbol"\nkey time = "timestamp"\nexport x = $close + 1.0';
    for (const fn of [
      compile,
      stream,
      live,
      StreamEngine.compile,
      LiveEngine.compile,
    ]) {
      assert.throws(
        () => fn(noSchemaScript),
        (err) => err instanceof RingStateError && err.message.includes("E205"),
      );
    }

    lEng2.free();
    sEng2.free();
    lEng.free();
    sEng.free();
  }

  // 8. External compile-time consts (scalars, Decimal string, Date, List[Int64]/List[String])
  {
    const constScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
    fee: Decimal(18, 6)
    trade_date: Date
    sector: String
}
key entity = "symbol"
key time = "timestamp"

const W: Int64
const ALPHA: Float64
const FEE_RATE: Decimal(18, 6)
const CUTOFF: Date
const USE_EMA: Bool
const WINDOWS: List[Int64]
const SECTORS: List[String]

for w in WINDOWS {
    export ma_{w} = rolling_mean($close, w).over("symbol") * ALPHA
}
export in_pool = is_in($sector, SECTORS)
export net_fee = $fee + FEE_RATE
export after_cutoff = $trade_date >= CUTOFF
export selected = if(USE_EMA, ewm_mean($close, span=W).over("symbol"), rolling_mean($close, W).over("symbol"))
`;
    const consts = {
      W: 2,
      ALPHA: 1.5,
      FEE_RATE: "0.000250",
      CUTOFF: new Date(Date.UTC(2024, 0, 2)),
      USE_EMA: true,
      WINDOWS: [2, 3],
      SECTORS: ["TECH", "FIN"],
    };
    const plan = compile(constScript, { consts });
    const names = new Set(fieldNames(plan.outputSchema));
    for (const col of [
      "ma_2",
      "ma_3",
      "in_pool",
      "net_fee",
      "after_cutoff",
      "selected",
    ]) {
      assert.ok(names.has(col), `missing output col ${col}`);
    }

    assert.throws(
      () => compile(constScript),
      (err) => err instanceof RingStateError && err.message.includes("E205"),
    );
    assert.throws(
      () => compile(constScript, { consts: { ...consts, EXTRA: 1 } }),
      (err) => err instanceof RingStateError && err.message.includes("E301"),
    );
    assert.throws(
      () => compile(constScript, { consts: { ...consts, W: 2.5 } }),
      (err) => err instanceof RingStateError && err.message.includes("E401"),
    );
    // Date object must not silently coerce to Int64
    assert.throws(
      () =>
        compile(constScript, {
          consts: { ...consts, W: new Date(Date.UTC(2024, 0, 2)) },
        }),
      (err) => err instanceof RingStateError && err.message.includes("E401"),
    );
    // Invalid Date -> RangeError
    assert.throws(
      () =>
        compile(constScript, {
          consts: { ...consts, CUTOFF: new Date("invalid") },
        }),
      (err) => err instanceof RangeError,
    );
    plan.free();

    // Negative zero (-0.0) must preserve IEEE-754 sign bit in scalar and array consts
    const negZeroScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"
const Z: Float64
const ZS: List[Float64]
export z_out = Z
for x in ZS {
    export arr_out = x
}
`;
    const nzEng = stream(negZeroScript, {
      consts: { Z: -0.0, ZS: [-0.0] },
    });
    const nzOut = nzEng.step({
      timestamp: new BigInt64Array([1n]),
      symbol: ["A"],
      close: new Float64Array([1.0]),
    });
    assert.ok(
      Object.is(colValues(nzOut, "z_out")[0], -0),
      "scalar -0.0 must preserve sign bit",
    );
    assert.ok(
      Object.is(colValues(nzOut, "arr_out")[0], -0),
      "array -0.0 must preserve sign bit",
    );
    nzEng.free();
  }

  // 9. Formal Lean 4 plan verification over WASM (streaming + OfflineOnly)
  {
    const streamingScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"
const W: Int64
export ma = rolling_mean($close, W).over("symbol")
export rk = rank(ma).over("timestamp")
`;
    const streamingPlan = compile(streamingScript, { consts: { W: 3 } });
    assert.strictEqual(streamingPlan.isStreaming, true);
    const res = streamingPlan.verifyLean();
    assert.strictEqual(res.passed, true);
    assert.deepStrictEqual(res.issues, []);
    streamingPlan.free();

    const offlineScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"
export fut = lag($close, -1).over("symbol")
`;
    const offlinePlan = compile(offlineScript);
    assert.strictEqual(offlinePlan.isStreaming, false);
    const offlineRes = offlinePlan.verifyLean();
    assert.strictEqual(offlineRes.passed, false);
    assert.ok(offlineRes.issues.length > 0, "expected non-empty issues");
    offlinePlan.free();
  }

  // 10. Multi-Timeframe resample (cn_a live + closed, high-TF rank, Stream == Live + Lean 4)
  {
    const mtfScript = `
schema {
    timestamp: Datetime("ms")
    symbol: String
    close: Float64
    volume: Float64
}
key entity = "symbol"
key time = "timestamp"

resample m5 = "5m" (session = "cn_a", align = "live", closed = "right", pre_open = "merge_first") {
    let c = last($close)
    let vwap = sum($close * $volume) / sum($volume)
    export ma2 = rolling_mean(c, 2).over("symbol")
    export rk = rank(vwap).over("timestamp")
}

resample m15 = "15m" (session = "cn_a", align = "closed", closed = "right", pre_open = "merge_first") {
    let c = last($close)
    export ma2 = rolling_mean(c, 2).over("symbol")
    export rk = rank(c).over("timestamp")
}

export m5_ma2 = m5.ma2
export m5_rk = m5.rk
export m15_ma2 = m15.ma2
export m15_rk = m15.rk
export spread = ($close - m5.ma2) + m5.rk
`;
    const dayMs = 86_400_000n;
    const minMs = 60_000n;
    const day = 19_755n;
    const times = [day * dayMs + BigInt(9 * 60 + 25) * minMs];
    for (let m = 1; m <= 30; m++) {
      times.push(day * dayMs + BigInt(9 * 60 + 30 + m) * minMs);
    }

    const tsArr = [];
    const symArr = [];
    const closeArr = [];
    const volArr = [];
    for (let ti = 0; ti < times.length; ti++) {
      for (const [si, sym] of ["A", "B"].entries()) {
        tsArr.push(times[ti]);
        symArr.push(sym);
        closeArr.push(100.0 + si * 10.0 + ti * 0.5 + Math.sin(ti * 0.4 + si));
        volArr.push(100.0 + ((ti * 7 + si * 11) % 40));
      }
    }

    const mtfTable = new Table({
      timestamp: makeVector(
        makeData({
          type: new TimestampMillisecond(),
          length: tsArr.length,
          data: BigInt64Array.from(tsArr),
        }),
      ),
      symbol: vectorFromArray(symArr, new Utf8()),
      close: vectorFromArray(closeArr, new Float64()),
      volume: vectorFromArray(volArr, new Float64()),
    });

    const mtfPlan = compile(mtfScript);
    assert.strictEqual(mtfPlan.isStreaming, true);
    const leanRes = mtfPlan.verifyLean();
    assert.strictEqual(leanRes.passed, true);
    assert.deepStrictEqual(leanRes.issues, []);

    const streamEng = StreamEngine.build(mtfPlan);
    const liveEng = LiveEngine.build(mtfPlan);
    const streamOut = streamEng.step(mtfTable);
    const liveOut = liveEng.step(mtfTable);
    assertTablesBitEqual(streamOut, liveOut);

    const m15Vals = colValues(streamOut, "m15_ma2");
    assert.ok(
      m15Vals[m15Vals.length - 1] !== null,
      "expected populated m15_ma2 after two closed 15m bars",
    );

    streamEng.free();
    liveEng.free();
    mtfPlan.free();
  }

  // 11. ViewGraph Extensions (group_view + dollar_bar + chained event_view, Stream == Live + Lean 4)
  {
    const vgScript = `
schema {
    timestamp: Datetime("ms")
    symbol: String
    sector: String
    close: Float64
    ret: Float64
    volume: Float64
}
key entity = "symbol"
key time = "timestamp"

resample m5 = "5m" (align = "live") {
    let c = last($close)
    let v = mean($volume)
    export ma2 = rolling_mean(c, 2).over("symbol")
    export vol_m5 = v
}

group_view sector_idx (by = $sector) {
    let s_ret = mean($ret)
    let s_vol = sum($volume)
    export mom = rolling_sum(s_ret, 3).over("sector")
    export rk = rank(s_vol, pct = true).over("timestamp")
}

resample dv = dollar_bar($close * $volume, threshold = 20000.0, align = "live") {
    let c = last($close)
    export ma2 = rolling_mean(c, 2).over("symbol")
}

event_view big_vol (when = $volume > 1.15 * m5.vol_m5) {
    export ev_ret = rolling_mean($ret, 3).over("symbol")
}

export sec_mom = sector_idx.mom
export sec_rk = sector_idx.rk
export dv_ma2 = dv.ma2
export ev_ret = big_vol.ev_ret
export alpha = ($close - dv.ma2) + fill_null(sector_idx.mom, 0.0) + fill_null(big_vol.ev_ret, 0.0)
`;
    const dayMs = 86_400_000n;
    const minMs = 60_000n;
    const day = 19_755n;
    const syms = [
      ["A", "Tech"],
      ["B", "Tech"],
      ["C", "Fin"],
      ["D", null],
    ];

    const tsArr = [];
    const symArr = [];
    const secArr = [];
    const closeArr = [];
    const retArr = [];
    const volArr = [];
    for (let m = 1; m <= 20; m++) {
      const t = day * dayMs + BigInt(9 * 60 + 30 + m) * minMs;
      for (const [si, [sym, sec]] of syms.entries()) {
        tsArr.push(t);
        symArr.push(sym);
        secArr.push(sec);
        closeArr.push(100.0 + si * 10.0 + m * 0.6);
        retArr.push(Math.sin(m * 0.35 + si) * 0.02);
        volArr.push((m + si) % 3 === 0 ? 220.0 : 80.0);
      }
    }

    const vgTable = new Table({
      timestamp: makeVector(
        makeData({
          type: new TimestampMillisecond(),
          length: tsArr.length,
          data: BigInt64Array.from(tsArr),
        }),
      ),
      symbol: vectorFromArray(symArr, new Utf8()),
      sector: vectorFromArray(secArr, new Utf8()),
      close: vectorFromArray(closeArr, new Float64()),
      ret: vectorFromArray(retArr, new Float64()),
      volume: vectorFromArray(volArr, new Float64()),
    });

    const vgPlan = compile(vgScript);
    assert.strictEqual(vgPlan.isStreaming, true);
    const leanRes = vgPlan.verifyLean();
    assert.strictEqual(leanRes.passed, true);
    assert.deepStrictEqual(leanRes.issues, []);

    const streamEng = StreamEngine.build(vgPlan);
    const liveEng = LiveEngine.build(vgPlan);
    const streamOut = streamEng.step(vgTable);
    const liveOut = liveEng.step(vgTable);
    assertTablesBitEqual(streamOut, liveOut);

    const evVals = colValues(streamOut, "ev_ret");
    assert.ok(
      evVals.some((v) => v !== null),
      "expected chained event_view to trigger at least once",
    );
    const dvVals = colValues(streamOut, "dv_ma2");
    assert.ok(
      dvVals[dvVals.length - 1] !== null,
      "expected populated dv_ma2 at final row",
    );
    assert.strictEqual(
      colValues(streamOut, "sec_mom")[3],
      null,
      "null sector must yield null sec_mom",
    );

    streamEng.free();
    liveEng.free();
    vgPlan.free();
  }

  // 12. Deterministic state snapshots (dumps / loads) on StreamEngine & LiveEngine
  {
    const ckptScript = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"
export ema = ewm_mean($close, span = 4).over("symbol")
export ma = rolling_mean($close, 3).over("symbol")
export rk = rank(ema).over("timestamp")
`;
    const plan = compile(ckptScript);
    const makeSlice = (start, end) => {
      const ts = [];
      const syms = [];
      const closes = [];
      for (let t = start; t <= end; t++) {
        ts.push(BigInt(t), BigInt(t));
        syms.push("A", "B");
        closes.push(10.0 + t * 1.25, 20.0 + t * 0.75);
      }
      return {
        timestamp: BigInt64Array.from(ts),
        symbol: syms,
        close: Float64Array.from(closes),
      };
    };

    const refEng = StreamEngine.build(plan);
    const refOut = refEng.step(makeSlice(1, 8));
    refEng.free();

    const s1 = StreamEngine.build(plan);
    s1.step(makeSlice(1, 4));
    const blobS = s1.dumps();
    assert.ok(blobS instanceof Uint8Array && blobS.length > 29);
    assert.deepStrictEqual(blobS, s1.dumps());
    const s2 = StreamEngine.build(plan);
    s2.loads(blobS);
    const tailS = s2.step(makeSlice(5, 8));
    assert.deepStrictEqual(
      colValues(tailS, "ema"),
      colValues(refOut, "ema").slice(8),
    );
    assert.deepStrictEqual(
      colValues(tailS, "rk"),
      colValues(refOut, "rk").slice(8),
    );
    s1.free();
    s2.free();

    const l1 = LiveEngine.build(plan);
    l1.step(makeSlice(1, 4));
    const blobL = l1.dumps();
    assert.deepStrictEqual(blobL, l1.dumps());
    l1.put({ timestamp: 5n, symbol: "A", close: 16.25 });
    assert.throws(() => l1.dumps(), RingStateError);

    const l2 = LiveEngine.build(plan);
    assert.throws(() => l2.loads(blobL.slice(0, -1)), RingStateError);
    l2.loads(blobL);
    const tailL = l2.step(makeSlice(5, 8));
    assert.deepStrictEqual(
      colValues(tailL, "ema"),
      colValues(refOut, "ema").slice(8),
    );
    l1.free();
    l2.free();
    plan.free();
  }

  console.log("ringstate-ts test_core: ALL CHECKS PASSED");
}

await main();
