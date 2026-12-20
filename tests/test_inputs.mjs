// Zero-external-dependency input adapter suite for ringstate-ts.
// Covers multi-row inputs (Arrow Table, RecordBatch, raw IPC Uint8Array, columnar
// TypedArray/Array, row-object array), single-row LiveEngine.put() inputs (Table,
// RecordBatch, plain object, Map, Arrow StructRow, class instance with toJSON),
// temporal unit handling (Timestamp ms/us/ns, Date32, Duration), and validation errors.
import assert from "node:assert/strict";
import {
  Table,
  TimestampMillisecond,
  Utf8,
  makeData,
  makeVector,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";
import {
  LiveEngine,
  RingStateError,
  StreamEngine,
  compile,
  init,
  live,
  stream,
} from "../dist/index.js";

const SCRIPT = `
schema {
    timestamp: Int64
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "timestamp"

export ma2 = MEAN($close, 2).over("symbol")
export cs_rank = RANK(ma2).over("timestamp")
`;

function colValues(table, name) {
  const vec = table.getChild(name);
  const out = [];
  for (let i = 0; i < vec.length; i++) out.push(vec.get(i));
  return out;
}

function assertTablesEqual(a, b) {
  assert.deepEqual(
    a.schema.fields.map((f) => f.name),
    b.schema.fields.map((f) => f.name),
  );
  assert.equal(a.numRows, b.numRows);
  for (const f of a.schema.fields) {
    assert.deepEqual(colValues(a, f.name), colValues(b, f.name));
  }
}

class CustomTick {
  constructor(timestamp, symbol, close) {
    this.timestamp = timestamp;
    this.symbol = symbol;
    this.close = close;
  }
  toJSON() {
    return {
      timestamp: this.timestamp,
      symbol: this.symbol,
      close: this.close,
    };
  }
}

async function main() {
  // Concurrent init() calls share a single in-flight initialization promise.
  await Promise.all([init(), init()]);

  const plan = compile(SCRIPT);
  const arrowTable = new Table({
    timestamp: makeVector(new BigInt64Array([1n, 1n, 2n, 2n])),
    symbol: vectorFromArray(["A", "B", "A", "B"], new Utf8()),
    close: makeVector(new Float64Array([10.0, 20.0, 14.0, 18.0])),
  });
  const recordBatch = arrowTable.batches[0];
  const rawIpc = tableToIPC(arrowTable, "stream");
  const columnarTyped = {
    timestamp: new BigInt64Array([1n, 1n, 2n, 2n]),
    symbol: ["A", "B", "A", "B"],
    close: new Float64Array([10.0, 20.0, 14.0, 18.0]),
  };
  const columnarJs = {
    timestamp: [1, 1, 2, 2],
    symbol: ["A", "B", "A", "B"],
    close: [10.0, 20.0, 14.0, 18.0],
  };
  const rowObjects = [
    { timestamp: 1n, symbol: "A", close: 10.0 },
    { timestamp: 1n, symbol: "B", close: 20.0 },
    { timestamp: 2n, symbol: "A", close: 14.0 },
    { timestamp: 2n, symbol: "B", close: 18.0 },
  ];

  // 1. Multi-row input adapters for StreamEngine.step and LiveEngine.step
  const expected = StreamEngine.build(plan).step(arrowTable);
  for (const inp of [
    recordBatch,
    rawIpc,
    columnarTyped,
    columnarJs,
    rowObjects,
  ]) {
    const s = StreamEngine.build(plan);
    const l = LiveEngine.build(plan);
    assertTablesEqual(s.step(inp), expected);
    assertTablesEqual(l.step(inp), expected);
    s.free();
    l.free();
  }

  // 2. Extra columns ignored across all input formats and engines
  {
    const extraTable = new Table({
      timestamp: makeVector(new BigInt64Array([1n, 1n, 2n, 2n])),
      symbol: vectorFromArray(["A", "B", "A", "B"], new Utf8()),
      close: makeVector(new Float64Array([10.0, 20.0, 14.0, 18.0])),
      extra: makeVector(new Float64Array([99.0, 98.0, 97.0, 96.0])),
    });
    const extraRb = extraTable.batches[0];
    const extraIpc = tableToIPC(extraTable, "stream");
    const extraColumnarTyped = {
      timestamp: new BigInt64Array([1n, 1n, 2n, 2n]),
      symbol: ["A", "B", "A", "B"],
      close: new Float64Array([10.0, 20.0, 14.0, 18.0]),
      extra: new Float32Array([1.0, 2.0]),
    };
    const extraColumnarJs = {
      timestamp: [1, 1, 2, 2],
      symbol: ["A", "B", "A", "B"],
      close: [10.0, 20.0, 14.0, 18.0],
      extra: ["ignored"],
    };
    const extraRowObjects = rowObjects.map((r, i) => ({
      ...r,
      extra: `x${i}`,
    }));
    for (const inp of [
      extraTable,
      extraRb,
      extraIpc,
      extraColumnarTyped,
      extraColumnarJs,
      extraRowObjects,
    ]) {
      const s = StreamEngine.build(plan);
      const l = LiveEngine.build(plan);
      assertTablesEqual(s.step(inp), expected);
      assertTablesEqual(l.step(inp), expected);
      s.free();
      l.free();
    }
  }

  // 3. Multi-row validation errors (adapter + Rust missing column & dtype mismatch)
  {
    const s = StreamEngine.build(plan);
    assert.throws(() => s.step({}), /cannot be empty/);
    assert.throws(() => s.step([{}]), /cannot be empty/);
    assert.throws(
      () => s.step({ timestamp: [1n, 2n], symbol: ["A"], close: [1.0, 2.0] }),
      /same length/,
    );
    assert.throws(() => s.step(12345), TypeError);

    const missingTable = new Table({
      timestamp: makeVector(new BigInt64Array([1n, 1n])),
      symbol: vectorFromArray(["A", "B"], new Utf8()),
    });
    const missingInputs = [
      missingTable,
      missingTable.batches[0],
      tableToIPC(missingTable, "stream"),
      { timestamp: new BigInt64Array([1n, 1n]), symbol: ["A", "B"] },
      { extra: [1, 2] },
      [{ timestamp: 1n, symbol: "A" }],
    ];
    for (const bad of missingInputs) {
      assert.throws(
        () => s.step(bad),
        (err) =>
          err instanceof RingStateError &&
          /missing required input column|is missing from Arrow IPC stream/.test(
            err.message,
          ),
      );
      const l = LiveEngine.build(plan);
      assert.throws(
        () => l.step(bad),
        (err) =>
          err instanceof RingStateError &&
          /missing required input column|is missing from Arrow IPC stream/.test(
            err.message,
          ),
      );
      l.free();
    }

    const f32Table = new Table({
      timestamp: makeVector(new BigInt64Array([1n, 1n])),
      symbol: vectorFromArray(["A", "B"], new Utf8()),
      close: makeVector(new Float32Array([10.0, 20.0])),
    });
    const mismatchedInputs = [
      f32Table,
      f32Table.batches[0],
      tableToIPC(f32Table, "stream"),
      {
        timestamp: new BigInt64Array([1n, 1n]),
        symbol: ["A", "B"],
        close: new Float32Array([10.0, 20.0]),
      },
      {
        timestamp: new BigInt64Array([1n, 1n]),
        symbol: ["A", "B"],
        close: new Int32Array([10, 20]),
      },
    ];
    for (const bad of mismatchedInputs) {
      assert.throws(
        () => s.step(bad),
        (err) =>
          err instanceof RingStateError &&
          err.message.includes("type mismatch"),
      );
      const l = LiveEngine.build(plan);
      assert.throws(
        () => l.step(bad),
        (err) =>
          err instanceof RingStateError &&
          err.message.includes("type mismatch"),
      );
      l.free();
    }
    s.free();
  }

  // 4. Single-row LiveEngine.put() adapters (including extra columns, missing & mismatch errors)
  {
    const rowTable = new Table({
      timestamp: makeVector(new BigInt64Array([1n])),
      symbol: vectorFromArray(["A"], new Utf8()),
      close: makeVector(new Float64Array([10.0])),
    });
    const rowTableExtra = new Table({
      timestamp: makeVector(new BigInt64Array([1n])),
      symbol: vectorFromArray(["A"], new Utf8()),
      close: makeVector(new Float64Array([10.0])),
      extra: makeVector(new Float32Array([1.0])),
    });
    const rowRb = rowTable.batches[0];
    const structRow = rowTable.get(0);
    const mapRow = new Map([
      ["timestamp", 1n],
      ["symbol", "A"],
      ["close", 10.0],
      ["extra", "ignored"],
    ]);
    const candidates = [
      rowTable,
      rowRb,
      rowTableExtra,
      { timestamp: 1n, symbol: "A", close: 10.0 },
      { timestamp: 1n, symbol: "A", close: 10.0, bogus: 0 },
      mapRow,
      structRow,
      new CustomTick(1n, "A", 10.0),
    ];

    let expectedPreview = null;
    for (const rowObj of candidates) {
      const l = LiveEngine.build(plan);
      const preview = l.put(rowObj);
      if (expectedPreview === null) {
        expectedPreview = preview;
      } else {
        assert.deepEqual(preview, expectedPreview);
      }
      const committed = l.commit();
      assert.deepEqual(colValues(committed, "ma2"), [10.0]);
      assert.deepEqual(colValues(committed, "cs_rank"), [1.0]);
      l.free();
    }

    const l = LiveEngine.build(plan);
    assert.throws(() => l.put({}), /cannot be empty/);
    assert.throws(() => l.put(42), TypeError);
    for (const badRow of [
      { timestamp: 1n, symbol: "A" },
      { extra: 1 },
      new Map([
        ["timestamp", 1n],
        ["symbol", "A"],
      ]),
      new Table({
        timestamp: makeVector(new BigInt64Array([1n])),
        symbol: vectorFromArray(["A"], new Utf8()),
      }),
    ]) {
      assert.throws(
        () => l.put(badRow),
        (err) =>
          err instanceof RingStateError &&
          /missing required input column|is missing from Arrow IPC stream/.test(
            err.message,
          ),
      );
    }
    const f32Row = new Table({
      timestamp: makeVector(new BigInt64Array([1n])),
      symbol: vectorFromArray(["A"], new Utf8()),
      close: makeVector(new Float32Array([10.0])),
    });
    assert.throws(
      () => l.put(f32Row),
      (err) =>
        err instanceof RingStateError && err.message.includes("type mismatch"),
    );
    assert.throws(
      () => l.put(f32Row.batches[0]),
      (err) =>
        err instanceof RingStateError && err.message.includes("type mismatch"),
    );
    l.free();
  }

  // 5. Temporal units: Timestamp(ms), Timestamp(us) with Date/BigInt, Date32, Duration
  {
    const tsScript = `
schema {
    ts: Datetime("us")
    symbol: String
    close: Float64
    dur: Duration("us")
}
key entity = "symbol"
key time = "ts"
export ma2 = MEAN($close, 2).over("symbol")
`;
    const l = live(tsScript);
    const d1 = new Date("2025-01-01T00:00:00.000Z");
    const d1Us = BigInt(d1.getTime()) * 1000n;
    l.put({ ts: d1, symbol: "A", close: 10.0 });
    const c1 = l.commit();
    assert.deepEqual(colValues(c1, "ma2"), [10.0]);

    // commitAt takes raw physical unit (microseconds)
    const c2 = l.commitAt(d1Us + 1_000_000n);
    assert.deepEqual(colValues(c2, "ma2"), [10.0]);
    l.free();

    const dateEng = stream(
      `schema {
    dt: Date
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "dt"
export ma2 = MEAN($close, 2).over("symbol")`,
    );
    const dtOut = dateEng.step({
      dt: [
        new Date("2025-01-01T00:00:00.000Z"),
        new Date("2025-01-02T00:00:00.000Z"),
      ],
      symbol: ["A", "A"],
      close: new Float64Array([10.0, 14.0]),
    });
    assert.deepEqual(colValues(dtOut, "ma2"), [10.0, 12.0]);
    dateEng.free();

    // TimestampMillisecond with BigInt64Array fast path
    const tsMsScript = `
schema {
    ts: Datetime("ms")
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "ts"
export ma2 = MEAN($close, 2).over("symbol")
`;
    const tsMsEng = stream(tsMsScript);
    const msOut = tsMsEng.step(
      new Table({
        ts: makeVector(
          makeData({
            type: new TimestampMillisecond(),
            length: 2,
            data: new BigInt64Array([1000n, 2000n]),
          }),
        ),
        symbol: vectorFromArray(["A", "A"], new Utf8()),
        close: makeVector(new Float64Array([10.0, 14.0])),
      }),
    );
    assert.deepEqual(colValues(msOut, "ma2"), [10.0, 12.0]);
    tsMsEng.free();

    // Mixed Date + epoch-ms number arrays must scale numbers to dtype.unit (not 1000x/1e6x drift).
    const t0 = new Date("2025-01-01T00:00:00.000Z");
    const t1Ms = Date.parse("2025-01-01T00:00:01.000Z");
    const tNeg = new Date(-1500);
    for (const [unit, expectedDelta, expectedNeg] of [
      ["ms", 1_000n, -1_500n],
      ["us", 1_000_000n, -1_500_000n],
      ["ns", 1_000_000_000n, -1_500_000_000n],
    ]) {
      const mixedEng = stream(`
schema {
    ts: Datetime("${unit}")
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "ts"
export ts_out = $ts
export ma2 = MEAN($close, 2).over("symbol")
`);
      const mixedOut = mixedEng.step({
        ts: [tNeg, -1000, t0, t1Ms],
        symbol: ["A", "A", "A", "A"],
        close: new Float64Array([1.0, 2.0, 10.0, 14.0]),
      });
      const tsVec = mixedOut.getChild("ts_out");
      const rawTicks = tsVec.toArray();
      assert.equal(rawTicks[0], expectedNeg);
      assert.equal(rawTicks[3] - rawTicks[2], expectedDelta);
      assert.deepEqual(colValues(mixedOut, "ma2"), [1.0, 1.5, 6.0, 12.0]);

      // Non-safe-integer epoch-ms numbers are rejected cleanly.
      for (const badMs of [
        Number.NaN,
        Number.POSITIVE_INFINITY,
        1.5,
        Number.MAX_SAFE_INTEGER + 1,
      ]) {
        assert.throws(
          () =>
            mixedEng.step({
              ts: [badMs],
              symbol: ["A"],
              close: new Float64Array([1.0]),
            }),
          /safe-integer epoch-ms/,
        );
      }
      mixedEng.free();
    }

    // UTC Datetime("us", "UTC") accepted in StreamEngine and LiveEngine.
    const utcScript = `
schema {
    ts: Datetime("us", "UTC")
    symbol: String
    close: Float64
}
key entity = "symbol"
key time = "ts"
export ts_out = $ts
export ma2 = MEAN($close, 2).over("symbol")
`;
    const utcStream = stream(utcScript);
    const utcOut = utcStream.step({
      ts: [t0, t1Ms],
      symbol: ["A", "A"],
      close: new Float64Array([10.0, 14.0]),
    });
    const utcTicks = utcOut.getChild("ts_out").toArray();
    assert.equal(utcTicks[1] - utcTicks[0], 1_000_000n);
    assert.deepEqual(colValues(utcOut, "ma2"), [10.0, 12.0]);
    utcStream.free();

    const utcLive = live(utcScript);
    utcLive.put({ ts: t0, symbol: "A", close: 10.0 });
    assert.deepEqual(colValues(utcLive.commit(), "ma2"), [10.0]);
    utcLive.free();
  }

  // 6. Binary row wire parity (all supported types, NaN vs null vs -0.0, sliced Table, tightened validation)
  {
    const allTypesScript = `
schema {
    sym: String
    ts: Int64
    b: Bool
    i8: Int8
    i32: Int32
    u64: UInt64
    f32: Float32
    f64: Float64
    f_nan: Float64
    f_nz: Float64
    f_null: Float64
    d: Date
    t: Time
    dt_us: Datetime("us")
    du_ms: Duration("ms")
    cat: Categorical
    s: String
}
key entity = "sym"
key time = "ts"
export ob = pl.col("b")
export oi8 = pl.col("i8")
export oi32 = pl.col("i32")
export ou64 = pl.col("u64")
export of32 = pl.col("f32")
export of64 = pl.col("f64")
export onan = pl.col("f_nan")
export onz = pl.col("f_nz")
export onull = pl.col("f_null")
export od = pl.col("d")
export ot = pl.col("t")
export odt = pl.col("dt_us")
export odu = pl.col("du_ms")
export ocat = pl.col("cat")
export os = pl.col("s")
`;
    const rowObj = {
      sym: "AAPL",
      ts: 100n,
      b: true,
      i8: -7,
      i32: -70000,
      u64: 12000000000n,
      f32: 3.25,
      f64: -12.5,
      f_nan: Number.NaN,
      f_nz: -0.0,
      f_null: null,
      d: new Date("2024-01-02T00:00:00.000Z"),
      t: 34200000000000n,
      dt_us: new Date("2024-01-02T09:30:00.000Z"),
      du_ms: 2500n,
      cat: "TECH",
      s: "hello",
      extraIgnored: Symbol("ignored"),
    };
    const eng = live(allTypesScript);
    const out = eng.put(rowObj);
    assert.equal(out.ob, true);
    assert.equal(out.oi8, -7);
    assert.equal(out.oi32, -70000);
    assert.equal(out.ou64, 12000000000n);
    assert.equal(out.of32, 3.25);
    assert.equal(out.of64, -12.5);
    assert.ok(Number.isNaN(out.onan));
    assert.ok(Object.is(out.onz, -0.0));
    assert.equal(out.onull, null);
    assert.equal(out.ocat, "TECH");
    assert.equal(out.os, "hello");
    eng.free();

    // Sliced 1-row Table (offset > 0) must read row 1, not row 0
    const twoRows = new Table({
      timestamp: makeVector(new BigInt64Array([1n, 2n])),
      symbol: vectorFromArray(["A", "B"], new Utf8()),
      close: makeVector(new Float64Array([10.0, 99.5])),
    });
    const engSlice = LiveEngine.build(plan);
    const sliceOut = engSlice.put(twoRows.slice(1, 2));
    assert.equal(sliceOut.ma2, 99.5);
    engSlice.free();

    // Tightened validation on both fast path and IPC fallback (Decimal schema)
    const fastScript = `
schema { symbol: String, timestamp: Int64, close: Float64, qty: Int32, flag: Bool }
key entity = "symbol"
key time = "timestamp"
export o = pl.col("close") + pl.col("qty").cast(pl.Float64)
export f = pl.col("flag")
`;
    const fallbackScript = `
schema { symbol: String, timestamp: Int64, close: Float64, qty: Int32, flag: Bool, px: Decimal(18, 4) }
key entity = "symbol"
key time = "timestamp"
export o = pl.col("close") + pl.col("qty").cast(pl.Float64)
export f = pl.col("flag")
export p = pl.col("px")
`;
    const baseRow = {
      symbol: "A",
      timestamp: 1n,
      close: 10.0,
      qty: 5,
      flag: true,
    };
    const badPatches = [
      { close: true },
      { qty: true },
      { qty: 1.5 },
      { close: "10.0" },
      { flag: 1 },
      { symbol: 123 },
      { close: undefined },
    ];
    for (const patch of badPatches) {
      const fEng = live(fastScript);
      assert.throws(
        () => fEng.put({ ...baseRow, ...patch }),
        (err) => err instanceof RingStateError,
      );
      fEng.free();

      const fbEng = live(fallbackScript);
      assert.throws(
        () => fbEng.put({ ...baseRow, ...patch }),
        (err) => err instanceof RingStateError,
      );
      fbEng.free();
    }

    // Regression P0-1: StructRow (table.get(i)) with DateDay and Timestamp(ns) preserves exact values
    const structScript = `
schema { sym: String, ts: Int64, d: Date, dt_ns: Datetime("ns") }
key entity = "sym"
key time = "ts"
export od = pl.col("d")
export ons = pl.col("dt_ns")
`;
    const structTbl = new Table({
      sym: vectorFromArray(["A", "B"], new Utf8()),
      ts: makeVector(new BigInt64Array([1n, 2n])),
      d: makeVector(
        makeData({
          type: new (await import("apache-arrow")).DateDay(),
          length: 2,
          data: new Int32Array([1, 19724]),
        }),
      ),
      dt_ns: makeVector(
        makeData({
          type: new (await import("apache-arrow")).TimestampNanosecond(),
          length: 2,
          data: new BigInt64Array([20000007n, 1700000000000000007n]),
        }),
      ),
    });
    const srEng = live(structScript);
    const sr0 = srEng.put(structTbl.get(0));
    assert.equal(sr0.od, 1);
    assert.equal(sr0.ons, 20000007n);
    const sr1 = srEng.put(structTbl.get(1));
    assert.equal(sr1.od, 19724);
    assert.equal(sr1.ons, 1700000000000000007n);
    srEng.free();

    // Regression P1-2: prototype-chain keys like `toString` / `constructor` report missing column
    const protoScript = `
schema { sym: String, ts: Int64, toString: Float64 }
key entity = "sym"
key time = "ts"
export o = pl.col("toString")
`;
    const protoEng = live(protoScript);
    assert.throws(
      () => protoEng.put({ sym: "A", ts: 1n }),
      (err) =>
        err instanceof RingStateError &&
        err.message.includes("missing required input column 'toString'"),
    );
    protoEng.free();

    // Regression P1-3 & P1-4: Date epoch-day parity across wire & IPC + Int8 bounds + bigint->Int8 + lone surrogate
    const dateParityScript = `
schema { sym: String, ts: Int64, d: Date, i8: Int8, t: Time, px: Decimal(10, 2) }
key entity = "sym"
key time = "ts"
export od = pl.col("d")
export oi8 = pl.col("i8")
export ot = pl.col("t")
export opx = pl.col("px")
`;
    const dpEng = live(dateParityScript);
    const dpOut = dpEng.put({
      sym: "A",
      ts: 1n,
      d: 19724,
      i8: -7n,
      t: 123,
      px: null,
    });
    assert.equal(dpOut.od, 19724);
    assert.equal(dpOut.oi8, -7);
    assert.equal(dpOut.ot, 123n);
    assert.throws(
      () => dpEng.put({ sym: "A", ts: 2n, d: 19724, i8: 128, t: 0n, px: null }),
      (err) => err instanceof RingStateError,
    );
    assert.throws(
      () =>
        dpEng.put({
          sym: "A",
          ts: 2n,
          d: new Date("invalid"),
          i8: 1,
          t: 0n,
          px: null,
        }),
      (err) => err instanceof RingStateError,
    );
    assert.throws(
      () =>
        dpEng.put({
          sym: "\uD83D",
          ts: 2n,
          d: 19724,
          i8: 1,
          t: 0n,
          px: null,
        }),
      (err) => err instanceof RingStateError,
    );
    dpEng.free();

    // Lone surrogate rejected on wire fast path too
    const surrEng = live(fastScript);
    assert.throws(
      () => surrEng.put({ ...baseRow, symbol: "\uD83D" }),
      (err) => err instanceof RingStateError,
    );
    surrEng.free();

    // Regression P1: UTF-8 BOM preserved and __proto__ output binding stored as own property
    const bomProtoScript = `
schema { sym: String, ts: Int64, s: String, x: Float64 }
key entity = "sym"
key time = "ts"
export os = $s
export __proto__ = $x
`;
    const bpEng = live(bomProtoScript);
    const bpOut = bpEng.put({ sym: "A", ts: 1n, s: "\uFEFFABC", x: 42.5 });
    assert.equal(bpOut.os, "\uFEFFABC");
    assert.equal(
      Object.prototype.hasOwnProperty.call(bpOut, "__proto__"),
      true,
    );
    assert.equal(bpOut["__proto__"], 42.5);
    assert.equal(Object.getPrototypeOf(bpOut), Object.prototype);
    const bpNull = bpEng.put({ sym: "A", ts: 2n, s: "\uFEFF", x: null });
    assert.equal(bpNull.os, "\uFEFF");
    assert.equal(
      Object.prototype.hasOwnProperty.call(bpNull, "__proto__"),
      true,
    );
    assert.equal(bpNull["__proto__"], null);
    assert.equal(Object.getPrototypeOf(bpNull), Object.prototype);
    bpEng.free();
  }

  plan.free();
  console.log("ringstate-ts test_inputs: ALL CHECKS PASSED");
}

await main();
