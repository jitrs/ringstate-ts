import assert from "node:assert/strict";
import {
  Field,
  Float64,
  Int64,
  List,
  Schema,
  Table,
  TimestampMillisecond,
  Utf8,
  tableToIPC,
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

const SCRIPT = `
key entity = "sensor_id"
key time = "ts"
ma2 = MEAN($reading, 2).over("sensor_id")
cs_rank = RANK(ma2).over("ts")
`;

const PANEL_SCHEMA = new Schema([
  new Field("ts", new Int64(), false),
  new Field("sensor_id", new Utf8(), false),
  new Field("reading", new Float64(), true),
  new Field("unused", new Float64(), true),
]);

const LIVE_SCHEMA = new Schema([
  new Field("ts", new Int64(), false),
  new Field("sensor_id", new Utf8(), false),
  new Field("reading", new Float64(), true),
]);

function makePanelTable(rows, withUnused = false) {
  const cols = {
    ts: vectorFromArray(
      BigInt64Array.from(rows.map((r) => BigInt(r.ts))),
      new Int64(),
    ),
    sensor_id: vectorFromArray(
      rows.map((r) => r.sensor_id),
      new Utf8(),
    ),
    reading: vectorFromArray(
      rows.map((r) => r.reading),
      new Float64(),
    ),
  };
  if (withUnused) {
    cols.unused = vectorFromArray(
      rows.map((_, i) => i + 1.0),
      new Float64(),
    );
  }
  return new Table(cols);
}

function fieldNames(schema) {
  return schema.fields.map((f) => f.name);
}

function colValues(table, colName) {
  const col = table.getChild(colName);
  assert.ok(col, `missing column ${colName}`);
  const out = [];
  for (let i = 0; i < table.numRows; i++) {
    out.push(col.get(i));
  }
  return out;
}

function assertApprox(actual, expected, eps = 1e-12, label = "") {
  if (expected === null || actual === null) {
    assert.equal(actual, expected, `${label}: expected ${expected}, got ${actual}`);
    return;
  }
  if (Number.isNaN(expected) || Number.isNaN(actual)) {
    assert.ok(
      Number.isNaN(actual) && Number.isNaN(expected),
      `${label}: expected ${expected}, got ${actual}`,
    );
    return;
  }
  assert.ok(
    Math.abs(actual - expected) <= eps,
    `${label}: expected ${expected}, got ${actual}`,
  );
}

function assertTablesEqual(actual, expected) {
  assert.deepEqual(fieldNames(actual.schema), fieldNames(expected.schema));
  assert.equal(actual.numRows, expected.numRows);
  for (const name of fieldNames(actual.schema)) {
    const aVals = colValues(actual, name);
    const eVals = colValues(expected, name);
    for (let i = 0; i < aVals.length; i++) {
      if (typeof aVals[i] === "number" || typeof eVals[i] === "number") {
        assertApprox(aVals[i], eVals[i], 1e-12, `col=${name} row=${i}`);
      } else {
        assert.equal(aVals[i], eVals[i], `col=${name} row=${i}`);
      }
    }
  }
}

function concatTables(tables) {
  const names = fieldNames(tables[0].schema);
  const cols = {};
  for (const name of names) {
    const field = tables[0].schema.fields.find((f) => f.name === name);
    const merged = [];
    for (const t of tables) {
      merged.push(...colValues(t, name));
    }
    cols[name] = vectorFromArray(merged, field.type);
  }
  return new Table(cols);
}

async function run() {
  // 1. Initialize WASM (Node.js auto-loads ringstate_ffi_bg.wasm via file URL)
  await init();

  // 2. Compile with pure apache-arrow Schema and verify Plan metadata
  const plan = compile(SCRIPT, PANEL_SCHEMA);
  assert.ok(plan instanceof Plan);
  assert.equal(plan.entityCol, "sensor_id");
  assert.equal(plan.timeCol, "ts");
  assert.equal(plan.isStreaming, true);
  assert.ok(plan.explain().length > 0);
  assert.deepEqual(new Set(fieldNames(plan.inputSchema)), new Set(["ts", "sensor_id", "reading"]));
  assert.ok(!fieldNames(plan.inputSchema).includes("unused"));
  assert.deepEqual(
    new Set(fieldNames(plan.outputSchema)),
    new Set(["ts", "sensor_id", "ma2", "cs_rank"]),
  );

  // 3. Verify Plan reuse via .build(plan) and 1-step stream(...) / live(...)
  const sBuilt = StreamEngine.build(plan);
  const lBuilt = LiveEngine.build(plan);
  const sDirect = stream(SCRIPT, PANEL_SCHEMA);
  const lDirect = live(SCRIPT, PANEL_SCHEMA);

  for (const eng of [sBuilt, lBuilt, sDirect, lDirect]) {
    assert.equal(eng.entityCol, "sensor_id");
    assert.equal(eng.timeCol, "ts");
    assert.deepEqual(new Set(fieldNames(eng.inputSchema)), new Set(["ts", "sensor_id", "reading"]));
    assert.deepEqual(
      new Set(fieldNames(eng.outputSchema)),
      new Set(["ts", "sensor_id", "ma2", "cs_rank"]),
    );
    assert.equal(eng.explain(), plan.explain());
  }

  // 4. StreamEngine.step: 1 tick followed by 3 ticks in a single call
  const fullPanelRows = [
    { ts: 1, sensor_id: "S1", reading: 10.0 },
    { ts: 1, sensor_id: "S2", reading: 20.0 },
    { ts: 2, sensor_id: "S1", reading: 14.0 },
    { ts: 2, sensor_id: "S2", reading: 18.0 },
    { ts: 3, sensor_id: "S1", reading: 16.0 },
    { ts: 3, sensor_id: "S2", reading: 22.0 },
    { ts: 4, sensor_id: "S1", reading: 20.0 },
    { ts: 4, sensor_id: "S2", reading: 16.0 },
  ];
  const tick1 = makePanelTable(fullPanelRows.slice(0, 2), true);
  const ticks2To4 = makePanelTable(fullPanelRows.slice(2), true);
  const out1 = sBuilt.step(tick1);
  const outRest = sBuilt.step(ticks2To4);
  assert.equal(out1.numRows, 2);
  assert.equal(outRest.numRows, 6);
  const combinedMulti = concatTables([out1, outRest]);

  // Verify against tick-by-tick on sDirect
  const tickByTickOuts = [];
  for (let i = 0; i < fullPanelRows.length; i += 2) {
    tickByTickOuts.push(sDirect.step(makePanelTable(fullPanelRows.slice(i, i + 2), true)));
  }
  assertTablesEqual(combinedMulti, concatTables(tickByTickOuts));

  // Spot-check exact values:
  // ts=1: S1 ma2=10, S2 ma2=20 -> cs_rank=[0, 1] (or [0.5, 1.0] - parity already verified)
  // ts=2: S1 ma2=(10+14)/2=12, S2 ma2=(20+18)/2=19
  // ts=4: S1 ma2=(16+20)/2=18, S2 ma2=(22+16)/2=19
  const ma2Vals = colValues(combinedMulti, "ma2");
  assertApprox(ma2Vals[0], 10.0);
  assertApprox(ma2Vals[1], 20.0);
  assertApprox(ma2Vals[2], 12.0);
  assertApprox(ma2Vals[3], 19.0);
  assertApprox(ma2Vals[6], 18.0);
  assertApprox(ma2Vals[7], 19.0);

  // 5. LiveEngine Semantic-B intra-bar revision + null CS preview + flush() null-padding
  //    matching StreamEngine on the exact same sparse panel!
  const livePlan = compile(SCRIPT, LIVE_SCHEMA);
  const liveEng = LiveEngine.build(livePlan);
  const refStream = StreamEngine.build(livePlan);

  const row1 = (ts, sensorId, reading) =>
    makePanelTable([{ ts, sensor_id: sensorId, reading }]);

  // Tick 1: S1=10.0 -> revise S1 at ts=1 to 12.0 (zero double-counting), S2=20.0
  const p1 = liveEng.put(row1(1, "S1", 10.0));
  assert.equal(p1.numRows, 1);
  assert.deepEqual(fieldNames(p1.schema), ["ma2", "cs_rank"]);
  assertApprox(colValues(p1, "ma2")[0], 10.0);
  assert.equal(colValues(p1, "cs_rank")[0], null);

  const p1Rev = liveEng.put(row1(1, "S1", 12.0));
  assert.equal(p1Rev.numRows, 1);
  assert.deepEqual(fieldNames(p1Rev.schema), fieldNames(p1.schema));
  assertApprox(colValues(p1Rev, "ma2")[0], 12.0); // NOT (10+12)/2 = 11.0!
  assert.equal(colValues(p1Rev, "cs_rank")[0], null);

  const p1S2 = liveEng.put(row1(1, "S2", 20.0));
  assert.equal(colValues(p1S2, "cs_rank")[0], null);
  assert.equal(liveEng.numEntities, 2n);

  const f1 = liveEng.flush();
  assert.equal(f1.numRows, 2);
  assert.deepEqual(fieldNames(f1.schema), fieldNames(p1.schema));

  // Tick 2: S1=16.0 -> revise to 18.0, S2=24.0
  const p2Init = liveEng.put(row1(2, "S1", 16.0));
  assertApprox(colValues(p2Init, "ma2")[0], 14.0); // (12+16)/2
  assert.equal(colValues(p2Init, "cs_rank")[0], null);

  const p2Rev = liveEng.put(row1(2, "S1", 18.0));
  assertApprox(colValues(p2Rev, "ma2")[0], 15.0); // (12+18)/2, NOT (16+18)/2
  assert.equal(colValues(p2Rev, "cs_rank")[0], null);

  liveEng.put(row1(2, "S2", 24.0));
  const f2 = liveEng.flush();

  // Tick 3: only S1 arrives (22.0); S2 is silent -> flushAt(3n) null-pads S2!
  liveEng.put(row1(3, "S1", 22.0));
  const f3 = liveEng.flushAt(3n);
  assert.equal(f3.numRows, 2);

  const liveAll = concatTables([f1, f2, f3]);

  // Exact same sparse panel fed to StreamEngine in 1 multi-tick step call
  const sparsePanel = makePanelTable([
    { ts: 1, sensor_id: "S1", reading: 12.0 },
    { ts: 1, sensor_id: "S2", reading: 20.0 },
    { ts: 2, sensor_id: "S1", reading: 18.0 },
    { ts: 2, sensor_id: "S2", reading: 24.0 },
    { ts: 3, sensor_id: "S1", reading: 22.0 },
    { ts: 3, sensor_id: "S2", reading: null },
  ]);
  const streamAll = refStream.step(sparsePanel);
  assertTablesEqual(liveAll, streamAll);

  // 6. LiveEngine.step: 1 tick + 3 ticks in 1 call matching StreamEngine,
  //    plus uncommitted-put guard (throws RingStateError without mutating state) -> flush() -> step()
  const liveStepEng = LiveEngine.build(livePlan);
  const liveStepOut1 = liveStepEng.step(makePanelTable(fullPanelRows.slice(0, 2)));
  const liveStepOutRest = liveStepEng.step(makePanelTable(fullPanelRows.slice(2)));
  assert.equal(liveStepOut1.numRows, 2);
  assert.equal(liveStepOutRest.numRows, 6);
  assertTablesEqual(concatTables([liveStepOut1, liveStepOutRest]), combinedMulti);

  // Put uncommitted row at ts=5 -> step(ts=6) MUST throw RingStateError without mutating state
  const livePut5 = liveStepEng.put({ ts: 5, sensor_id: "S1", reading: 26.0 });
  assert.equal(livePut5.numRows, 1);
  assertApprox(colValues(livePut5, "ma2")[0], 23.0); // (20 + 26) / 2
  assert.equal(colValues(livePut5, "cs_rank")[0], null);

  const tick6 = makePanelTable([
    { ts: 6, sensor_id: "S1", reading: 30.0 },
    { ts: 6, sensor_id: "S2", reading: 14.0 },
  ]);
  assert.throws(
    () => liveStepEng.step(tick6),
    (err) => err instanceof RingStateError && err.message.includes("flush()"),
  );

  // State must remain completely intact: flush() commits ts=5 (with S2 null-padded), then step(tick6) succeeds!
  const flushed5 = liveStepEng.flush();
  assert.equal(flushed5.numRows, 2);
  const stepped6 = liveStepEng.step(tick6);
  assert.equal(stepped6.numRows, 2);

  // Verify full sequence (ticks 1..4 + sparse tick 5 + tick 6) against fresh StreamEngine
  const refFullStream = StreamEngine.build(livePlan);
  const expectedFull = refFullStream.step(
    makePanelTable([
      ...fullPanelRows,
      { ts: 5, sensor_id: "S1", reading: 26.0 },
      { ts: 5, sensor_id: "S2", reading: null },
      { ts: 6, sensor_id: "S1", reading: 30.0 },
      { ts: 6, sensor_id: "S2", reading: 14.0 },
    ]),
  );
  assertTablesEqual(
    concatTables([liveStepOut1, liveStepOutRest, flushed5, stepped6]),
    expectedFull,
  );

  // 7. LiveEngine.put with JS row objects: plain object (number ts -> BigInt), class instance,
  //    Map, apache-arrow StructRow (table.get(0)), RecordBatch, Date -> Timestamp, & unknown-column error
  class SensorTick {
    constructor(ts, sensor_id, reading) {
      this.ts = ts;
      this.sensor_id = sensor_id;
      this.reading = reading;
    }
  }

  const rowObjLive = LiveEngine.build(livePlan);
  const rowObjRefStream = StreamEngine.build(livePlan);

  // Tick 1: plain JS object (number ts coerced to BigInt) + Map
  const po1 = rowObjLive.put({ ts: 1, sensor_id: "S1", reading: 10.0 });
  assertApprox(colValues(po1, "ma2")[0], 10.0);
  const mapRow = new Map([
    ["ts", 1],
    ["sensor_id", "S2"],
    ["reading", 20.0],
  ]);
  const po2 = rowObjLive.put(mapRow);
  assertApprox(colValues(po2, "ma2")[0], 20.0);
  const rf1 = rowObjLive.flush();

  // Tick 2: apache-arrow StructRow (table.get(0)) + class instance
  const srcTable = makePanelTable([{ ts: 2, sensor_id: "S1", reading: 14.0 }]);
  const structRow = srcTable.get(0);
  const po3 = rowObjLive.put(structRow);
  assertApprox(colValues(po3, "ma2")[0], 12.0); // (10 + 14) / 2
  const po4 = rowObjLive.put(new SensorTick(2, "S2", 18.0));
  assertApprox(colValues(po4, "ma2")[0], 19.0); // (20 + 18) / 2
  const rf2 = rowObjLive.flush();

  // Tick 3: RecordBatch (1-row) + Map with null reading
  const batchRow = makePanelTable([{ ts: 3, sensor_id: "S1", reading: 16.0 }]).batches[0];
  rowObjLive.put(batchRow);
  rowObjLive.put(
    new Map([
      ["ts", 3n],
      ["sensor_id", "S2"],
      ["reading", null],
    ]),
  );
  const rf3 = rowObjLive.flush();

  const expectedRowObj = rowObjRefStream.step(
    makePanelTable([
      { ts: 1, sensor_id: "S1", reading: 10.0 },
      { ts: 1, sensor_id: "S2", reading: 20.0 },
      { ts: 2, sensor_id: "S1", reading: 14.0 },
      { ts: 2, sensor_id: "S2", reading: 18.0 },
      { ts: 3, sensor_id: "S1", reading: 16.0 },
      { ts: 3, sensor_id: "S2", reading: null },
    ]),
  );
  assertTablesEqual(concatTables([rf1, rf2, rf3]), expectedRowObj);

  // Unknown column in plain JS object & Map must throw a clear Error
  assert.throws(
    () => rowObjLive.put({ ts: 4, sensor_id: "S1", reading: 1.0, bogus: 99 }),
    (err) => err instanceof Error && err.message.includes("bogus"),
  );
  assert.throws(
    () =>
      rowObjLive.put(
        new Map([
          ["ts", 4],
          ["sensor_id", "S1"],
          ["unknown_col", 1.0],
        ]),
      ),
    (err) => err instanceof Error && err.message.includes("unknown_col"),
  );
  // Non-safe-integer number for Int64 column must throw
  assert.throws(
    () => rowObjLive.put({ ts: 1.5, sensor_id: "S1", reading: 1.0 }),
    (err) => err instanceof Error && err.message.includes("safe integer"),
  );

  // Date -> BigInt coercion for TimestampMillisecond column
  const tsSchema = new Schema([
    new Field("ts", new TimestampMillisecond(), false),
    new Field("sensor_id", new Utf8(), false),
    new Field("reading", new Float64(), true),
  ]);
  const tsLive = live(SCRIPT, tsSchema);
  const tsPut1 = tsLive.put({
    ts: new Date("2025-01-01T00:00:00.000Z"),
    sensor_id: "S1",
    reading: 10.0,
  });
  assertApprox(colValues(tsPut1, "ma2")[0], 10.0);
  tsLive.flush();
  const tsPut2 = tsLive.put({
    ts: new Date("2025-01-01T00:01:00.000Z"),
    sensor_id: "S1",
    reading: 20.0,
  });
  assertApprox(colValues(tsPut2, "ma2")[0], 15.0);
  tsLive.flush();

  // 8. Zero-dependency multi-row tabular inputs in StreamEngine.step & LiveEngine.step
  const baselineTable = makePanelTable(fullPanelRows);
  const baselineIpc = tableToIPC(baselineTable, "stream");

  // 8a. Raw Arrow IPC Uint8Array passthrough
  const ipcStream = StreamEngine.build(livePlan);
  const ipcLive = LiveEngine.build(livePlan);
  assertTablesEqual(ipcStream.step(baselineIpc), combinedMulti);
  assertTablesEqual(ipcLive.step(baselineIpc), combinedMulti);

  // 8b. RecordBatch input
  const batchStream = StreamEngine.build(livePlan);
  const batchLive = LiveEngine.build(livePlan);
  assertTablesEqual(batchStream.step(baselineTable.batches[0]), combinedMulti);
  assertTablesEqual(batchLive.step(baselineTable.batches[0]), combinedMulti);

  // 8c. Columnar object (Float64Array + number[] -> BigInt)
  const colObj = {
    ts: fullPanelRows.map((r) => r.ts),
    sensor_id: fullPanelRows.map((r) => r.sensor_id),
    reading: Float64Array.from(fullPanelRows.map((r) => r.reading)),
  };
  const colStream = StreamEngine.build(livePlan);
  const colLive = LiveEngine.build(livePlan);
  assertTablesEqual(colStream.step(colObj), combinedMulti);
  assertTablesEqual(colLive.step(colObj), combinedMulti);

  // Columnar object with null values (matches sparsePanel / streamAll)
  const sparseColObj = {
    ts: [1, 1, 2, 2, 3, 3],
    sensor_id: ["S1", "S2", "S1", "S2", "S1", "S2"],
    reading: [12.0, 20.0, 18.0, 24.0, 22.0, null],
  };
  const sparseColStream = StreamEngine.build(livePlan);
  const sparseColLive = LiveEngine.build(livePlan);
  assertTablesEqual(sparseColStream.step(sparseColObj), streamAll);
  assertTablesEqual(sparseColLive.step(sparseColObj), streamAll);

  // Columnar object with Iterable (generator) column values
  function* genReadings() {
    yield* [12.0, 20.0, 18.0, 24.0, 22.0, null];
  }
  const iterColStream = StreamEngine.build(livePlan);
  assertTablesEqual(
    iterColStream.step({
      ts: [1, 1, 2, 2, 3, 3],
      sensor_id: ["S1", "S2", "S1", "S2", "S1", "S2"],
      reading: genReadings(),
    }),
    streamAll,
  );

  // 8d. Array of row objects (with null values)
  const sparseRowArr = [
    { ts: 1, sensor_id: "S1", reading: 12.0 },
    { ts: 1, sensor_id: "S2", reading: 20.0 },
    { ts: 2, sensor_id: "S1", reading: 18.0 },
    { ts: 2, sensor_id: "S2", reading: 24.0 },
    { ts: 3, sensor_id: "S1", reading: 22.0 },
    { ts: 3, sensor_id: "S2", reading: null },
  ];
  const rowArrStream = StreamEngine.build(livePlan);
  const rowArrLive = LiveEngine.build(livePlan);
  assertTablesEqual(rowArrStream.step(sparseRowArr), streamAll);
  assertTablesEqual(rowArrLive.step(sparseRowArr), streamAll);

  // Array of row objects with Date -> TimestampMillisecond and null reading
  const tsStepStream = stream(SCRIPT, tsSchema);
  const tsStepLive = live(SCRIPT, tsSchema);
  const tsRows = [
    { ts: new Date("2025-01-01T00:00:00.000Z"), sensor_id: "S1", reading: 10.0 },
    { ts: new Date("2025-01-01T00:00:00.000Z"), sensor_id: "S2", reading: 20.0 },
    { ts: new Date("2025-01-01T00:01:00.000Z"), sensor_id: "S1", reading: 20.0 },
    { ts: new Date("2025-01-01T00:01:00.000Z"), sensor_id: "S2", reading: null },
  ];
  const tsStreamOut = tsStepStream.step(tsRows);
  const tsLiveOut = tsStepLive.step(tsRows);
  assertTablesEqual(tsStreamOut, tsLiveOut);
  assert.equal(tsStreamOut.numRows, 4);
  assertApprox(colValues(tsStreamOut, "ma2")[0], 10.0);
  assertApprox(colValues(tsStreamOut, "ma2")[2], 15.0);

  // Nullable TimestampMillisecond (Date + null) exercises buildNullBitmap
  const nullableTsSchema = new Schema([
    new Field("ts", new Int64(), false),
    new Field("sensor_id", new Utf8(), false),
    new Field("event_ts", new TimestampMillisecond(), true),
  ]);
  const nullableTsScript = `
key entity = "sensor_id"
key time = "ts"
has_event = $event_ts.is_not_null()
`;
  const nullableTsStream = stream(nullableTsScript, nullableTsSchema);
  const nullableTsOut = nullableTsStream.step([
    { ts: 1, sensor_id: "S1", event_ts: new Date("2025-01-01T00:00:00.000Z") },
    { ts: 1, sensor_id: "S2", event_ts: null },
  ]);
  assert.deepEqual(colValues(nullableTsOut, "has_event"), [true, false]);

  // 8e. Empty array [] -> encodes as 0-row Table(schema), rejected by engine with RingStateError
  assert.throws(
    () => rowArrStream.step([]),
    (err) => err instanceof RingStateError && err.message.includes("at least one row"),
  );

  // 8f. Error cases for tabular inputs
  assert.throws(
    () => colStream.step({}),
    (err) => err instanceof Error && err.message.includes("empty"),
  );
  assert.throws(
    () => colStream.step({ ts: [1], sensor_id: ["S1"], reading: [1.0], bogus: [2.0] }),
    (err) => err instanceof Error && err.message.includes("bogus"),
  );
  assert.throws(
    () => colStream.step([{ ts: 1, sensor_id: "S1", reading: 1.0, bogus: 2.0 }]),
    (err) => err instanceof Error && err.message.includes("bogus"),
  );
  assert.throws(
    () => colStream.step({ ts: [1, 2], sensor_id: ["S1"], reading: [1.0, 2.0] }),
    (err) => err instanceof Error && err.message.includes("length"),
  );
  assert.throws(
    () => colStream.step([42]),
    (err) => err instanceof TypeError,
  );
  assert.throws(
    () => colStream.step([null]),
    (err) => err instanceof TypeError,
  );
  for (const badInput of [
    12345,
    null,
    "not a table",
    new Date(),
    new Map(),
    new Set(),
    /regex/,
    new ArrayBuffer(8),
    new Float64Array([1.0]),
  ]) {
    assert.throws(
      () => colStream.step(badInput),
      (err) => err instanceof TypeError,
      `Expected TypeError for ${String(badInput)}`,
    );
  }

  // 9. Verify E204 / E205 / E301 error handling
  const badTypeSchema = new Schema([
    new Field("ts", new Int64(), false),
    new Field("sensor_id", new Utf8(), false),
    new Field("vals", new List(new Field("item", new Float64(), true)), true),
  ]);
  assert.throws(
    () =>
      compile(
        'key entity = "sensor_id"\nkey time = "ts"\nx = $ts + 1',
        badTypeSchema,
      ),
    (err) => err instanceof RingStateError && err.message.includes("E204"),
  );

  assert.throws(
    () => compile("x = $reading + 1.0", PANEL_SCHEMA),
    (err) => err instanceof RingStateError && err.message.includes("E205"),
  );

  assert.throws(
    () =>
      compile("x = $reading + 1.0", PANEL_SCHEMA, {
        entityCol: "nonexistent_entity",
        timeCol: "ts",
      }),
    (err) => err instanceof RingStateError && err.message.includes("E301"),
  );

  // 10. Free all handles
  plan.free();
  sBuilt.free();
  lBuilt.free();
  sDirect.free();
  lDirect.free();
  livePlan.free();
  liveEng.free();
  refStream.free();
  liveStepEng.free();
  refFullStream.free();
  rowObjLive.free();
  rowObjRefStream.free();
  tsLive.free();
  ipcStream.free();
  ipcLive.free();
  batchStream.free();
  batchLive.free();
  colStream.free();
  colLive.free();
  sparseColStream.free();
  sparseColLive.free();
  rowArrStream.free();
  rowArrLive.free();
  tsStepStream.free();
  tsStepLive.free();
  iterColStream.free();
  nullableTsStream.free();

  console.log("ringstate-ts WASM E2E: ALL CHECKS PASSED");
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
