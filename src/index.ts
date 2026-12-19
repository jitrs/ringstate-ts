import {
  DataType,
  Precision,
  RecordBatch,
  Schema,
  StructRow,
  Table,
  TimeUnit,
  type Vector,
  makeData,
  makeVector,
  tableFromIPC,
  tableToIPC,
  vectorFromArray,
} from "apache-arrow";
import ffiInit, {
  FfiErrorException,
  LiveEngine as FfiLiveEngine,
  Plan as FfiPlan,
  StreamEngine as FfiStreamEngine,
  compile as ffiCompile,
  type CompileOptions as FfiCompileOptions,
} from "../pkg/ringstate_ffi.js";

export type WasmInput = BufferSource | Response | WebAssembly.Module;

/** Accepted column value container for columnar object inputs. */
export type ColumnValues = ArrayLike<unknown> | Iterable<unknown>;

/** Accepted multi-row tabular input types for StreamEngine.step and LiveEngine.step. */
export type TableInput =
  | Table
  | RecordBatch
  | Uint8Array
  | Readonly<Record<string, ColumnValues>>
  | ReadonlyArray<Record<string, unknown>>;

/** Accepted single-row input types for LiveEngine.put. */
export type LiveRowInput =
  | Table
  | RecordBatch
  | Map<string, unknown>
  | StructRow
  | Record<string, unknown>
  | object;

export interface CompileOptions {
  readonly fastMath?: boolean;
  readonly eggIterLimit?: number | null;
  readonly eggNodeLimit?: number | null;
  readonly entityCol?: string | null;
  readonly timeCol?: string | null;
}

export class RingStateError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RingStateError";
  }
}

let initialized = false;

/** Initialize the RingState WASM module (works in both Browser and Node.js). */
export async function init(wasmInput?: WasmInput): Promise<void> {
  if (initialized && wasmInput === undefined) return;
  if (wasmInput !== undefined) {
    await ffiInit(wasmInput);
  } else {
    const wasmUrl = new URL("../pkg/ringstate_ffi_bg.wasm", import.meta.url);
    if (wasmUrl.protocol === "file:") {
      const { readFile } = await import("node:fs/promises");
      await ffiInit(await readFile(wasmUrl));
    } else {
      await ffiInit(await fetch(wasmUrl));
    }
  }
  initialized = true;
}

function wrapError<T>(fn: () => T): T {
  try {
    return fn();
  } catch (err) {
    if (err instanceof FfiErrorException) {
      throw new RingStateError(err.value.message);
    }
    throw err;
  }
}

function toFfiOptions(options?: CompileOptions): FfiCompileOptions | null {
  if (!options) return null;
  return {
    fastMath: options.fastMath ?? false,
    eggIterLimit: options.eggIterLimit ?? null,
    eggNodeLimit: options.eggNodeLimit ?? null,
    entityCol: options.entityCol ?? null,
    timeCol: options.timeCol ?? null,
  };
}

function schemaToIpc(schema: Schema | Table): Uint8Array {
  const empty = schema instanceof Schema ? new Table(schema) : new Table(schema.schema);
  return tableToIPC(empty, "stream");
}

function ipcToSchema(ipcBytes: Uint8Array): Schema {
  return tableFromIPC(ipcBytes).schema;
}

function ipcToTable(ipcBytes: Uint8Array): Table {
  return tableFromIPC(ipcBytes);
}

function dateToTimestampBigInt(date: Date, unit: TimeUnit): bigint {
  const ms = date.getTime();
  if (!Number.isFinite(ms)) {
    throw new Error("Invalid Date value for Timestamp column");
  }
  const msBig = BigInt(Math.trunc(ms));
  switch (unit) {
    case TimeUnit.SECOND:
      return msBig / 1000n;
    case TimeUnit.MILLISECOND:
      return msBig;
    case TimeUnit.MICROSECOND:
      return msBig * 1000n;
    case TimeUnit.NANOSECOND:
      return msBig * 1_000_000n;
    default:
      throw new Error(`Unsupported Arrow Timestamp unit: ${String(unit)}`);
  }
}

function buildNullBitmap(nullFlags: boolean[]): { nullBitmap: Uint8Array; nullCount: number } {
  const byteLength = (nullFlags.length + 7) >> 3;
  const nullBitmap = new Uint8Array(byteLength);
  let nullCount = 0;
  for (let i = 0; i < nullFlags.length; i++) {
    if (nullFlags[i]) {
      nullCount++;
    } else {
      nullBitmap[i >> 3] |= 1 << (i & 7);
    }
  }
  return { nullBitmap, nullCount };
}

function valuesToVector(name: string, rawValues: ColumnValues, dtype: DataType): Vector {
  // Fast paths for matching TypedArrays
  if (DataType.isFloat(dtype)) {
    if (dtype.precision === Precision.DOUBLE && rawValues instanceof Float64Array) {
      return makeVector(rawValues);
    }
    if (dtype.precision === Precision.SINGLE && rawValues instanceof Float32Array) {
      return makeVector(rawValues);
    }
  } else if (DataType.isInt(dtype)) {
    if (dtype.bitWidth === 64) {
      if (dtype.isSigned && rawValues instanceof BigInt64Array) {
        return makeVector(rawValues);
      }
      if (!dtype.isSigned && rawValues instanceof BigUint64Array) {
        return makeVector(rawValues);
      }
    } else if (dtype.isSigned) {
      if (
        (dtype.bitWidth === 8 && rawValues instanceof Int8Array) ||
        (dtype.bitWidth === 16 && rawValues instanceof Int16Array) ||
        (dtype.bitWidth === 32 && rawValues instanceof Int32Array)
      ) {
        return makeVector(rawValues);
      }
    } else {
      if (
        (dtype.bitWidth === 8 && rawValues instanceof Uint8Array) ||
        (dtype.bitWidth === 16 && rawValues instanceof Uint16Array) ||
        (dtype.bitWidth === 32 && rawValues instanceof Uint32Array)
      ) {
        return makeVector(rawValues);
      }
    }
  } else if (DataType.isTimestamp(dtype)) {
    if (rawValues instanceof BigInt64Array) {
      return makeVector(makeData({ type: dtype, length: rawValues.length, data: rawValues }));
    }
  } else if (DataType.isDuration(dtype)) {
    if (rawValues instanceof BigInt64Array) {
      return makeVector(makeData({ type: dtype, length: rawValues.length, data: rawValues }));
    }
  }

  const arr: unknown[] = Array.isArray(rawValues) ? rawValues : Array.from(rawValues);

  if (DataType.isInt(dtype) && dtype.bitWidth === 64) {
    const out: (bigint | null)[] = new Array(arr.length);
    for (let i = 0; i < arr.length; i++) {
      const val = arr[i];
      if (val === null || val === undefined) {
        out[i] = null;
        continue;
      }
      let bi: bigint;
      if (typeof val === "bigint") {
        bi = val;
      } else if (typeof val === "number") {
        if (!Number.isSafeInteger(val)) {
          throw new Error(
            `Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${val}`,
          );
        }
        bi = BigInt(val);
      } else {
        throw new Error(
          `Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${typeof val}`,
        );
      }
      if (!dtype.isSigned && bi < 0n) {
        throw new Error(
          `Column '${name}' expects a non-negative integer for ${dtype.toString()}, got ${bi}`,
        );
      }
      out[i] = bi;
    }
    return vectorFromArray(out, dtype);
  }

  if (DataType.isTimestamp(dtype)) {
    let needsBigIntPath = false;
    for (let i = 0; i < arr.length; i++) {
      const val = arr[i];
      if (val instanceof Date || typeof val === "bigint") {
        needsBigIntPath = true;
        break;
      }
    }
    if (needsBigIntPath) {
      const bigArr = new BigInt64Array(arr.length);
      const nullFlags: boolean[] = new Array(arr.length).fill(false);
      let hasNull = false;
      for (let i = 0; i < arr.length; i++) {
        const val = arr[i];
        if (val === null || val === undefined) {
          nullFlags[i] = true;
          hasNull = true;
          bigArr[i] = 0n;
        } else if (val instanceof Date) {
          bigArr[i] = dateToTimestampBigInt(val, dtype.unit);
        } else if (typeof val === "bigint") {
          bigArr[i] = val;
        } else if (typeof val === "number") {
          if (!Number.isFinite(val)) {
            throw new Error(
              `Column '${name}' expects a finite epoch number for ${dtype.toString()}, got ${val}`,
            );
          }
          bigArr[i] = BigInt(Math.trunc(val));
        } else {
          throw new Error(
            `Column '${name}' expects a Date, BigInt, or epoch-ms number for ${dtype.toString()}, got ${typeof val}`,
          );
        }
      }
      if (hasNull) {
        const { nullBitmap, nullCount } = buildNullBitmap(nullFlags);
        return makeVector(
          makeData({ type: dtype, length: arr.length, nullCount, data: bigArr, nullBitmap }),
        );
      }
      return makeVector(makeData({ type: dtype, length: arr.length, data: bigArr }));
    }
    const out: (number | null)[] = new Array(arr.length);
    for (let i = 0; i < arr.length; i++) {
      const val = arr[i];
      if (val === null || val === undefined) {
        out[i] = null;
      } else if (typeof val === "number") {
        out[i] = val;
      } else {
        throw new Error(
          `Column '${name}' expects a Date, BigInt, or epoch-ms number for ${dtype.toString()}, got ${typeof val}`,
        );
      }
    }
    return vectorFromArray(out, dtype);
  }

  if (DataType.isDuration(dtype)) {
    const bigArr = new BigInt64Array(arr.length);
    const nullFlags: boolean[] = new Array(arr.length).fill(false);
    let hasNull = false;
    for (let i = 0; i < arr.length; i++) {
      const val = arr[i];
      if (val === null || val === undefined) {
        nullFlags[i] = true;
        hasNull = true;
        bigArr[i] = 0n;
      } else if (typeof val === "bigint") {
        bigArr[i] = val;
      } else if (typeof val === "number") {
        if (!Number.isSafeInteger(val)) {
          throw new Error(
            `Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${val}`,
          );
        }
        bigArr[i] = BigInt(val);
      } else {
        throw new Error(
          `Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${typeof val}`,
        );
      }
    }
    if (hasNull) {
      const { nullBitmap, nullCount } = buildNullBitmap(nullFlags);
      return makeVector(
        makeData({ type: dtype, length: arr.length, nullCount, data: bigArr, nullBitmap }),
      );
    }
    return makeVector(makeData({ type: dtype, length: arr.length, data: bigArr }));
  }

  const out: unknown[] = new Array(arr.length);
  for (let i = 0; i < arr.length; i++) {
    out[i] = arr[i] === undefined ? null : arr[i];
  }
  return vectorFromArray(out, dtype);
}

function normalizeColumnValues(name: string, col: unknown): ArrayLike<unknown> {
  if (ArrayBuffer.isView(col) && !(col instanceof DataView)) {
    return col as unknown as ArrayLike<unknown>;
  }
  if (Array.isArray(col)) {
    return col;
  }
  if (col !== null && typeof col === "object") {
    if ("length" in col && typeof (col as ArrayLike<unknown>).length === "number") {
      return col as ArrayLike<unknown>;
    }
    if (Symbol.iterator in col) {
      return Array.from(col as Iterable<unknown>);
    }
  }
  throw new TypeError(
    `Column '${name}' in columnar object must be an Array, TypedArray, or Iterable`,
  );
}

function tableInputToIpc(data: TableInput, getInputSchema: () => Schema): Uint8Array {
  if (data instanceof Uint8Array) {
    return data;
  }
  if (data instanceof Table) {
    return tableToIPC(data, "stream");
  }
  if (data instanceof RecordBatch) {
    return tableToIPC(new Table(data), "stream");
  }
  if (Array.isArray(data)) {
    const schema = getInputSchema();
    if (data.length === 0) {
      return tableToIPC(new Table(schema), "stream");
    }
    const fieldByName = new Map(schema.fields.map((f) => [f.name, f]));
    const keySet = new Set<string>();
    for (let i = 0; i < data.length; i++) {
      const row = data[i];
      if (row === null || typeof row !== "object" || Array.isArray(row)) {
        throw new TypeError(
          `Row element at index ${i} must be a non-null plain object, got ${row === null ? "null" : Array.isArray(row) ? "Array" : typeof row}`,
        );
      }
      for (const key of Object.keys(row)) {
        keySet.add(key);
      }
    }
    if (keySet.size === 0) {
      throw new Error("Row objects for step() cannot be empty");
    }
    const keys = Array.from(keySet);
    const unknown = keys.filter((k) => !fieldByName.has(k));
    if (unknown.length > 0) {
      const expected = schema.fields.map((f) => f.name).join(", ");
      throw new Error(
        `Unknown column(s) for step(): [${unknown.join(", ")}]. Expected columns in inputSchema: [${expected}]`,
      );
    }
    const cols: Record<string, Vector> = {};
    for (const key of keys) {
      const colArr = new Array<unknown>(data.length);
      for (let i = 0; i < data.length; i++) {
        colArr[i] = (data[i] as Record<string, unknown>)[key];
      }
      cols[key] = valuesToVector(key, colArr, fieldByName.get(key)!.type);
    }
    return tableToIPC(new Table(cols), "stream");
  }
  if (
    data !== null &&
    typeof data === "object" &&
    !(data instanceof Date) &&
    !(data instanceof Map) &&
    !(data instanceof Set) &&
    !(data instanceof RegExp) &&
    !ArrayBuffer.isView(data) &&
    !(data instanceof ArrayBuffer)
  ) {
    const entries = Object.entries(data as Record<string, ColumnValues>);
    if (entries.length === 0) {
      throw new Error("Columnar object input for step() cannot be empty");
    }
    const schema = getInputSchema();
    const fieldByName = new Map(schema.fields.map((f) => [f.name, f]));
    const unknown = entries.filter(([k]) => !fieldByName.has(k)).map(([k]) => k);
    if (unknown.length > 0) {
      const expected = schema.fields.map((f) => f.name).join(", ");
      throw new Error(
        `Unknown column(s) for step(): [${unknown.join(", ")}]. Expected columns in inputSchema: [${expected}]`,
      );
    }
    const normalized: [string, ArrayLike<unknown>][] = entries.map(([k, v]) => [
      k,
      normalizeColumnValues(k, v),
    ]);
    const expectedLen = normalized[0][1].length;
    const firstName = normalized[0][0];
    for (let i = 1; i < normalized.length; i++) {
      const [colName, colVals] = normalized[i];
      if (colVals.length !== expectedLen) {
        throw new Error(
          `All columns in columnar object must have the same length: '${firstName}' has ${expectedLen}, '${colName}' has ${colVals.length}`,
        );
      }
    }
    const cols: Record<string, Vector> = {};
    for (const [colName, colVals] of normalized) {
      cols[colName] = valuesToVector(colName, colVals, fieldByName.get(colName)!.type);
    }
    return tableToIPC(new Table(cols), "stream");
  }
  throw new TypeError(
    "Unsupported tabular input for step(): expected Arrow Table, RecordBatch, Arrow IPC Uint8Array, columnar object, or array of row objects",
  );
}

function extractRowEntries(row: unknown): [string, unknown][] {
  if (row === null || row === undefined || typeof row !== "object" || Array.isArray(row)) {
    throw new TypeError(
      "Unsupported row input for LiveEngine.put: expected a 1-row Arrow Table/RecordBatch, plain object, Map, or Arrow StructRow",
    );
  }
  if (row instanceof Map) {
    const entries: [string, unknown][] = [];
    for (const [k, v] of row.entries()) {
      if (typeof k !== "string") {
        throw new TypeError(`LiveEngine.put Map keys must be strings, got ${typeof k}`);
      }
      entries.push([k, v]);
    }
    return entries;
  }
  if (row instanceof StructRow) {
    return Object.entries(row.toJSON() as Record<string, unknown>);
  }
  const maybeJson = row as { toJSON?: unknown };
  if (!(row instanceof Date) && typeof maybeJson.toJSON === "function") {
    const plain = (maybeJson.toJSON as () => unknown)();
    if (plain !== null && typeof plain === "object" && !Array.isArray(plain)) {
      return Object.entries(plain as Record<string, unknown>);
    }
  }
  return Object.entries(row as Record<string, unknown>);
}

function rowToTable(row: LiveRowInput, inputSchema: Schema): Table {
  if (row instanceof Table) {
    return row;
  }
  if (row instanceof RecordBatch) {
    return new Table(row);
  }
  const entries = extractRowEntries(row);
  if (entries.length === 0) {
    throw new Error("Row object for LiveEngine.put cannot be empty");
  }
  const fieldByName = new Map(inputSchema.fields.map((f) => [f.name, f]));
  const unknown = entries.filter(([k]) => !fieldByName.has(k)).map(([k]) => k);
  if (unknown.length > 0) {
    const expected = inputSchema.fields.map((f) => f.name).join(", ");
    throw new Error(
      `Unknown column(s) for LiveEngine.put: [${unknown.join(", ")}]. Expected columns in inputSchema: [${expected}]`,
    );
  }
  const cols: Record<string, Vector> = {};
  for (const [name, val] of entries) {
    const field = fieldByName.get(name)!;
    cols[name] = valuesToVector(name, [val], field.type);
  }
  return new Table(cols);
}

interface MetadataInner {
  inputSchemaIpc(): Uint8Array;
  outputSchemaIpc(): Uint8Array;
  entityCol(): string;
  timeCol(): string;
  explain(): string;
  dispose(): void;
}

abstract class MetadataBase<T extends MetadataInner> {
  /** @internal */
  readonly _inner: T;
  private _cachedInputSchema: Schema | null = null;

  protected constructor(inner: T) {
    this._inner = inner;
  }

  protected _getInputSchema(): Schema {
    if (this._cachedInputSchema === null) {
      this._cachedInputSchema = this.inputSchema;
    }
    return this._cachedInputSchema;
  }

  get inputSchema(): Schema {
    return ipcToSchema(wrapError(() => this._inner.inputSchemaIpc()));
  }

  get outputSchema(): Schema {
    return ipcToSchema(wrapError(() => this._inner.outputSchemaIpc()));
  }

  get entityCol(): string {
    return this._inner.entityCol();
  }

  get timeCol(): string {
    return this._inner.timeCol();
  }

  explain(): string {
    return this._inner.explain();
  }

  free(): void {
    this._inner.dispose();
  }
}

/** Compiled RingState execution plan backed by an immutable frozen DAG. */
export class Plan extends MetadataBase<FfiPlan> {
  /** @internal */
  constructor(inner: FfiPlan) {
    super(inner);
  }

  get isStreaming(): boolean {
    return this._inner.isStreaming();
  }
}

/** Compile a RingState script against an Arrow Schema or Table into a reusable Plan. */
export function compile(script: string, schema: Schema | Table, options?: CompileOptions): Plan {
  const inner = wrapError(() => ffiCompile(script, schemaToIpc(schema), toFfiOptions(options)));
  return new Plan(inner);
}

/** Stateful incremental streaming engine supporting 1..K full cross-section ticks per step. */
export class StreamEngine extends MetadataBase<FfiStreamEngine> {
  private constructor(inner: FfiStreamEngine) {
    super(inner);
  }

  static build(plan: Plan): StreamEngine {
    const inner = wrapError(() => FfiStreamEngine.build(plan._inner));
    if (!inner) {
      throw new RingStateError("Failed to build StreamEngine: plan is not streaming-admissible");
    }
    return new StreamEngine(inner);
  }

  static compile(script: string, schema: Schema | Table, options?: CompileOptions): StreamEngine {
    const plan = compile(script, schema, options);
    try {
      return StreamEngine.build(plan);
    } finally {
      plan.free();
    }
  }

  step(ticks: TableInput): Table {
    const ipc = tableInputToIpc(ticks, () => this._getInputSchema());
    return ipcToTable(wrapError(() => this._inner.step(ipc)));
  }
}

/** Stateful Semantic-B live-table engine with 1-entity put previews, null-padded flush, and full-tick step. */
export class LiveEngine extends MetadataBase<FfiLiveEngine> {
  private constructor(inner: FfiLiveEngine) {
    super(inner);
  }

  static build(plan: Plan): LiveEngine {
    const inner = wrapError(() => FfiLiveEngine.build(plan._inner));
    if (!inner) {
      throw new RingStateError("Failed to build LiveEngine: plan is not streaming-admissible");
    }
    return new LiveEngine(inner);
  }

  static compile(script: string, schema: Schema | Table, options?: CompileOptions): LiveEngine {
    const plan = compile(script, schema, options);
    try {
      return LiveEngine.build(plan);
    } finally {
      plan.free();
    }
  }

  /**
   * Advance by 1..K full cross-section ticks (identical to StreamEngine.step).
   *
   * Throws RingStateError without mutating state if there is uncommitted put() data.
   */
  step(ticks: TableInput): Table {
    const ipc = tableInputToIpc(ticks, () => this._getInputSchema());
    return ipcToTable(wrapError(() => this._inner.step(ipc)));
  }

  /**
   * Insert or revise a single entity row.
   *
   * Accepts a 1-row Arrow Table/RecordBatch, a plain JS object or class instance,
   * a Map<string, unknown>, or an Arrow StructRow (e.g. table.get(i)).
   */
  put(row: LiveRowInput): Table {
    const table = row instanceof Table ? row : rowToTable(row, this._getInputSchema());
    return ipcToTable(wrapError(() => this._inner.put(tableToIPC(table, "stream"))));
  }

  flush(): Table {
    return ipcToTable(wrapError(() => this._inner.flush()));
  }

  flushAt(ts: bigint): Table {
    return ipcToTable(wrapError(() => this._inner.flushAt(ts)));
  }

  get numEntities(): bigint {
    return wrapError(() => this._inner.numEntities());
  }
}

/** Compile a RingState script directly into a StreamEngine. */
export function stream(script: string, schema: Schema | Table, options?: CompileOptions): StreamEngine {
  return StreamEngine.compile(script, schema, options);
}

/** Compile a RingState script directly into a LiveEngine. */
export function live(script: string, schema: Schema | Table, options?: CompileOptions): LiveEngine {
  return LiveEngine.compile(script, schema, options);
}
