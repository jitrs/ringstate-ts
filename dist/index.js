import { DataType, RecordBatch, StructRow, Table, TimeUnit, makeData, makeVector, tableFromIPC, tableToIPC, vectorFromArray, } from "apache-arrow";
import ffiInit, { FfiErrorException, LiveEngine as FfiLiveEngine, StreamEngine as FfiStreamEngine, compile as ffiCompile, lspAnalyze as ffiLspAnalyze, lspComplete as ffiLspComplete, lspHover as ffiLspHover, lspListOperators as ffiLspListOperators, lspSignatureHelp as ffiLspSignatureHelp, } from "../pkg/ringstate_ffi.js";
import { TsRowCodec, dateToDays, structRowToRecordBatch, tableRow0ToObject, validateJsScalarForArrow, } from "./row_wire.js";
export class RingStateError extends Error {
    constructor(message) {
        super(message);
        this.name = "RingStateError";
    }
}
let initialized = false;
let initPromise = null;
/** Initialize the RingState WASM module (works in both Browser and Node.js). */
export async function init(wasmInput) {
    if (wasmInput !== undefined) {
        await ffiInit(wasmInput);
        initialized = true;
        return;
    }
    if (initialized)
        return;
    if (initPromise !== null)
        return initPromise;
    initPromise = (async () => {
        try {
            const wasmUrl = new URL("../pkg/ringstate_ffi_bg.wasm", import.meta.url);
            if (wasmUrl.protocol === "file:") {
                const { readFile } = await import("node:fs/promises");
                await ffiInit(await readFile(wasmUrl));
            }
            else {
                await ffiInit(await fetch(wasmUrl));
            }
            initialized = true;
        }
        catch (err) {
            initPromise = null;
            throw err;
        }
    })();
    return initPromise;
}
function wrapError(fn) {
    try {
        return fn();
    }
    catch (err) {
        if (err instanceof FfiErrorException) {
            throw new RingStateError(err.value.message);
        }
        throw err;
    }
}
const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const U64_MAX = (1n << 64n) - 1n;
function toFfiConstValue(name, value) {
    if (typeof value === "boolean") {
        return { tag: "Bool", value0: value };
    }
    if (typeof value === "bigint") {
        if (value >= I64_MIN && value <= I64_MAX) {
            return { tag: "Int", value0: value };
        }
        if (value >= 0n && value <= U64_MAX) {
            return { tag: "UInt", value0: value };
        }
        throw new RangeError(`External const '${name}' bigint ${value} overflows Int64/UInt64`);
    }
    if (typeof value === "number") {
        if (!Object.is(value, -0) && Number.isSafeInteger(value)) {
            return { tag: "Int", value0: BigInt(value) };
        }
        return { tag: "Float", value0: value };
    }
    if (typeof value === "string") {
        return { tag: "String", value0: value };
    }
    if (value instanceof Date) {
        if (Number.isNaN(value.getTime())) {
            throw new RangeError(`External const '${name}' Date is invalid`);
        }
        const utcMs = Date.UTC(value.getUTCFullYear(), value.getUTCMonth(), value.getUTCDate());
        return { tag: "Date", value0: Math.floor(utcMs / 86_400_000) };
    }
    if (value instanceof BigInt64Array) {
        return { tag: "IntList", value0: value };
    }
    if (value instanceof Float64Array) {
        return { tag: "FloatList", value0: value };
    }
    if (Array.isArray(value)) {
        if (value.length === 0) {
            return { tag: "IntList", value0: [] };
        }
        if (value.every((v) => typeof v === "string")) {
            return { tag: "StringList", value0: value };
        }
        if (value.every((v) => typeof v === "bigint" ||
            (typeof v === "number" &&
                !Object.is(v, -0) &&
                Number.isSafeInteger(v)))) {
            const ints = value.map((v) => typeof v === "bigint" ? v : BigInt(v));
            for (const x of ints) {
                if (x < I64_MIN || x > I64_MAX) {
                    throw new RangeError(`External const '${name}' list element ${x} overflows Int64`);
                }
            }
            return { tag: "IntList", value0: ints };
        }
        if (value.every((v) => typeof v === "number")) {
            return { tag: "FloatList", value0: value };
        }
        throw new TypeError(`External const '${name}' array must be homogeneous integer, number, or string values`);
    }
    throw new TypeError(`Unsupported external const value for '${name}'`);
}
function toFfiOptions(options) {
    if (!options)
        return null;
    const consts = options.consts
        ? Object.entries(options.consts).map(([name, val]) => ({
            name,
            value: toFfiConstValue(name, val),
        }))
        : [];
    return {
        fastMath: options.fastMath ?? false,
        optIterLimit: options.optIterLimit ?? null,
        optNodeLimit: options.optNodeLimit ?? null,
        consts,
    };
}
function ipcToSchema(ipcBytes) {
    return tableFromIPC(ipcBytes).schema;
}
function ipcToTable(ipcBytes) {
    return tableFromIPC(ipcBytes);
}
function scaleEpochMsBigInt(msBig, unit) {
    switch (unit) {
        case TimeUnit.SECOND:
            return msBig >= 0n ? msBig / 1000n : -((-msBig + 999n) / 1000n);
        case TimeUnit.MILLISECOND:
            return msBig;
        case TimeUnit.MICROSECOND:
            return msBig * 1000n;
        case TimeUnit.NANOSECOND:
            return msBig * 1000000n;
        default:
            throw new Error(`Unsupported Arrow Timestamp unit: ${String(unit)}`);
    }
}
function epochMsToTimestampBigInt(ms, unit, columnName, dtype) {
    if (!Number.isSafeInteger(ms)) {
        throw new Error(`Column '${columnName}' expects a safe-integer epoch-ms number for ${dtype.toString()}, got ${ms}`);
    }
    return scaleEpochMsBigInt(BigInt(ms), unit);
}
function dateToTimestampBigInt(date, unit) {
    const ms = date.getTime();
    if (!Number.isFinite(ms)) {
        throw new Error("Invalid Date value for Timestamp column");
    }
    return scaleEpochMsBigInt(BigInt(Math.trunc(ms)), unit);
}
function buildNullBitmap(nullFlags) {
    const byteLength = (nullFlags.length + 7) >> 3;
    const nullBitmap = new Uint8Array(byteLength);
    let nullCount = 0;
    for (let i = 0; i < nullFlags.length; i++) {
        if (nullFlags[i]) {
            nullCount++;
        }
        else {
            nullBitmap[i >> 3] |= 1 << (i & 7);
        }
    }
    return { nullBitmap, nullCount };
}
function isNumericTypedArray(raw) {
    return (raw instanceof Float64Array ||
        raw instanceof Float32Array ||
        raw instanceof Int8Array ||
        raw instanceof Int16Array ||
        raw instanceof Int32Array ||
        raw instanceof Uint8Array ||
        raw instanceof Uint16Array ||
        raw instanceof Uint32Array ||
        raw instanceof BigInt64Array ||
        raw instanceof BigUint64Array);
}
function buildBigInt64Vector(dtype, length, bigArr, nullFlags, hasNull) {
    const nullProps = hasNull ? buildNullBitmap(nullFlags) : undefined;
    // apache-arrow declares separate makeData overloads for Timestamp and Duration.
    const makeBigIntData = makeData;
    return makeVector(makeBigIntData({ type: dtype, length, data: bigArr, ...nullProps }));
}
function valuesToVector(name, rawValues, dtype) {
    // Preserve Timestamp/Duration unit metadata for raw BigInt64Array inputs.
    if (DataType.isTimestamp(dtype) && rawValues instanceof BigInt64Array) {
        return makeVector(makeData({ type: dtype, length: rawValues.length, data: rawValues }));
    }
    if (DataType.isDuration(dtype) && rawValues instanceof BigInt64Array) {
        return makeVector(makeData({ type: dtype, length: rawValues.length, data: rawValues }));
    }
    // Preserve native Arrow vector dtype for all other TypedArrays so Rust validates mismatches.
    if (isNumericTypedArray(rawValues)) {
        return makeVector(rawValues);
    }
    const arr = Array.isArray(rawValues)
        ? rawValues
        : Array.from(rawValues);
    if (DataType.isInt(dtype) && dtype.bitWidth === 64) {
        const out = new Array(arr.length);
        for (let i = 0; i < arr.length; i++) {
            const val = arr[i];
            if (val === null || val === undefined) {
                out[i] = null;
                continue;
            }
            let bi;
            if (typeof val === "bigint") {
                bi = val;
            }
            else if (typeof val === "number") {
                if (!Number.isSafeInteger(val)) {
                    throw new Error(`Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${val}`);
                }
                bi = BigInt(val);
            }
            else {
                throw new Error(`Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${typeof val}`);
            }
            if (!dtype.isSigned && bi < 0n) {
                throw new Error(`Column '${name}' expects a non-negative integer for ${dtype.toString()}, got ${bi}`);
            }
            out[i] = bi;
        }
        return vectorFromArray(out, dtype);
    }
    if (DataType.isTimestamp(dtype)) {
        const bigArr = new BigInt64Array(arr.length);
        const nullFlags = new Array(arr.length).fill(false);
        let hasNull = false;
        for (let i = 0; i < arr.length; i++) {
            const val = arr[i];
            if (val === null || val === undefined) {
                nullFlags[i] = true;
                hasNull = true;
                bigArr[i] = 0n;
            }
            else if (val instanceof Date) {
                bigArr[i] = dateToTimestampBigInt(val, dtype.unit);
            }
            else if (typeof val === "bigint") {
                bigArr[i] = val;
            }
            else if (typeof val === "number") {
                bigArr[i] = epochMsToTimestampBigInt(val, dtype.unit, name, dtype);
            }
            else {
                throw new Error(`Column '${name}' expects a Date, BigInt, or epoch-ms number for ${dtype.toString()}, got ${typeof val}`);
            }
        }
        return buildBigInt64Vector(dtype, arr.length, bigArr, nullFlags, hasNull);
    }
    if (DataType.isDuration(dtype)) {
        const bigArr = new BigInt64Array(arr.length);
        const nullFlags = new Array(arr.length).fill(false);
        let hasNull = false;
        for (let i = 0; i < arr.length; i++) {
            const val = arr[i];
            if (val === null || val === undefined) {
                nullFlags[i] = true;
                hasNull = true;
                bigArr[i] = 0n;
            }
            else if (typeof val === "bigint") {
                bigArr[i] = val;
            }
            else if (typeof val === "number") {
                if (!Number.isSafeInteger(val)) {
                    throw new Error(`Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${val}`);
                }
                bigArr[i] = BigInt(val);
            }
            else {
                throw new Error(`Column '${name}' expects a safe integer or BigInt for ${dtype.toString()}, got ${typeof val}`);
            }
        }
        return buildBigInt64Vector(dtype, arr.length, bigArr, nullFlags, hasNull);
    }
    if (DataType.isDate(dtype) && dtype.unit === 0) {
        const intArr = new Int32Array(arr.length);
        const nullFlags = new Array(arr.length).fill(false);
        let hasNull = false;
        for (let i = 0; i < arr.length; i++) {
            const val = arr[i];
            if (val === null || val === undefined) {
                nullFlags[i] = true;
                hasNull = true;
                intArr[i] = 0;
            }
            else {
                intArr[i] = dateToDays(name, val, RingStateError);
            }
        }
        const nullProps = hasNull ? buildNullBitmap(nullFlags) : undefined;
        return makeVector(makeData({ type: dtype, length: arr.length, data: intArr, ...nullProps }));
    }
    const out = new Array(arr.length);
    for (let i = 0; i < arr.length; i++) {
        out[i] = arr[i] === undefined ? null : arr[i];
    }
    return vectorFromArray(out, dtype);
}
function normalizeColumnValues(name, col) {
    if (ArrayBuffer.isView(col) && !(col instanceof DataView)) {
        return col;
    }
    if (Array.isArray(col)) {
        return col;
    }
    if (col !== null && typeof col === "object") {
        if ("length" in col &&
            typeof col.length === "number") {
            return col;
        }
        if (Symbol.iterator in col) {
            return Array.from(col);
        }
    }
    throw new TypeError(`Column '${name}' in columnar object must be an Array, TypedArray, or Iterable`);
}
function tableInputToIpc(data, getInputSchema) {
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
        const keySet = new Set();
        for (let i = 0; i < data.length; i++) {
            const row = data[i];
            if (row === null || typeof row !== "object" || Array.isArray(row)) {
                throw new TypeError(`Row element at index ${i} must be a non-null plain object, got ${row === null ? "null" : Array.isArray(row) ? "Array" : typeof row}`);
            }
            for (const key of Object.keys(row)) {
                keySet.add(key);
            }
        }
        if (keySet.size === 0) {
            throw new Error("Row objects for step() cannot be empty");
        }
        const cols = {};
        for (const field of schema.fields) {
            if (!keySet.has(field.name))
                continue;
            const colArr = new Array(data.length);
            for (let i = 0; i < data.length; i++) {
                colArr[i] = data[i][field.name];
            }
            cols[field.name] = valuesToVector(field.name, colArr, field.type);
        }
        return tableToIPC(new Table(cols), "stream");
    }
    if (data !== null &&
        typeof data === "object" &&
        !(data instanceof Date) &&
        !(data instanceof Map) &&
        !(data instanceof Set) &&
        !(data instanceof RegExp) &&
        !ArrayBuffer.isView(data) &&
        !(data instanceof ArrayBuffer)) {
        const obj = data;
        if (Object.keys(obj).length === 0) {
            throw new Error("Columnar object input for step() cannot be empty");
        }
        const schema = getInputSchema();
        const matched = [];
        for (const field of schema.fields) {
            if (!Object.prototype.hasOwnProperty.call(obj, field.name))
                continue;
            matched.push([
                field.name,
                normalizeColumnValues(field.name, obj[field.name]),
                field.type,
            ]);
        }
        if (matched.length > 0) {
            const expectedLen = matched[0][1].length;
            const firstName = matched[0][0];
            for (let i = 1; i < matched.length; i++) {
                const [colName, colVals] = matched[i];
                if (colVals.length !== expectedLen) {
                    throw new Error(`All columns in columnar object must have the same length: '${firstName}' has ${expectedLen}, '${colName}' has ${colVals.length}`);
                }
            }
        }
        const cols = {};
        for (const [colName, colVals, colType] of matched) {
            cols[colName] = valuesToVector(colName, colVals, colType);
        }
        return tableToIPC(new Table(cols), "stream");
    }
    throw new TypeError("Unsupported tabular input for step(): expected Arrow Table, RecordBatch, Arrow IPC Uint8Array, columnar object, or array of row objects");
}
function extractRowEntries(row) {
    if (row === null ||
        row === undefined ||
        typeof row !== "object" ||
        Array.isArray(row)) {
        throw new TypeError("Unsupported row input for LiveEngine.put: expected a 1-row Arrow Table/RecordBatch, plain object, Map, or Arrow StructRow");
    }
    if (row instanceof Map) {
        const entries = [];
        for (const [k, v] of row.entries()) {
            if (typeof k !== "string") {
                throw new TypeError(`LiveEngine.put Map keys must be strings, got ${typeof k}`);
            }
            entries.push([k, v]);
        }
        return entries;
    }
    if (row instanceof StructRow) {
        return Object.entries(row.toJSON());
    }
    const maybeJson = row;
    if (!(row instanceof Date) && typeof maybeJson.toJSON === "function") {
        const plain = maybeJson.toJSON();
        if (plain !== null && typeof plain === "object" && !Array.isArray(plain)) {
            return Object.entries(plain);
        }
    }
    return Object.entries(row);
}
function rowToTable(row, inputSchema) {
    if (row instanceof Table) {
        return row;
    }
    if (row instanceof RecordBatch) {
        return new Table(row);
    }
    if (row instanceof StructRow) {
        const rb = structRowToRecordBatch(row);
        if (rb !== null) {
            return new Table(rb);
        }
    }
    const entries = extractRowEntries(row);
    if (entries.length === 0) {
        throw new Error("Row object for LiveEngine.put cannot be empty");
    }
    const entryMap = new Map(entries);
    const cols = {};
    for (const field of inputSchema.fields) {
        if (!entryMap.has(field.name))
            continue;
        const val = entryMap.get(field.name);
        if (val === undefined) {
            throw new RingStateError(`missing required input column '${field.name}'`);
        }
        const normalized = validateJsScalarForArrow(field.name, val, field.type, RingStateError);
        cols[field.name] = valuesToVector(field.name, [normalized], field.type);
    }
    return new Table(cols);
}
class MetadataBase {
    /** @internal */
    _inner;
    _cachedInputSchema = null;
    constructor(inner) {
        this._inner = inner;
    }
    _getInputSchema() {
        if (this._cachedInputSchema === null) {
            this._cachedInputSchema = this.inputSchema;
        }
        return this._cachedInputSchema;
    }
    get inputSchema() {
        return ipcToSchema(wrapError(() => this._inner.inputSchemaIpc()));
    }
    get outputSchema() {
        return ipcToSchema(wrapError(() => this._inner.outputSchemaIpc()));
    }
    get entityCol() {
        return this._inner.entityCol();
    }
    get timeCol() {
        return this._inner.timeCol();
    }
    free() {
        this._inner.dispose();
    }
}
/** Compiled RingState execution plan backed by an immutable frozen DAG. */
export class Plan extends MetadataBase {
    /** @internal */
    constructor(inner) {
        super(inner);
    }
    get isStreaming() {
        return this._inner.isStreaming();
    }
    /** Formally verify this compiled plan using the embedded Lean 4 kernel. */
    verifyLean() {
        const raw = this._inner.verifyLean();
        return {
            passed: raw.passed,
            issues: [...raw.issues],
        };
    }
}
/** Compile a RingState script declaring schema { ... }, key entity, and key time. */
export function compile(script, options) {
    const inner = wrapError(() => ffiCompile(script, toFfiOptions(options)));
    return new Plan(inner);
}
/** Stateful incremental streaming engine supporting 1..K full cross-section ticks per step. */
export class StreamEngine extends MetadataBase {
    constructor(inner) {
        super(inner);
    }
    static build(plan) {
        const inner = wrapError(() => FfiStreamEngine.build(plan._inner));
        if (!inner) {
            throw new RingStateError("Failed to build StreamEngine: plan is not streaming-admissible");
        }
        return new StreamEngine(inner);
    }
    static compile(script, options) {
        const plan = compile(script, options);
        try {
            return StreamEngine.build(plan);
        }
        finally {
            plan.free();
        }
    }
    step(ticks) {
        const ipc = tableInputToIpc(ticks, () => this._getInputSchema());
        return ipcToTable(wrapError(() => this._inner.step(ipc)));
    }
    /** Return a reusable Plan handle sharing this engine's compiled execution graph. */
    plan() {
        return new Plan(this._inner.plan());
    }
    /** Serialize all committed streaming state to a byte-deterministic binary snapshot. */
    dumps() {
        return wrapError(() => this._inner.dumps());
    }
    /** Atomically validate and restore streaming state from a binary snapshot. */
    loads(data) {
        wrapError(() => this._inner.loads(data));
    }
}
/** Stateful live engine with single-entity put previews, cross-section commit, and full-tick step. */
export class LiveEngine extends MetadataBase {
    _rowCodec = undefined;
    constructor(inner) {
        super(inner);
    }
    _getRowCodec() {
        if (this._rowCodec === undefined) {
            const layout = this._inner.rowLayout();
            this._rowCodec =
                layout !== null ? new TsRowCodec(layout, RingStateError) : null;
        }
        return this._rowCodec;
    }
    static build(plan) {
        const inner = wrapError(() => FfiLiveEngine.build(plan._inner));
        if (!inner) {
            throw new RingStateError("Failed to build LiveEngine: plan is not streaming-admissible");
        }
        return new LiveEngine(inner);
    }
    static compile(script, options) {
        const plan = compile(script, options);
        try {
            return LiveEngine.build(plan);
        }
        finally {
            plan.free();
        }
    }
    /**
     * Advance by 1..K full cross-section ticks (identical to StreamEngine.step).
     *
     * Throws RingStateError without mutating state if there is uncommitted put() data.
     */
    step(ticks) {
        const ipc = tableInputToIpc(ticks, () => this._getInputSchema());
        return ipcToTable(wrapError(() => this._inner.step(ipc)));
    }
    /**
     * Insert or revise a single entity row and return the preview row as a plain JS object.
     *
     * Accepts a 1-row Arrow Table/RecordBatch, a plain JS object or class instance,
     * a Map<string, unknown>, or an Arrow StructRow (e.g. table.get(i)).
     */
    put(row) {
        const codec = this._getRowCodec();
        if (codec !== null) {
            const wire = codec.tryEncodeRow(row);
            if (wire !== null) {
                const outWire = wrapError(() => this._inner.putRowWire(wire, false));
                return codec.decodeOutputRow(outWire);
            }
        }
        const table = row instanceof Table ? row : rowToTable(row, this._getInputSchema());
        return tableRow0ToObject(ipcToTable(wrapError(() => this._inner.put(tableToIPC(table, "stream")))));
    }
    commit() {
        return ipcToTable(wrapError(() => this._inner.commit()));
    }
    commitAt(ts) {
        return ipcToTable(wrapError(() => this._inner.commitAt(ts)));
    }
    /** Return a reusable Plan handle sharing this engine's compiled execution graph. */
    plan() {
        return new Plan(this._inner.plan());
    }
    get numEntities() {
        return wrapError(() => this._inner.numEntities());
    }
    /** Serialize all committed live-engine state to a byte-deterministic binary snapshot. */
    dumps() {
        return wrapError(() => this._inner.dumps());
    }
    /** Atomically validate and restore live-engine state from a committed binary snapshot. */
    loads(data) {
        wrapError(() => this._inner.loads(data));
    }
}
/** Compile a RingState script directly into a StreamEngine. */
export function stream(script, options) {
    return StreamEngine.compile(script, options);
}
/** Compile a RingState script directly into a LiveEngine. */
export function live(script, options) {
    return LiveEngine.compile(script, options);
}
/** Analyze a RingState DSL script (with in-script schema and keys) and return all diagnostics. */
export function analyzeScript(script) {
    return wrapError(() => ffiLspAnalyze(script));
}
/** Compute context-aware autocomplete suggestions at a UTF-8 byte offset. */
export function complete(script, byteOffset) {
    return wrapError(() => ffiLspComplete(script, byteOffset));
}
/** Compute Markdown hover documentation at a UTF-8 byte offset. */
export function hover(script, byteOffset) {
    return wrapError(() => ffiLspHover(script, byteOffset));
}
/** Compute active call signature help at a UTF-8 byte offset. */
export function signatureHelp(script, byteOffset) {
    return wrapError(() => ffiLspSignatureHelp(script, byteOffset));
}
/** Export the complete declarative catalog of RingState DSL operators and parameter specs. */
export function listOperators() {
    return wrapError(() => ffiLspListOperators());
}
