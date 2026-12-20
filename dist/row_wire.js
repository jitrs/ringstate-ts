import { DataType, RecordBatch, Schema, StructRow, Table, TimeUnit, } from "apache-arrow";
import { RowFieldKind, } from "../pkg/ringstate_ffi.js";
const TEXT_ENCODER = new TextEncoder();
const TEXT_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
function setOwnProp(obj, name, val) {
    if (name !== "__proto__") {
        obj[name] = val;
    }
    else {
        Object.defineProperty(obj, name, {
            value: val,
            enumerable: true,
            writable: true,
            configurable: true,
        });
    }
}
const STRING_IS_WELL_FORMED = String.prototype.isWellFormed;
function isWellFormedUtf16(s) {
    if (STRING_IS_WELL_FORMED) {
        return STRING_IS_WELL_FORMED.call(s);
    }
    for (let i = 0; i < s.length; i++) {
        const c = s.charCodeAt(i);
        if (c >= 0xd800 && c <= 0xdbff) {
            if (i + 1 >= s.length)
                return false;
            const next = s.charCodeAt(i + 1);
            if (next < 0xdc00 || next > 0xdfff)
                return false;
            i++;
        }
        else if (c >= 0xdc00 && c <= 0xdfff) {
            return false;
        }
    }
    return true;
}
const STRUCT_ROW_SYMS = Object.getOwnPropertySymbols(StructRow.prototype);
const K_STRUCT_PARENT = STRUCT_ROW_SYMS.find((s) => s.description === "parent");
const K_STRUCT_ROW_INDEX = STRUCT_ROW_SYMS.find((s) => s.description === "rowIndex");
/** Zero-copy convert an Apache Arrow StructRow (e.g. `table.get(i)`) into a 1-row RecordBatch. */
export function structRowToRecordBatch(row) {
    if (!K_STRUCT_PARENT || !K_STRUCT_ROW_INDEX)
        return null;
    const r = row;
    const parent = r[K_STRUCT_PARENT];
    const rowIndex = r[K_STRUCT_ROW_INDEX];
    if (!parent ||
        typeof rowIndex !== "number" ||
        !parent.type ||
        !Array.isArray(parent.type.children)) {
        return null;
    }
    return new RecordBatch(new Schema(parent.type.children), parent.slice(rowIndex, 1));
}
const I8_MIN = -128;
const I8_MAX = 127;
const I16_MIN = -32768;
const I16_MAX = 32767;
const I32_MIN = -2147483648;
const I32_MAX = 2147483647;
const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const U8_MAX = 255;
const U16_MAX = 65535;
const U32_MAX = 4294967295;
const U64_MAX = (1n << 64n) - 1n;
function fixedWidth(kind) {
    switch (kind) {
        case RowFieldKind.Bool:
        case RowFieldKind.Int8:
        case RowFieldKind.UInt8:
            return 1;
        case RowFieldKind.Int16:
        case RowFieldKind.UInt16:
            return 2;
        case RowFieldKind.Int32:
        case RowFieldKind.UInt32:
        case RowFieldKind.Float32:
        case RowFieldKind.Date:
        case RowFieldKind.String:
        case RowFieldKind.Categorical:
            return 4;
        case RowFieldKind.Int64:
        case RowFieldKind.UInt64:
        case RowFieldKind.Float64:
        case RowFieldKind.Time:
        case RowFieldKind.DatetimeMs:
        case RowFieldKind.DatetimeUs:
        case RowFieldKind.DatetimeNs:
        case RowFieldKind.DurationMs:
        case RowFieldKind.DurationUs:
        case RowFieldKind.DurationNs:
            return 8;
        default:
            throw new Error(`Unsupported RowFieldKind: ${String(kind)}`);
    }
}
function isUtcOrNaiveTz(tz) {
    return tz === null || tz === undefined || tz === "UTC";
}
function arrowTypeMatchesKind(dtype, kind) {
    switch (kind) {
        case RowFieldKind.Bool:
            return DataType.isBool(dtype);
        case RowFieldKind.Int8:
            return DataType.isInt(dtype) && dtype.isSigned && dtype.bitWidth === 8;
        case RowFieldKind.Int16:
            return DataType.isInt(dtype) && dtype.isSigned && dtype.bitWidth === 16;
        case RowFieldKind.Int32:
            return DataType.isInt(dtype) && dtype.isSigned && dtype.bitWidth === 32;
        case RowFieldKind.Int64:
            return DataType.isInt(dtype) && dtype.isSigned && dtype.bitWidth === 64;
        case RowFieldKind.UInt8:
            return DataType.isInt(dtype) && !dtype.isSigned && dtype.bitWidth === 8;
        case RowFieldKind.UInt16:
            return DataType.isInt(dtype) && !dtype.isSigned && dtype.bitWidth === 16;
        case RowFieldKind.UInt32:
            return DataType.isInt(dtype) && !dtype.isSigned && dtype.bitWidth === 32;
        case RowFieldKind.UInt64:
            return DataType.isInt(dtype) && !dtype.isSigned && dtype.bitWidth === 64;
        case RowFieldKind.Float32:
            return DataType.isFloat(dtype) && dtype.precision === 1;
        case RowFieldKind.Float64:
            return DataType.isFloat(dtype) && dtype.precision === 2;
        case RowFieldKind.Date:
            return DataType.isDate(dtype) && dtype.unit === 0;
        case RowFieldKind.Time:
            return DataType.isTime(dtype) && dtype.unit === TimeUnit.NANOSECOND;
        case RowFieldKind.DatetimeMs:
            return (DataType.isTimestamp(dtype) &&
                dtype.unit === TimeUnit.MILLISECOND &&
                isUtcOrNaiveTz(dtype.timezone));
        case RowFieldKind.DatetimeUs:
            return (DataType.isTimestamp(dtype) &&
                dtype.unit === TimeUnit.MICROSECOND &&
                isUtcOrNaiveTz(dtype.timezone));
        case RowFieldKind.DatetimeNs:
            return (DataType.isTimestamp(dtype) &&
                dtype.unit === TimeUnit.NANOSECOND &&
                isUtcOrNaiveTz(dtype.timezone));
        case RowFieldKind.DurationMs:
            return DataType.isDuration(dtype) && dtype.unit === TimeUnit.MILLISECOND;
        case RowFieldKind.DurationUs:
            return DataType.isDuration(dtype) && dtype.unit === TimeUnit.MICROSECOND;
        case RowFieldKind.DurationNs:
            return DataType.isDuration(dtype) && dtype.unit === TimeUnit.NANOSECOND;
        case RowFieldKind.String:
            return DataType.isUtf8(dtype) || DataType.isLargeUtf8(dtype);
        case RowFieldKind.Categorical:
            return (DataType.isDictionary(dtype) &&
                (DataType.isUtf8(dtype.dictionary) ||
                    DataType.isLargeUtf8(dtype.dictionary)));
        default:
            return false;
    }
}
function scaleEpochMs(ms, unit) {
    switch (unit) {
        case TimeUnit.MILLISECOND:
            return ms;
        case TimeUnit.MICROSECOND:
            return ms * 1000n;
        case TimeUnit.NANOSECOND:
            return ms * 1000000n;
        default:
            throw new Error(`Unsupported Timestamp unit: ${String(unit)}`);
    }
}
export function validateJsScalarForArrow(name, val, dtype, ErrorCtor) {
    if (val === null)
        return null;
    if (DataType.isBool(dtype)) {
        if (typeof val !== "boolean") {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected Bool, got ${typeof val}`);
        }
        return val;
    }
    if (DataType.isInt(dtype)) {
        if (dtype.bitWidth === 64) {
            return toBigIntRange(name, val, dtype.isSigned ? I64_MIN : 0n, dtype.isSigned ? I64_MAX : U64_MAX, dtype.toString(), ErrorCtor);
        }
        const lo = dtype.isSigned
            ? dtype.bitWidth === 8
                ? I8_MIN
                : dtype.bitWidth === 16
                    ? I16_MIN
                    : I32_MIN
            : 0;
        const hi = dtype.isSigned
            ? dtype.bitWidth === 8
                ? I8_MAX
                : dtype.bitWidth === 16
                    ? I16_MAX
                    : I32_MAX
            : dtype.bitWidth === 8
                ? U8_MAX
                : dtype.bitWidth === 16
                    ? U16_MAX
                    : U32_MAX;
        return toSafeInt(name, val, lo, hi, dtype.toString(), ErrorCtor);
    }
    if (DataType.isFloat(dtype)) {
        if (typeof val !== "number") {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected ${dtype.toString()}, got ${typeof val}`);
        }
        return val;
    }
    if (DataType.isDate(dtype) && dtype.unit === 0) {
        return dateToDays(name, val, ErrorCtor);
    }
    if (DataType.isTime(dtype)) {
        return toBigIntRange(name, val, I64_MIN, I64_MAX, "Time", ErrorCtor);
    }
    if (DataType.isTimestamp(dtype)) {
        toDatetimeTicks(name, val, dtype.unit, dtype.toString(), ErrorCtor);
        return val;
    }
    if (DataType.isDuration(dtype)) {
        return toBigIntRange(name, val, I64_MIN, I64_MAX, dtype.toString(), ErrorCtor);
    }
    if (DataType.isUtf8(dtype) ||
        DataType.isLargeUtf8(dtype) ||
        DataType.isDictionary(dtype)) {
        if (typeof val !== "string") {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected String/Categorical, got ${typeof val}`);
        }
        if (!isWellFormedUtf16(val)) {
            throw new ErrorCtor(`column '${name}': string contains lone UTF-16 surrogate`);
        }
        return val;
    }
    return val;
}
function toSafeInt(name, val, lo, hi, label, ErrorCtor) {
    let n;
    if (typeof val === "number") {
        if (!Number.isSafeInteger(val)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected integer for ${label}, got ${String(val)}`);
        }
        n = val;
    }
    else if (typeof val === "bigint") {
        if (val < BigInt(lo) || val > BigInt(hi)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: bigint ${val} out of range for ${label}`);
        }
        return Number(val);
    }
    else {
        throw new ErrorCtor(`column '${name}' dtype mismatch: expected ${label}, got ${typeof val}`);
    }
    if (n < lo || n > hi) {
        throw new ErrorCtor(`column '${name}' dtype mismatch: integer ${n} out of range for ${label}`);
    }
    return n;
}
function toBigIntRange(name, val, lo, hi, label, ErrorCtor) {
    let bi;
    if (typeof val === "bigint") {
        bi = val;
    }
    else if (typeof val === "number") {
        if (!Number.isSafeInteger(val)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected safe integer or bigint for ${label}, got ${String(val)}`);
        }
        bi = BigInt(val);
    }
    else {
        throw new ErrorCtor(`column '${name}' dtype mismatch: expected ${label}, got ${typeof val}`);
    }
    if (bi < lo || bi > hi) {
        throw new ErrorCtor(`column '${name}' dtype mismatch: integer ${bi} out of range for ${label}`);
    }
    return bi;
}
export function dateToDays(name, val, ErrorCtor) {
    if (val instanceof Date) {
        const ms = val.getTime();
        if (!Number.isFinite(ms)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: invalid Date`);
        }
        return Math.floor(ms / 86_400_000);
    }
    return toSafeInt(name, val, I32_MIN, I32_MAX, "Date", ErrorCtor);
}
function toDatetimeTicks(name, val, unit, label, ErrorCtor) {
    let bi;
    if (val instanceof Date) {
        const ms = val.getTime();
        if (!Number.isFinite(ms)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: invalid Date for ${label}`);
        }
        bi = scaleEpochMs(BigInt(Math.trunc(ms)), unit);
    }
    else if (typeof val === "bigint") {
        bi = val;
    }
    else if (typeof val === "number") {
        if (!Number.isSafeInteger(val)) {
            throw new ErrorCtor(`column '${name}' dtype mismatch: expected safe-integer epoch-ms for ${label}, got ${String(val)}`);
        }
        bi = scaleEpochMs(BigInt(val), unit);
    }
    else {
        throw new ErrorCtor(`column '${name}' dtype mismatch: expected Date, bigint, or epoch-ms number for ${label}, got ${typeof val}`);
    }
    if (bi < I64_MIN || bi > I64_MAX) {
        throw new ErrorCtor(`column '${name}' dtype mismatch: ${label} ${bi} overflows Int64`);
    }
    return bi;
}
export class TsRowCodec {
    layoutId;
    entityIdx;
    inputFields;
    outputFields;
    inValBytes;
    inFixedOffsets;
    inHeaderLen;
    outValBytes;
    outFixedOffsets;
    outHeaderLen;
    ErrorCtor;
    scratchBuf;
    scratchU8;
    scratchView;
    constructor(layout, ErrorCtor) {
        this.layoutId = layout.layoutId >>> 0;
        this.entityIdx = layout.entityIdx;
        this.inputFields = layout.inputFields;
        this.outputFields = layout.outputFields;
        this.ErrorCtor = ErrorCtor;
        this.inValBytes = (this.inputFields.length + 7) >> 3;
        this.inFixedOffsets = new Array(this.inputFields.length);
        let inOff = 4 + this.inValBytes;
        for (let i = 0; i < this.inputFields.length; i++) {
            this.inFixedOffsets[i] = inOff;
            inOff += fixedWidth(this.inputFields[i].kind);
        }
        this.inHeaderLen = inOff;
        this.outValBytes = (this.outputFields.length + 7) >> 3;
        this.outFixedOffsets = new Array(this.outputFields.length);
        let outOff = 4 + this.outValBytes;
        for (let i = 0; i < this.outputFields.length; i++) {
            this.outFixedOffsets[i] = outOff;
            outOff += fixedWidth(this.outputFields[i].kind);
        }
        this.outHeaderLen = outOff;
        const initCap = Math.max(256, this.inHeaderLen + 128);
        this.scratchBuf = new ArrayBuffer(initCap);
        this.scratchU8 = new Uint8Array(this.scratchBuf);
        this.scratchView = new DataView(this.scratchBuf);
    }
    ensureScratch(needed) {
        if (needed <= this.scratchU8.length)
            return;
        let next = this.scratchU8.length * 2;
        while (next < needed)
            next *= 2;
        const nextBuf = new ArrayBuffer(next);
        const nextU8 = new Uint8Array(nextBuf);
        nextU8.set(this.scratchU8);
        this.scratchBuf = nextBuf;
        this.scratchU8 = nextU8;
        this.scratchView = new DataView(nextBuf);
    }
    appendUtf8(varPos, s) {
        const len = s.length;
        if (len <= 64) {
            this.ensureScratch(varPos + len);
            let isAscii = true;
            for (let j = 0; j < len; j++) {
                const c = s.charCodeAt(j);
                if (c > 0x7f) {
                    isAscii = false;
                    break;
                }
                this.scratchU8[varPos + j] = c;
            }
            if (isAscii) {
                return [len, varPos + len];
            }
        }
        const encoded = TEXT_ENCODER.encode(s);
        this.ensureScratch(varPos + encoded.length);
        this.scratchU8.set(encoded, varPos);
        return [encoded.length, varPos + encoded.length];
    }
    writeValue(i, name, kind, val, varPos) {
        const off = this.inFixedOffsets[i];
        const view = this.scratchView;
        const E = this.ErrorCtor;
        switch (kind) {
            case RowFieldKind.Float64:
                if (typeof val !== "number") {
                    throw new E(`column '${name}' dtype mismatch: expected Float64, got ${typeof val}`);
                }
                view.setFloat64(off, val, true);
                return varPos;
            case RowFieldKind.Float32:
                if (typeof val !== "number") {
                    throw new E(`column '${name}' dtype mismatch: expected Float32, got ${typeof val}`);
                }
                view.setFloat32(off, val, true);
                return varPos;
            case RowFieldKind.Int64:
                view.setBigInt64(off, toBigIntRange(name, val, I64_MIN, I64_MAX, "Int64", E), true);
                return varPos;
            case RowFieldKind.UInt64:
                view.setBigUint64(off, toBigIntRange(name, val, 0n, U64_MAX, "UInt64", E), true);
                return varPos;
            case RowFieldKind.Int32:
                view.setInt32(off, toSafeInt(name, val, I32_MIN, I32_MAX, "Int32", E), true);
                return varPos;
            case RowFieldKind.UInt32:
                view.setUint32(off, toSafeInt(name, val, 0, U32_MAX, "UInt32", E), true);
                return varPos;
            case RowFieldKind.Int16:
                view.setInt16(off, toSafeInt(name, val, I16_MIN, I16_MAX, "Int16", E), true);
                return varPos;
            case RowFieldKind.UInt16:
                view.setUint16(off, toSafeInt(name, val, 0, U16_MAX, "UInt16", E), true);
                return varPos;
            case RowFieldKind.Int8:
                view.setInt8(off, toSafeInt(name, val, I8_MIN, I8_MAX, "Int8", E));
                return varPos;
            case RowFieldKind.UInt8:
                view.setUint8(off, toSafeInt(name, val, 0, U8_MAX, "UInt8", E));
                return varPos;
            case RowFieldKind.Bool:
                if (typeof val !== "boolean") {
                    throw new E(`column '${name}' dtype mismatch: expected Bool, got ${typeof val}`);
                }
                this.scratchU8[off] = val ? 1 : 0;
                return varPos;
            case RowFieldKind.Date:
                view.setInt32(off, dateToDays(name, val, E), true);
                return varPos;
            case RowFieldKind.Time:
                view.setBigInt64(off, toBigIntRange(name, val, I64_MIN, I64_MAX, "Time", E), true);
                return varPos;
            case RowFieldKind.DatetimeMs:
                view.setBigInt64(off, toDatetimeTicks(name, val, TimeUnit.MILLISECOND, "Datetime(ms)", E), true);
                return varPos;
            case RowFieldKind.DatetimeUs:
                view.setBigInt64(off, toDatetimeTicks(name, val, TimeUnit.MICROSECOND, "Datetime(us)", E), true);
                return varPos;
            case RowFieldKind.DatetimeNs:
                view.setBigInt64(off, toDatetimeTicks(name, val, TimeUnit.NANOSECOND, "Datetime(ns)", E), true);
                return varPos;
            case RowFieldKind.DurationMs:
                view.setBigInt64(off, toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(ms)", E), true);
                return varPos;
            case RowFieldKind.DurationUs:
                view.setBigInt64(off, toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(us)", E), true);
                return varPos;
            case RowFieldKind.DurationNs:
                view.setBigInt64(off, toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(ns)", E), true);
                return varPos;
            case RowFieldKind.String:
            case RowFieldKind.Categorical: {
                if (typeof val !== "string") {
                    throw new E(`column '${name}' dtype mismatch: expected String/Categorical, got ${typeof val}`);
                }
                if (!isWellFormedUtf16(val)) {
                    throw new E(`column '${name}': string contains lone UTF-16 surrogate`);
                }
                const [byteLen, nextPos] = this.appendUtf8(varPos, val);
                this.scratchView.setUint32(off, byteLen, true);
                return nextPos;
            }
            default:
                throw new E(`Unsupported RowFieldKind: ${String(kind)}`);
        }
    }
    tryEncodeArrowBatch(batch) {
        if (batch.numRows !== 1)
            return null;
        const fields = batch.schema.fields;
        const nameToIdx = new Map();
        for (let i = 0; i < fields.length; i++) {
            const n = fields[i].name;
            if (nameToIdx.has(n))
                return null; // duplicate column name -> IPC fallback
            nameToIdx.set(n, i);
        }
        const colIndices = new Array(this.inputFields.length);
        for (let i = 0; i < this.inputFields.length; i++) {
            const f = this.inputFields[i];
            const ci = nameToIdx.get(f.name);
            if (ci === undefined)
                return null;
            const dt = fields[ci].type;
            if (!arrowTypeMatchesKind(dt, f.kind)) {
                if (i === this.entityIdx &&
                    (arrowTypeMatchesKind(dt, RowFieldKind.String) ||
                        arrowTypeMatchesKind(dt, RowFieldKind.Categorical))) {
                    // entity_col accepts String or Categorical
                }
                else {
                    return null;
                }
            }
            colIndices[i] = ci;
        }
        this.scratchU8.fill(0, 0, this.inHeaderLen);
        this.scratchView.setUint32(0, this.layoutId, true);
        let varPos = this.inHeaderLen;
        for (let i = 0; i < this.inputFields.length; i++) {
            const f = this.inputFields[i];
            const vec = batch.getChildAt(colIndices[i]);
            if (!vec)
                return null;
            const d = vec.data[0];
            if (!d || d.nullCount !== 0)
                continue;
            this.scratchU8[4 + (i >> 3)] |= 1 << (i & 7);
            const off = this.inFixedOffsets[i];
            const view = this.scratchView;
            switch (f.kind) {
                case RowFieldKind.Float64:
                    view.setFloat64(off, d.values[0], true);
                    break;
                case RowFieldKind.Float32:
                    view.setFloat32(off, d.values[0], true);
                    break;
                case RowFieldKind.Int64:
                case RowFieldKind.Time:
                case RowFieldKind.DatetimeMs:
                case RowFieldKind.DatetimeUs:
                case RowFieldKind.DatetimeNs:
                case RowFieldKind.DurationMs:
                case RowFieldKind.DurationUs:
                case RowFieldKind.DurationNs:
                    view.setBigInt64(off, d.values[0], true);
                    break;
                case RowFieldKind.UInt64:
                    view.setBigUint64(off, d.values[0], true);
                    break;
                case RowFieldKind.Int32:
                case RowFieldKind.Date:
                    view.setInt32(off, d.values[0], true);
                    break;
                case RowFieldKind.UInt32:
                    view.setUint32(off, d.values[0], true);
                    break;
                case RowFieldKind.Int16:
                    view.setInt16(off, d.values[0], true);
                    break;
                case RowFieldKind.UInt16:
                    view.setUint16(off, d.values[0], true);
                    break;
                case RowFieldKind.Int8:
                    view.setInt8(off, d.values[0]);
                    break;
                case RowFieldKind.UInt8:
                    view.setUint8(off, d.values[0]);
                    break;
                case RowFieldKind.Bool: {
                    const b = vec.get(0);
                    this.scratchU8[off] = b ? 1 : 0;
                    break;
                }
                case RowFieldKind.String:
                case RowFieldKind.Categorical: {
                    if (f.kind === RowFieldKind.Categorical) {
                        const key = d.values[0];
                        const dictLen = d.dictionary?.length ?? 0;
                        if (key < 0 || key >= dictLen)
                            return null;
                    }
                    const s = vec.get(0);
                    if (typeof s !== "string" || !isWellFormedUtf16(s))
                        return null;
                    const [byteLen, nextPos] = this.appendUtf8(varPos, s);
                    this.scratchView.setUint32(off, byteLen, true);
                    varPos = nextPos;
                    break;
                }
            }
        }
        return this.scratchU8.subarray(0, varPos);
    }
    tryEncodeRow(row) {
        if (row instanceof Table) {
            if (row.numRows !== 1 || row.batches.length !== 1)
                return null;
            return this.tryEncodeArrowBatch(row.batches[0]);
        }
        if (row instanceof RecordBatch) {
            return this.tryEncodeArrowBatch(row);
        }
        if (row instanceof StructRow) {
            const rb = structRowToRecordBatch(row);
            if (rb !== null) {
                return this.tryEncodeArrowBatch(rb);
            }
        }
        if (row === null ||
            row === undefined ||
            typeof row !== "object" ||
            Array.isArray(row)) {
            throw new TypeError("Unsupported row input for LiveEngine.put: expected a 1-row Arrow Table/RecordBatch, plain object, Map, or Arrow StructRow");
        }
        let isMap = false;
        let mapRow = null;
        let objRow = null;
        if (row instanceof Map) {
            if (row.size === 0) {
                throw new Error("Row object for LiveEngine.put cannot be empty");
            }
            for (const k of row.keys()) {
                if (typeof k !== "string") {
                    throw new TypeError(`LiveEngine.put Map keys must be strings, got ${typeof k}`);
                }
            }
            isMap = true;
            mapRow = row;
        }
        else if (row instanceof StructRow) {
            objRow = row.toJSON();
            if (Object.keys(objRow).length === 0) {
                throw new Error("Row object for LiveEngine.put cannot be empty");
            }
        }
        else {
            const maybeJson = row;
            if (!(row instanceof Date) && typeof maybeJson.toJSON === "function") {
                const plain = maybeJson.toJSON();
                if (plain !== null &&
                    typeof plain === "object" &&
                    !Array.isArray(plain)) {
                    objRow = plain;
                }
                else {
                    objRow = row;
                }
            }
            else {
                objRow = row;
            }
            if (Object.keys(objRow).length === 0) {
                throw new Error("Row object for LiveEngine.put cannot be empty");
            }
        }
        this.scratchU8.fill(0, 0, this.inHeaderLen);
        this.scratchView.setUint32(0, this.layoutId, true);
        let varPos = this.inHeaderLen;
        for (let i = 0; i < this.inputFields.length; i++) {
            const f = this.inputFields[i];
            let val;
            if (isMap) {
                val = mapRow?.get(f.name);
            }
            else if (objRow !== null &&
                Object.prototype.hasOwnProperty.call(objRow, f.name)) {
                val = objRow[f.name];
            }
            else {
                val = undefined;
            }
            if (val === undefined) {
                throw new this.ErrorCtor(`missing required input column '${f.name}'`);
            }
            if (val === null)
                continue;
            this.scratchU8[4 + (i >> 3)] |= 1 << (i & 7);
            varPos = this.writeValue(i, f.name, f.kind, val, varPos);
        }
        return this.scratchU8.subarray(0, varPos);
    }
    decodeOutputRow(bytes) {
        if (bytes.length < this.outHeaderLen) {
            throw new this.ErrorCtor(`truncated row wire output: got ${bytes.length} bytes, expected >= ${this.outHeaderLen}`);
        }
        const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        const id = view.getUint32(0, true);
        if (id !== this.layoutId) {
            throw new this.ErrorCtor(`row wire output layoutId mismatch: got ${id}, expected ${this.layoutId}`);
        }
        const n = this.outputFields.length;
        const out = {};
        let varPos = this.outHeaderLen;
        for (let i = 0; i < n; i++) {
            const f = this.outputFields[i];
            if ((bytes[4 + (i >> 3)] & (1 << (i & 7))) === 0) {
                setOwnProp(out, f.name, null);
                continue;
            }
            const off = this.outFixedOffsets[i];
            switch (f.kind) {
                case RowFieldKind.Float64:
                    setOwnProp(out, f.name, view.getFloat64(off, true));
                    break;
                case RowFieldKind.Float32:
                    setOwnProp(out, f.name, view.getFloat32(off, true));
                    break;
                case RowFieldKind.Int64:
                case RowFieldKind.Time:
                case RowFieldKind.DatetimeMs:
                case RowFieldKind.DatetimeUs:
                case RowFieldKind.DatetimeNs:
                case RowFieldKind.DurationMs:
                case RowFieldKind.DurationUs:
                case RowFieldKind.DurationNs:
                    setOwnProp(out, f.name, view.getBigInt64(off, true));
                    break;
                case RowFieldKind.UInt64:
                    setOwnProp(out, f.name, view.getBigUint64(off, true));
                    break;
                case RowFieldKind.Int32:
                case RowFieldKind.Date:
                    setOwnProp(out, f.name, view.getInt32(off, true));
                    break;
                case RowFieldKind.UInt32:
                    setOwnProp(out, f.name, view.getUint32(off, true));
                    break;
                case RowFieldKind.Int16:
                    setOwnProp(out, f.name, view.getInt16(off, true));
                    break;
                case RowFieldKind.UInt16:
                    setOwnProp(out, f.name, view.getUint16(off, true));
                    break;
                case RowFieldKind.Int8:
                    setOwnProp(out, f.name, view.getInt8(off));
                    break;
                case RowFieldKind.UInt8:
                    setOwnProp(out, f.name, bytes[off]);
                    break;
                case RowFieldKind.Bool: {
                    const b = bytes[off];
                    if (b > 1) {
                        throw new this.ErrorCtor(`invalid Bool byte ${b} in row wire output '${f.name}'`);
                    }
                    setOwnProp(out, f.name, b !== 0);
                    break;
                }
                case RowFieldKind.String:
                case RowFieldKind.Categorical: {
                    const byteLen = view.getUint32(off, true);
                    const end = varPos + byteLen;
                    if (end > bytes.length) {
                        throw new this.ErrorCtor(`truncated row wire UTF-8 payload for '${f.name}'`);
                    }
                    let decoded;
                    if (byteLen === 0) {
                        decoded = "";
                    }
                    else {
                        let s = "";
                        let isAscii = byteLen <= 64;
                        if (isAscii) {
                            for (let j = varPos; j < end; j++) {
                                const c = bytes[j];
                                if (c > 0x7f) {
                                    isAscii = false;
                                    break;
                                }
                                s += String.fromCharCode(c);
                            }
                        }
                        if (isAscii) {
                            decoded = s;
                        }
                        else {
                            try {
                                decoded = TEXT_DECODER.decode(bytes.subarray(varPos, end));
                            }
                            catch (err) {
                                throw new this.ErrorCtor(`invalid UTF-8 in row wire output '${f.name}': ${String(err)}`);
                            }
                        }
                    }
                    setOwnProp(out, f.name, decoded);
                    varPos = end;
                    break;
                }
            }
        }
        if (varPos !== bytes.length) {
            throw new this.ErrorCtor(`row wire output has ${bytes.length - varPos} trailing bytes`);
        }
        return out;
    }
}
/** Extract row 0 of a 1-row Arrow Table into a plain JS object matching decodeOutputRow types. */
export function tableRow0ToObject(tbl) {
    const out = {};
    for (const field of tbl.schema.fields) {
        const vec = tbl.getChild(field.name);
        if (!vec || vec.length === 0 || !vec.isValid(0)) {
            setOwnProp(out, field.name, null);
            continue;
        }
        const dtype = field.type;
        if (DataType.isDate(dtype) && dtype.unit === 0) {
            setOwnProp(out, field.name, vec.data[0].values[0]);
        }
        else if (DataType.isTimestamp(dtype) ||
            DataType.isDuration(dtype) ||
            DataType.isTime(dtype)) {
            setOwnProp(out, field.name, vec.data[0].values[0]);
        }
        else {
            setOwnProp(out, field.name, vec.get(0));
        }
    }
    return out;
}
