import {
  type Data,
  DataType,
  type Dictionary,
  type Duration,
  RecordBatch,
  Schema,
  Struct,
  StructRow,
  Table,
  TimeUnit,
  type Timestamp,
  makeData,
  makeVector,
} from "apache-arrow";
import {
  RowFieldKind,
  type RowFieldSpec,
  type RowLayout,
} from "../pkg/ringstate_ffi.js";

const TEXT_ENCODER = new TextEncoder();
const NULL_BITMAP = new Uint8Array([0]);

const STRING_IS_WELL_FORMED = (
  String.prototype as unknown as { isWellFormed?: () => boolean }
).isWellFormed;

function isWellFormedUtf16(s: string): boolean {
  if (STRING_IS_WELL_FORMED) {
    return STRING_IS_WELL_FORMED.call(s);
  }
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 0xd800 && c <= 0xdbff) {
      if (i + 1 >= s.length) return false;
      const next = s.charCodeAt(i + 1);
      if (next < 0xdc00 || next > 0xdfff) return false;
      i++;
    } else if (c >= 0xdc00 && c <= 0xdfff) {
      return false;
    }
  }
  return true;
}

const STRUCT_ROW_SYMS = Object.getOwnPropertySymbols(StructRow.prototype);
const K_STRUCT_PARENT = STRUCT_ROW_SYMS.find((s) => s.description === "parent");
const K_STRUCT_ROW_INDEX = STRUCT_ROW_SYMS.find(
  (s) => s.description === "rowIndex",
);

/** Zero-copy convert an Apache Arrow StructRow (e.g. `table.get(i)`) into a 1-row RecordBatch. */
export function structRowToRecordBatch(row: StructRow): RecordBatch | null {
  if (!K_STRUCT_PARENT || !K_STRUCT_ROW_INDEX) return null;
  const r = row as unknown as Record<symbol, unknown>;
  const parent = r[K_STRUCT_PARENT] as Data<Struct> | undefined;
  const rowIndex = r[K_STRUCT_ROW_INDEX];
  if (
    !parent ||
    typeof rowIndex !== "number" ||
    !parent.type ||
    !Array.isArray(parent.type.children)
  ) {
    return null;
  }
  return new RecordBatch(
    new Schema(parent.type.children),
    parent.slice(rowIndex, 1),
  );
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

function fixedWidth(kind: RowFieldKind): number {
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

function isUtcOrNaiveTz(tz: string | null | undefined): boolean {
  return tz === null || tz === undefined || tz === "UTC";
}

function arrowTypeMatchesKind(dtype: DataType, kind: RowFieldKind): boolean {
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
      return (
        DataType.isTimestamp(dtype) &&
        dtype.unit === TimeUnit.MILLISECOND &&
        isUtcOrNaiveTz(dtype.timezone)
      );
    case RowFieldKind.DatetimeUs:
      return (
        DataType.isTimestamp(dtype) &&
        dtype.unit === TimeUnit.MICROSECOND &&
        isUtcOrNaiveTz(dtype.timezone)
      );
    case RowFieldKind.DatetimeNs:
      return (
        DataType.isTimestamp(dtype) &&
        dtype.unit === TimeUnit.NANOSECOND &&
        isUtcOrNaiveTz(dtype.timezone)
      );
    case RowFieldKind.DurationMs:
      return DataType.isDuration(dtype) && dtype.unit === TimeUnit.MILLISECOND;
    case RowFieldKind.DurationUs:
      return DataType.isDuration(dtype) && dtype.unit === TimeUnit.MICROSECOND;
    case RowFieldKind.DurationNs:
      return DataType.isDuration(dtype) && dtype.unit === TimeUnit.NANOSECOND;
    case RowFieldKind.String:
      return DataType.isUtf8(dtype) || DataType.isLargeUtf8(dtype);
    case RowFieldKind.Categorical:
      return (
        DataType.isDictionary(dtype) &&
        (DataType.isUtf8(dtype.dictionary) ||
          DataType.isLargeUtf8(dtype.dictionary))
      );
    default:
      return false;
  }
}

function scaleEpochMs(ms: bigint, unit: TimeUnit): bigint {
  switch (unit) {
    case TimeUnit.MILLISECOND:
      return ms;
    case TimeUnit.MICROSECOND:
      return ms * 1000n;
    case TimeUnit.NANOSECOND:
      return ms * 1_000_000n;
    default:
      throw new Error(`Unsupported Timestamp unit: ${String(unit)}`);
  }
}

export type RingStateErrorCtor = new (message: string) => Error;

export function validateJsScalarForArrow(
  name: string,
  val: unknown,
  dtype: DataType,
  ErrorCtor: RingStateErrorCtor,
): unknown {
  if (val === null) return null;
  if (DataType.isBool(dtype)) {
    if (typeof val !== "boolean") {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected Bool, got ${typeof val}`,
      );
    }
    return val;
  }
  if (DataType.isInt(dtype)) {
    if (dtype.bitWidth === 64) {
      return toBigIntRange(
        name,
        val,
        dtype.isSigned ? I64_MIN : 0n,
        dtype.isSigned ? I64_MAX : U64_MAX,
        dtype.toString(),
        ErrorCtor,
      );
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
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected ${dtype.toString()}, got ${typeof val}`,
      );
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
    return toBigIntRange(
      name,
      val,
      I64_MIN,
      I64_MAX,
      dtype.toString(),
      ErrorCtor,
    );
  }
  if (
    DataType.isUtf8(dtype) ||
    DataType.isLargeUtf8(dtype) ||
    DataType.isDictionary(dtype)
  ) {
    if (typeof val !== "string") {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected String/Categorical, got ${typeof val}`,
      );
    }
    if (!isWellFormedUtf16(val)) {
      throw new ErrorCtor(
        `column '${name}': string contains lone UTF-16 surrogate`,
      );
    }
    return val;
  }
  return val;
}

function toSafeInt(
  name: string,
  val: unknown,
  lo: number,
  hi: number,
  label: string,
  ErrorCtor: RingStateErrorCtor,
): number {
  let n: number;
  if (typeof val === "number") {
    if (!Number.isSafeInteger(val)) {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected integer for ${label}, got ${String(val)}`,
      );
    }
    n = val;
  } else if (typeof val === "bigint") {
    if (val < BigInt(lo) || val > BigInt(hi)) {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: bigint ${val} out of range for ${label}`,
      );
    }
    return Number(val);
  } else {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: expected ${label}, got ${typeof val}`,
    );
  }
  if (n < lo || n > hi) {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: integer ${n} out of range for ${label}`,
    );
  }
  return n;
}

function toBigIntRange(
  name: string,
  val: unknown,
  lo: bigint,
  hi: bigint,
  label: string,
  ErrorCtor: RingStateErrorCtor,
): bigint {
  let bi: bigint;
  if (typeof val === "bigint") {
    bi = val;
  } else if (typeof val === "number") {
    if (!Number.isSafeInteger(val)) {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected safe integer or bigint for ${label}, got ${String(val)}`,
      );
    }
    bi = BigInt(val);
  } else {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: expected ${label}, got ${typeof val}`,
    );
  }
  if (bi < lo || bi > hi) {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: integer ${bi} out of range for ${label}`,
    );
  }
  return bi;
}

export function dateToDays(
  name: string,
  val: unknown,
  ErrorCtor: RingStateErrorCtor,
): number {
  if (val instanceof Date) {
    const ms = val.getTime();
    if (!Number.isFinite(ms)) {
      throw new ErrorCtor(`column '${name}' dtype mismatch: invalid Date`);
    }
    return Math.floor(ms / 86_400_000);
  }
  return toSafeInt(name, val, I32_MIN, I32_MAX, "Date", ErrorCtor);
}

function toDatetimeTicks(
  name: string,
  val: unknown,
  unit: TimeUnit,
  label: string,
  ErrorCtor: RingStateErrorCtor,
): bigint {
  let bi: bigint;
  if (val instanceof Date) {
    const ms = val.getTime();
    if (!Number.isFinite(ms)) {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: invalid Date for ${label}`,
      );
    }
    bi = scaleEpochMs(BigInt(Math.trunc(ms)), unit);
  } else if (typeof val === "bigint") {
    bi = val;
  } else if (typeof val === "number") {
    if (!Number.isSafeInteger(val)) {
      throw new ErrorCtor(
        `column '${name}' dtype mismatch: expected safe-integer epoch-ms for ${label}, got ${String(val)}`,
      );
    }
    bi = scaleEpochMs(BigInt(val), unit);
  } else {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: expected Date, bigint, or epoch-ms number for ${label}, got ${typeof val}`,
    );
  }
  if (bi < I64_MIN || bi > I64_MAX) {
    throw new ErrorCtor(
      `column '${name}' dtype mismatch: ${label} ${bi} overflows Int64`,
    );
  }
  return bi;
}

export class TsRowCodec {
  private readonly layoutId: number;
  private readonly entityIdx: number;
  private readonly inputFields: readonly RowFieldSpec[];
  private readonly outputFields: readonly RowFieldSpec[];
  private readonly outputSchema: Schema;
  private readonly outStructType: Struct;
  private readonly inValBytes: number;
  private readonly inFixedOffsets: number[];
  private readonly inHeaderLen: number;
  private readonly outValBytes: number;
  private readonly outFixedOffsets: number[];
  private readonly outHeaderLen: number;
  private readonly ErrorCtor: RingStateErrorCtor;

  private scratchBuf: ArrayBuffer;
  private scratchU8: Uint8Array;
  private scratchView: DataView;

  constructor(
    layout: RowLayout,
    outputSchema: Schema,
    ErrorCtor: RingStateErrorCtor,
  ) {
    this.layoutId = layout.layoutId >>> 0;
    this.entityIdx = layout.entityIdx;
    this.inputFields = layout.inputFields;
    this.outputFields = layout.outputFields;
    const fieldByName = new Map(outputSchema.fields.map((f) => [f.name, f]));
    const orderedFields = layout.outputFields.map((f) => {
      const arrowField = fieldByName.get(f.name);
      if (!arrowField) {
        throw new ErrorCtor(`outputSchema missing field '${f.name}'`);
      }
      return arrowField;
    });
    this.outputSchema = new Schema(orderedFields);
    this.outStructType = new Struct(orderedFields);
    this.ErrorCtor = ErrorCtor;

    this.inValBytes = (this.inputFields.length + 7) >> 3;
    this.inFixedOffsets = new Array<number>(this.inputFields.length);
    let inOff = 4 + this.inValBytes;
    for (let i = 0; i < this.inputFields.length; i++) {
      this.inFixedOffsets[i] = inOff;
      inOff += fixedWidth(this.inputFields[i].kind);
    }
    this.inHeaderLen = inOff;

    this.outValBytes = (this.outputFields.length + 7) >> 3;
    this.outFixedOffsets = new Array<number>(this.outputFields.length);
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

  private ensureScratch(needed: number): void {
    if (needed <= this.scratchU8.length) return;
    let next = this.scratchU8.length * 2;
    while (next < needed) next *= 2;
    const nextBuf = new ArrayBuffer(next);
    const nextU8 = new Uint8Array(nextBuf);
    nextU8.set(this.scratchU8);
    this.scratchBuf = nextBuf;
    this.scratchU8 = nextU8;
    this.scratchView = new DataView(nextBuf);
  }

  private appendUtf8(varPos: number, s: string): [number, number] {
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

  private writeValue(
    i: number,
    name: string,
    kind: RowFieldKind,
    val: unknown,
    varPos: number,
  ): number {
    const off = this.inFixedOffsets[i];
    const view = this.scratchView;
    const E = this.ErrorCtor;

    switch (kind) {
      case RowFieldKind.Float64:
        if (typeof val !== "number") {
          throw new E(
            `column '${name}' dtype mismatch: expected Float64, got ${typeof val}`,
          );
        }
        view.setFloat64(off, val, true);
        return varPos;
      case RowFieldKind.Float32:
        if (typeof val !== "number") {
          throw new E(
            `column '${name}' dtype mismatch: expected Float32, got ${typeof val}`,
          );
        }
        view.setFloat32(off, val, true);
        return varPos;
      case RowFieldKind.Int64:
        view.setBigInt64(
          off,
          toBigIntRange(name, val, I64_MIN, I64_MAX, "Int64", E),
          true,
        );
        return varPos;
      case RowFieldKind.UInt64:
        view.setBigUint64(
          off,
          toBigIntRange(name, val, 0n, U64_MAX, "UInt64", E),
          true,
        );
        return varPos;
      case RowFieldKind.Int32:
        view.setInt32(
          off,
          toSafeInt(name, val, I32_MIN, I32_MAX, "Int32", E),
          true,
        );
        return varPos;
      case RowFieldKind.UInt32:
        view.setUint32(
          off,
          toSafeInt(name, val, 0, U32_MAX, "UInt32", E),
          true,
        );
        return varPos;
      case RowFieldKind.Int16:
        view.setInt16(
          off,
          toSafeInt(name, val, I16_MIN, I16_MAX, "Int16", E),
          true,
        );
        return varPos;
      case RowFieldKind.UInt16:
        view.setUint16(
          off,
          toSafeInt(name, val, 0, U16_MAX, "UInt16", E),
          true,
        );
        return varPos;
      case RowFieldKind.Int8:
        view.setInt8(off, toSafeInt(name, val, I8_MIN, I8_MAX, "Int8", E));
        return varPos;
      case RowFieldKind.UInt8:
        view.setUint8(off, toSafeInt(name, val, 0, U8_MAX, "UInt8", E));
        return varPos;
      case RowFieldKind.Bool:
        if (typeof val !== "boolean") {
          throw new E(
            `column '${name}' dtype mismatch: expected Bool, got ${typeof val}`,
          );
        }
        this.scratchU8[off] = val ? 1 : 0;
        return varPos;
      case RowFieldKind.Date:
        view.setInt32(off, dateToDays(name, val, E), true);
        return varPos;
      case RowFieldKind.Time:
        view.setBigInt64(
          off,
          toBigIntRange(name, val, I64_MIN, I64_MAX, "Time", E),
          true,
        );
        return varPos;
      case RowFieldKind.DatetimeMs:
        view.setBigInt64(
          off,
          toDatetimeTicks(name, val, TimeUnit.MILLISECOND, "Datetime(ms)", E),
          true,
        );
        return varPos;
      case RowFieldKind.DatetimeUs:
        view.setBigInt64(
          off,
          toDatetimeTicks(name, val, TimeUnit.MICROSECOND, "Datetime(us)", E),
          true,
        );
        return varPos;
      case RowFieldKind.DatetimeNs:
        view.setBigInt64(
          off,
          toDatetimeTicks(name, val, TimeUnit.NANOSECOND, "Datetime(ns)", E),
          true,
        );
        return varPos;
      case RowFieldKind.DurationMs:
        view.setBigInt64(
          off,
          toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(ms)", E),
          true,
        );
        return varPos;
      case RowFieldKind.DurationUs:
        view.setBigInt64(
          off,
          toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(us)", E),
          true,
        );
        return varPos;
      case RowFieldKind.DurationNs:
        view.setBigInt64(
          off,
          toBigIntRange(name, val, I64_MIN, I64_MAX, "Duration(ns)", E),
          true,
        );
        return varPos;
      case RowFieldKind.String:
      case RowFieldKind.Categorical: {
        if (typeof val !== "string") {
          throw new E(
            `column '${name}' dtype mismatch: expected String/Categorical, got ${typeof val}`,
          );
        }
        if (!isWellFormedUtf16(val)) {
          throw new E(
            `column '${name}': string contains lone UTF-16 surrogate`,
          );
        }
        const [byteLen, nextPos] = this.appendUtf8(varPos, val);
        this.scratchView.setUint32(off, byteLen, true);
        return nextPos;
      }
      default:
        throw new E(`Unsupported RowFieldKind: ${String(kind)}`);
    }
  }

  private tryEncodeArrowBatch(batch: RecordBatch): Uint8Array | null {
    if (batch.numRows !== 1) return null;
    const fields = batch.schema.fields;
    const nameToIdx = new Map<string, number>();
    for (let i = 0; i < fields.length; i++) {
      const n = fields[i].name;
      if (nameToIdx.has(n)) return null; // duplicate column name -> IPC fallback
      nameToIdx.set(n, i);
    }

    const colIndices = new Array<number>(this.inputFields.length);
    for (let i = 0; i < this.inputFields.length; i++) {
      const f = this.inputFields[i];
      const ci = nameToIdx.get(f.name);
      if (ci === undefined) return null;
      const dt = fields[ci].type;
      if (!arrowTypeMatchesKind(dt, f.kind)) {
        if (
          i === this.entityIdx &&
          (arrowTypeMatchesKind(dt, RowFieldKind.String) ||
            arrowTypeMatchesKind(dt, RowFieldKind.Categorical))
        ) {
          // entity_col accepts String or Categorical
        } else {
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
      if (!vec) return null;
      const d = vec.data[0];
      if (!d || d.nullCount !== 0) continue;

      this.scratchU8[4 + (i >> 3)] |= 1 << (i & 7);
      const off = this.inFixedOffsets[i];
      const view = this.scratchView;

      switch (f.kind) {
        case RowFieldKind.Float64:
          view.setFloat64(off, (d.values as Float64Array)[0], true);
          break;
        case RowFieldKind.Float32:
          view.setFloat32(off, (d.values as Float32Array)[0], true);
          break;
        case RowFieldKind.Int64:
        case RowFieldKind.Time:
        case RowFieldKind.DatetimeMs:
        case RowFieldKind.DatetimeUs:
        case RowFieldKind.DatetimeNs:
        case RowFieldKind.DurationMs:
        case RowFieldKind.DurationUs:
        case RowFieldKind.DurationNs:
          view.setBigInt64(off, (d.values as BigInt64Array)[0], true);
          break;
        case RowFieldKind.UInt64:
          view.setBigUint64(off, (d.values as BigUint64Array)[0], true);
          break;
        case RowFieldKind.Int32:
        case RowFieldKind.Date:
          view.setInt32(off, (d.values as Int32Array)[0], true);
          break;
        case RowFieldKind.UInt32:
          view.setUint32(off, (d.values as Uint32Array)[0], true);
          break;
        case RowFieldKind.Int16:
          view.setInt16(off, (d.values as Int16Array)[0], true);
          break;
        case RowFieldKind.UInt16:
          view.setUint16(off, (d.values as Uint16Array)[0], true);
          break;
        case RowFieldKind.Int8:
          view.setInt8(off, (d.values as Int8Array)[0]);
          break;
        case RowFieldKind.UInt8:
          view.setUint8(off, (d.values as Uint8Array)[0]);
          break;
        case RowFieldKind.Bool: {
          const b = vec.get(0);
          this.scratchU8[off] = b ? 1 : 0;
          break;
        }
        case RowFieldKind.String:
        case RowFieldKind.Categorical: {
          if (f.kind === RowFieldKind.Categorical) {
            const key = (d.values as ArrayLike<number>)[0];
            const dictLen = d.dictionary?.length ?? 0;
            if (key < 0 || key >= dictLen) return null;
          }
          const s = vec.get(0);
          if (typeof s !== "string" || !isWellFormedUtf16(s)) return null;
          const [byteLen, nextPos] = this.appendUtf8(varPos, s);
          this.scratchView.setUint32(off, byteLen, true);
          varPos = nextPos;
          break;
        }
      }
    }

    return this.scratchU8.subarray(0, varPos);
  }

  tryEncodeRow(row: unknown): Uint8Array | null {
    if (row instanceof Table) {
      if (row.numRows !== 1 || row.batches.length !== 1) return null;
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
    if (
      row === null ||
      row === undefined ||
      typeof row !== "object" ||
      Array.isArray(row)
    ) {
      throw new TypeError(
        "Unsupported row input for LiveEngine.put: expected a 1-row Arrow Table/RecordBatch, plain object, Map, or Arrow StructRow",
      );
    }

    let isMap = false;
    let mapRow: Map<unknown, unknown> | null = null;
    let objRow: Record<string, unknown> | null = null;

    if (row instanceof Map) {
      if (row.size === 0) {
        throw new Error("Row object for LiveEngine.put cannot be empty");
      }
      for (const k of row.keys()) {
        if (typeof k !== "string") {
          throw new TypeError(
            `LiveEngine.put Map keys must be strings, got ${typeof k}`,
          );
        }
      }
      isMap = true;
      mapRow = row;
    } else if (row instanceof StructRow) {
      objRow = row.toJSON() as Record<string, unknown>;
      if (Object.keys(objRow).length === 0) {
        throw new Error("Row object for LiveEngine.put cannot be empty");
      }
    } else {
      const maybeJson = row as { toJSON?: unknown };
      if (!(row instanceof Date) && typeof maybeJson.toJSON === "function") {
        const plain = (maybeJson.toJSON as () => unknown)();
        if (
          plain !== null &&
          typeof plain === "object" &&
          !Array.isArray(plain)
        ) {
          objRow = plain as Record<string, unknown>;
        } else {
          objRow = row as Record<string, unknown>;
        }
      } else {
        objRow = row as Record<string, unknown>;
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
      let val: unknown;
      if (isMap) {
        val = mapRow?.get(f.name);
      } else if (
        objRow !== null &&
        Object.prototype.hasOwnProperty.call(objRow, f.name)
      ) {
        val = objRow[f.name];
      } else {
        val = undefined;
      }
      if (val === undefined) {
        throw new this.ErrorCtor(`missing required input column '${f.name}'`);
      }
      if (val === null) continue;
      this.scratchU8[4 + (i >> 3)] |= 1 << (i & 7);
      varPos = this.writeValue(i, f.name, f.kind, val, varPos);
    }

    return this.scratchU8.subarray(0, varPos);
  }

  decodeOutputTable(bytes: Uint8Array): Table {
    if (bytes.length < this.outHeaderLen) {
      throw new this.ErrorCtor(
        `truncated row wire output: got ${bytes.length} bytes, expected >= ${this.outHeaderLen}`,
      );
    }
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const id = view.getUint32(0, true);
    if (id !== this.layoutId) {
      throw new this.ErrorCtor(
        `row wire output layoutId mismatch: got ${id}, expected ${this.layoutId}`,
      );
    }

    const n = this.outputFields.length;
    const children = new Array<Data>(n);
    let varPos = this.outHeaderLen;

    for (let i = 0; i < n; i++) {
      const f = this.outputFields[i];
      const arrowField = this.outputSchema.fields[i];
      const dtype = arrowField.type;
      const isValid = (bytes[4 + (i >> 3)] & (1 << (i & 7))) !== 0;
      const off = this.outFixedOffsets[i];
      const nullProps = isValid
        ? undefined
        : { nullBitmap: NULL_BITMAP, nullCount: 1 };

      switch (f.kind) {
        case RowFieldKind.Float64:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Float64Array([isValid ? view.getFloat64(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Float32:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Float32Array([isValid ? view.getFloat32(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Int64:
        case RowFieldKind.Time:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new BigInt64Array([
              isValid ? view.getBigInt64(off, true) : 0n,
            ]),
            ...nullProps,
          });
          break;
        case RowFieldKind.DatetimeMs:
        case RowFieldKind.DatetimeUs:
        case RowFieldKind.DatetimeNs:
        case RowFieldKind.DurationMs:
        case RowFieldKind.DurationUs:
        case RowFieldKind.DurationNs: {
          const makeBig = makeData as unknown as (props: {
            type: Timestamp | Duration;
            length: number;
            data: BigInt64Array;
            nullBitmap?: Uint8Array;
            nullCount?: number;
          }) => Data<Timestamp | Duration>;
          children[i] = makeBig({
            type: dtype as Timestamp | Duration,
            length: 1,
            data: new BigInt64Array([
              isValid ? view.getBigInt64(off, true) : 0n,
            ]),
            ...nullProps,
          });
          break;
        }
        case RowFieldKind.UInt64:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new BigUint64Array([
              isValid ? view.getBigUint64(off, true) : 0n,
            ]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Int32:
        case RowFieldKind.Date:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Int32Array([isValid ? view.getInt32(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.UInt32:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Uint32Array([isValid ? view.getUint32(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Int16:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Int16Array([isValid ? view.getInt16(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.UInt16:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Uint16Array([isValid ? view.getUint16(off, true) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Int8:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Int8Array([isValid ? view.getInt8(off) : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.UInt8:
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Uint8Array([isValid ? bytes[off] : 0]),
            ...nullProps,
          });
          break;
        case RowFieldKind.Bool: {
          if (isValid && bytes[off] > 1) {
            throw new this.ErrorCtor(
              `invalid Bool byte ${bytes[off]} in row wire output '${f.name}'`,
            );
          }
          children[i] = makeData({
            type: dtype,
            length: 1,
            data: new Uint8Array([isValid && bytes[off] !== 0 ? 1 : 0]),
            ...nullProps,
          });
          break;
        }
        case RowFieldKind.String: {
          const byteLen = isValid ? view.getUint32(off, true) : 0;
          if (varPos + byteLen > bytes.length) {
            throw new this.ErrorCtor(
              `truncated row wire UTF-8 payload for '${f.name}'`,
            );
          }
          const strSlice = isValid
            ? bytes.slice(varPos, varPos + byteLen)
            : new Uint8Array(0);
          varPos += byteLen;
          children[i] = makeData({
            type: dtype,
            length: 1,
            valueOffsets: new Int32Array([0, strSlice.length]),
            data: strSlice,
            ...nullProps,
          });
          break;
        }
        case RowFieldKind.Categorical: {
          const dictType = dtype as Dictionary;
          const byteLen = isValid ? view.getUint32(off, true) : 0;
          if (varPos + byteLen > bytes.length) {
            throw new this.ErrorCtor(
              `truncated row wire UTF-8 payload for '${f.name}'`,
            );
          }
          const strSlice = isValid
            ? bytes.slice(varPos, varPos + byteLen)
            : new Uint8Array(0);
          varPos += byteLen;
          const dictData = isValid
            ? makeData({
                type: dictType.dictionary,
                length: 1,
                valueOffsets: new Int32Array([0, strSlice.length]),
                data: strSlice,
              })
            : makeData({
                type: dictType.dictionary,
                length: 0,
                valueOffsets: new Int32Array([0]),
                data: new Uint8Array(0),
              });
          children[i] = makeData({
            type: dictType,
            length: 1,
            data: new Uint32Array([0]),
            dictionary: makeVector(dictData),
            ...nullProps,
          });
          break;
        }
      }
    }

    if (varPos !== bytes.length) {
      throw new this.ErrorCtor(
        `row wire output has ${bytes.length - varPos} trailing bytes`,
      );
    }

    const structData = makeData({
      type: this.outStructType,
      length: 1,
      children,
    });
    return new Table(
      this.outputSchema,
      new RecordBatch(this.outputSchema, structData),
    );
  }
}
