import { DataType, RecordBatch, StructRow, Table } from "apache-arrow";
import { type RowLayout } from "../pkg/ringstate_ffi.js";
/** Zero-copy convert an Apache Arrow StructRow (e.g. `table.get(i)`) into a 1-row RecordBatch. */
export declare function structRowToRecordBatch(row: StructRow): RecordBatch | null;
export type RingStateErrorCtor = new (message: string) => Error;
export declare function validateJsScalarForArrow(name: string, val: unknown, dtype: DataType, ErrorCtor: RingStateErrorCtor): unknown;
export declare function dateToDays(name: string, val: unknown, ErrorCtor: RingStateErrorCtor): number;
export declare class TsRowCodec {
    private readonly layoutId;
    private readonly entityIdx;
    private readonly inputFields;
    private readonly outputFields;
    private readonly inValBytes;
    private readonly inFixedOffsets;
    private readonly inHeaderLen;
    private readonly outValBytes;
    private readonly outFixedOffsets;
    private readonly outHeaderLen;
    private readonly ErrorCtor;
    private scratchBuf;
    private scratchU8;
    private scratchView;
    constructor(layout: RowLayout, ErrorCtor: RingStateErrorCtor);
    private ensureScratch;
    private appendUtf8;
    private writeValue;
    private tryEncodeArrowBatch;
    tryEncodeRow(row: unknown): Uint8Array | null;
    decodeOutputRow(bytes: Uint8Array): Record<string, unknown>;
}
/** Extract row 0 of a 1-row Arrow Table into a plain JS object matching decodeOutputRow types. */
export declare function tableRow0ToObject(tbl: Table): Record<string, unknown>;
