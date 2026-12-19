import { RecordBatch, Schema, StructRow, Table } from "apache-arrow";
import { LiveEngine as FfiLiveEngine, Plan as FfiPlan, StreamEngine as FfiStreamEngine } from "../pkg/ringstate_ffi.js";
export type WasmInput = BufferSource | Response | WebAssembly.Module;
/** Accepted column value container for columnar object inputs. */
export type ColumnValues = ArrayLike<unknown> | Iterable<unknown>;
/** Accepted multi-row tabular input types for StreamEngine.step and LiveEngine.step. */
export type TableInput = Table | RecordBatch | Uint8Array | Readonly<Record<string, ColumnValues>> | ReadonlyArray<Record<string, unknown>>;
/** Accepted single-row input types for LiveEngine.put. */
export type LiveRowInput = Table | RecordBatch | Map<string, unknown> | StructRow | Record<string, unknown> | object;
export interface CompileOptions {
    readonly fastMath?: boolean;
    readonly eggIterLimit?: number | null;
    readonly eggNodeLimit?: number | null;
    readonly entityCol?: string | null;
    readonly timeCol?: string | null;
}
export declare class RingStateError extends Error {
    constructor(message: string);
}
/** Initialize the RingState WASM module (works in both Browser and Node.js). */
export declare function init(wasmInput?: WasmInput): Promise<void>;
interface MetadataInner {
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    explain(): string;
    dispose(): void;
}
declare abstract class MetadataBase<T extends MetadataInner> {
    /** @internal */
    readonly _inner: T;
    private _cachedInputSchema;
    protected constructor(inner: T);
    protected _getInputSchema(): Schema;
    get inputSchema(): Schema;
    get outputSchema(): Schema;
    get entityCol(): string;
    get timeCol(): string;
    explain(): string;
    free(): void;
}
/** Compiled RingState execution plan backed by an immutable frozen DAG. */
export declare class Plan extends MetadataBase<FfiPlan> {
    /** @internal */
    constructor(inner: FfiPlan);
    get isStreaming(): boolean;
}
/** Compile a RingState script against an Arrow Schema or Table into a reusable Plan. */
export declare function compile(script: string, schema: Schema | Table, options?: CompileOptions): Plan;
/** Stateful incremental streaming engine supporting 1..K full cross-section ticks per step. */
export declare class StreamEngine extends MetadataBase<FfiStreamEngine> {
    private constructor();
    static build(plan: Plan): StreamEngine;
    static compile(script: string, schema: Schema | Table, options?: CompileOptions): StreamEngine;
    step(ticks: TableInput): Table;
}
/** Stateful Semantic-B live-table engine with 1-entity put previews, null-padded flush, and full-tick step. */
export declare class LiveEngine extends MetadataBase<FfiLiveEngine> {
    private constructor();
    static build(plan: Plan): LiveEngine;
    static compile(script: string, schema: Schema | Table, options?: CompileOptions): LiveEngine;
    /**
     * Advance by 1..K full cross-section ticks (identical to StreamEngine.step).
     *
     * Throws RingStateError without mutating state if there is uncommitted put() data.
     */
    step(ticks: TableInput): Table;
    /**
     * Insert or revise a single entity row.
     *
     * Accepts a 1-row Arrow Table/RecordBatch, a plain JS object or class instance,
     * a Map<string, unknown>, or an Arrow StructRow (e.g. table.get(i)).
     */
    put(row: LiveRowInput): Table;
    flush(): Table;
    flushAt(ts: bigint): Table;
    get numEntities(): bigint;
}
/** Compile a RingState script directly into a StreamEngine. */
export declare function stream(script: string, schema: Schema | Table, options?: CompileOptions): StreamEngine;
/** Compile a RingState script directly into a LiveEngine. */
export declare function live(script: string, schema: Schema | Table, options?: CompileOptions): LiveEngine;
export {};
