import { RecordBatch, Schema, StructRow, Table } from "apache-arrow";
import { LiveEngine as FfiLiveEngine, Plan as FfiPlan, StreamEngine as FfiStreamEngine, type LspCompletionItem, type LspDiagnostic, type LspHover, type LspOperatorDoc, type LspParamInfo, type LspSignatureHelp } from "../pkg/ringstate_ffi.js";
export type { LspCompletionItem, LspDiagnostic, LspHover, LspOperatorDoc, LspParamInfo, LspSignatureHelp, };
export type WasmInput = BufferSource | Response | WebAssembly.Module;
/** Accepted column value container for columnar object inputs. */
export type ColumnValues = ArrayLike<unknown> | Iterable<unknown>;
/** Accepted multi-row tabular input types for StreamEngine.step and LiveEngine.step. */
export type TableInput = Table | RecordBatch | Uint8Array | Readonly<Record<string, ColumnValues>> | ReadonlyArray<Record<string, unknown>>;
/** Accepted single-row input types for LiveEngine.put. */
export type LiveRowInput = Table | RecordBatch | Map<string, unknown> | StructRow | Record<string, unknown> | object;
/** Accepted external compile-time constant value in TypeScript. */
export type ConstInput = number | bigint | boolean | string | Date | ReadonlyArray<number | bigint> | ReadonlyArray<string> | BigInt64Array | Float64Array;
export interface CompileOptions {
    readonly fastMath?: boolean;
    readonly optIterLimit?: number | null;
    readonly optNodeLimit?: number | null;
    readonly consts?: Readonly<Record<string, ConstInput>>;
}
export interface LeanVerification {
    readonly passed: boolean;
    readonly issues: string[];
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
    free(): void;
}
/** Compiled RingState execution plan backed by an immutable frozen DAG. */
export declare class Plan extends MetadataBase<FfiPlan> {
    /** @internal */
    constructor(inner: FfiPlan);
    get isStreaming(): boolean;
    /** Formally verify this compiled plan using the embedded Lean 4 kernel. */
    verifyLean(): LeanVerification;
}
/** Compile a RingState script declaring schema { ... }, key entity, and key time. */
export declare function compile(script: string, options?: CompileOptions): Plan;
/** Stateful incremental streaming engine supporting 1..K full cross-section ticks per step. */
export declare class StreamEngine extends MetadataBase<FfiStreamEngine> {
    private constructor();
    static build(plan: Plan): StreamEngine;
    static compile(script: string, options?: CompileOptions): StreamEngine;
    step(ticks: TableInput): Table;
    /** Return a reusable Plan handle sharing this engine's compiled execution graph. */
    plan(): Plan;
    /** Serialize all committed streaming state to a byte-deterministic binary snapshot. */
    dumps(): Uint8Array;
    /** Atomically validate and restore streaming state from a binary snapshot. */
    loads(data: Uint8Array): void;
}
/** Stateful live engine with single-entity put previews, cross-section commit, and full-tick step. */
export declare class LiveEngine extends MetadataBase<FfiLiveEngine> {
    private _rowCodec;
    private constructor();
    private _getRowCodec;
    static build(plan: Plan): LiveEngine;
    static compile(script: string, options?: CompileOptions): LiveEngine;
    /**
     * Advance by 1..K full cross-section ticks (identical to StreamEngine.step).
     *
     * Throws RingStateError without mutating state if there is uncommitted put() data.
     */
    step(ticks: TableInput): Table;
    /**
     * Insert or revise a single entity row and return the preview row as a plain JS object.
     *
     * Accepts a 1-row Arrow Table/RecordBatch, a plain JS object or class instance,
     * a Map<string, unknown>, or an Arrow StructRow (e.g. table.get(i)).
     */
    put<T = Record<string, unknown>>(row: LiveRowInput): T;
    commit(): Table;
    commitAt(ts: bigint): Table;
    /** Return a reusable Plan handle sharing this engine's compiled execution graph. */
    plan(): Plan;
    get numEntities(): bigint;
    /** Serialize all committed live-engine state to a byte-deterministic binary snapshot. */
    dumps(): Uint8Array;
    /** Atomically validate and restore live-engine state from a committed binary snapshot. */
    loads(data: Uint8Array): void;
}
/** Compile a RingState script directly into a StreamEngine. */
export declare function stream(script: string, options?: CompileOptions): StreamEngine;
/** Compile a RingState script directly into a LiveEngine. */
export declare function live(script: string, options?: CompileOptions): LiveEngine;
/** Analyze a RingState DSL script (with in-script schema and keys) and return all diagnostics. */
export declare function analyzeScript(script: string): LspDiagnostic[];
/** Compute context-aware autocomplete suggestions at a UTF-8 byte offset. */
export declare function complete(script: string, byteOffset: number): LspCompletionItem[];
/** Compute Markdown hover documentation at a UTF-8 byte offset. */
export declare function hover(script: string, byteOffset: number): LspHover | null;
/** Compute active call signature help at a UTF-8 byte offset. */
export declare function signatureHelp(script: string, byteOffset: number): LspSignatureHelp | null;
/** Export the complete declarative catalog of RingState DSL operators and parameter specs. */
export declare function listOperators(): LspOperatorDoc[];
