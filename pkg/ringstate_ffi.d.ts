import { BoltFFIHandle } from "@boltffi/runtime";
export default function init(source: BufferSource | Response | WebAssembly.Module): Promise<void>;
export declare function __boltffiCancelById(callId: number): void;
export interface CompileOptions {
    readonly fastMath: boolean;
    readonly eggIterLimit: number | null;
    readonly eggNodeLimit: number | null;
    readonly entityCol: string | null;
    readonly timeCol: string | null;
}
export interface FfiError {
    readonly message: string;
}
export declare class FfiErrorException extends Error {
    readonly value: FfiError;
    constructor(value: FfiError);
}
export declare class LiveEngine extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): LiveEngine;
    static build(plan: Plan): LiveEngine | null;
    static compile(script: string, schemaIpc: Uint8Array, options: CompileOptions | null): LiveEngine | null;
    put(ipcBytes: Uint8Array): Uint8Array;
    flush(): Uint8Array;
    flushAt(ts: bigint): Uint8Array;
    step(ipcBytes: Uint8Array): Uint8Array;
    numEntities(): bigint;
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    explain(): string;
}
export declare class Plan extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): Plan;
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    isStreaming(): boolean;
    explain(): string;
}
export declare class StreamEngine extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): StreamEngine;
    static build(plan: Plan): StreamEngine | null;
    static compile(script: string, schemaIpc: Uint8Array, options: CompileOptions | null): StreamEngine | null;
    step(ipcBytes: Uint8Array): Uint8Array;
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    explain(): string;
}
export declare function compile(script: string, schemaIpc: Uint8Array, options: CompileOptions | null): Plan;
