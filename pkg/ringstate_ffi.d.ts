import { BoltFFIHandle } from "@boltffi/runtime";
export default function init(source: BufferSource | Response | WebAssembly.Module): Promise<void>;
export declare function __boltffiCancelById(callId: number): void;
export interface CompileOptions {
    readonly fastMath: boolean;
    readonly optIterLimit: number | null;
    readonly optNodeLimit: number | null;
}
export interface FfiError {
    readonly message: string;
}
export declare class FfiErrorException extends Error {
    readonly value: FfiError;
    constructor(value: FfiError);
}
export interface LspCompletionItem {
    readonly label: string;
    readonly kind: number;
    readonly detail: string;
    readonly documentation: string;
    readonly insertText: string;
}
export interface LspDiagnostic {
    readonly code: string;
    readonly severity: number;
    readonly startByte: number;
    readonly endByte: number;
    readonly line: number;
    readonly col: number;
    readonly message: string;
    readonly hint: string | null;
}
export interface LspHover {
    readonly contentsMarkdown: string;
    readonly startByte: number;
    readonly endByte: number;
}
export interface LspOperatorDoc {
    readonly name: string;
    readonly aliases: Array<string>;
    readonly category: string;
    readonly signature: string;
    readonly summary: string;
    readonly overPolicy: string;
    readonly streaming: string;
    readonly parameters: Array<LspParamInfo>;
}
export interface LspParamInfo {
    readonly label: string;
    readonly documentation: string;
}
export interface LspSignatureHelp {
    readonly label: string;
    readonly documentation: string;
    readonly parameters: Array<LspParamInfo>;
    readonly activeParameter: number;
}
export declare class LiveEngine extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): LiveEngine;
    static build(plan: Plan): LiveEngine | null;
    static compile(script: string, options: CompileOptions | null): LiveEngine | null;
    put(ipcBytes: Uint8Array): Uint8Array;
    commit(): Uint8Array;
    commitAt(ts: bigint): Uint8Array;
    step(ipcBytes: Uint8Array): Uint8Array;
    numEntities(): bigint;
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    plan(): Plan;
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
}
export declare class StreamEngine extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): StreamEngine;
    static build(plan: Plan): StreamEngine | null;
    static compile(script: string, options: CompileOptions | null): StreamEngine | null;
    step(ipcBytes: Uint8Array): Uint8Array;
    inputSchemaIpc(): Uint8Array;
    outputSchemaIpc(): Uint8Array;
    entityCol(): string;
    timeCol(): string;
    plan(): Plan;
}
export declare function compile(script: string, options: CompileOptions | null): Plan;
export declare function lspAnalyze(script: string): Array<LspDiagnostic>;
export declare function lspComplete(script: string, byteOffset: number): Array<LspCompletionItem>;
export declare function lspHover(script: string, byteOffset: number): LspHover | null;
export declare function lspListOperators(): Array<LspOperatorDoc>;
export declare function lspSignatureHelp(script: string, byteOffset: number): LspSignatureHelp | null;
