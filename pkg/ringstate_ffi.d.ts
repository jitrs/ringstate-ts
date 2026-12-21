import { BoltFFIHandle } from "@boltffi/runtime";
export default function init(source: BufferSource | Response | WebAssembly.Module): Promise<void>;
export declare function __boltffiCancelById(callId: number): void;
export interface CompileOptions {
    readonly fastMath: boolean;
    readonly optIterLimit: number | null;
    readonly optNodeLimit: number | null;
    readonly consts: Array<FfiConstEntry>;
}
export interface FfiConstEntry {
    readonly name: string;
    readonly value: FfiConstValue;
}
export interface FfiError {
    readonly message: string;
}
export declare class FfiErrorException extends Error {
    readonly value: FfiError;
    constructor(value: FfiError);
}
export interface FfiLeanVerification {
    readonly typeChecked: boolean;
    readonly isCausal: boolean;
    readonly checkedDecls: number;
    readonly verifiedOutputs: Array<string>;
    readonly nonCausalNodes: Array<string>;
    readonly kernelVersion: string;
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
export interface RowFieldSpec {
    readonly name: string;
    readonly kind: RowFieldKind;
}
export interface RowLayout {
    readonly layoutId: number;
    readonly entityIdx: number;
    readonly timeIdx: number;
    readonly inputFields: Array<RowFieldSpec>;
    readonly outputFields: Array<RowFieldSpec>;
}
export type FfiConstValue = {
    readonly tag: "Int";
    readonly value0: bigint;
} | {
    readonly tag: "UInt";
    readonly value0: bigint;
} | {
    readonly tag: "Float";
    readonly value0: number;
} | {
    readonly tag: "Bool";
    readonly value0: boolean;
} | {
    readonly tag: "String";
    readonly value0: string;
} | {
    readonly tag: "Decimal";
    readonly value0: string;
} | {
    readonly tag: "Date";
    readonly value0: number;
} | {
    readonly tag: "Time";
    readonly value0: bigint;
} | {
    readonly tag: "IntList";
    readonly value0: Array<bigint> | BigInt64Array;
} | {
    readonly tag: "FloatList";
    readonly value0: Array<number> | Float64Array;
} | {
    readonly tag: "StringList";
    readonly value0: Array<string>;
};
export type RowFieldKind = 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 | 9 | 10 | 11 | 12 | 13 | 14 | 15 | 16 | 17 | 18 | 19 | 20;
export declare const RowFieldKind: {
    readonly Bool: 0;
    readonly Int8: 1;
    readonly Int16: 2;
    readonly Int32: 3;
    readonly Int64: 4;
    readonly UInt8: 5;
    readonly UInt16: 6;
    readonly UInt32: 7;
    readonly UInt64: 8;
    readonly Float32: 9;
    readonly Float64: 10;
    readonly Date: 11;
    readonly Time: 12;
    readonly DatetimeMs: 13;
    readonly DatetimeUs: 14;
    readonly DatetimeNs: 15;
    readonly DurationMs: 16;
    readonly DurationUs: 17;
    readonly DurationNs: 18;
    readonly String: 19;
    readonly Categorical: 20;
};
export declare class LiveEngine extends BoltFFIHandle {
    protected static _typeName: string;
    private constructor();
    protected _release(handle: number): void;
    protected _unregister(): void;
    static _fromHandle(handle: number): LiveEngine;
    static build(plan: Plan): LiveEngine | null;
    static compile(script: string, options: CompileOptions | null): LiveEngine | null;
    put(ipcBytes: Uint8Array): Uint8Array;
    rowLayout(): RowLayout | null;
    putRowWire(rowBytes: Uint8Array, returnIpc: boolean): Uint8Array;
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
    verifyLean(): FfiLeanVerification;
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
