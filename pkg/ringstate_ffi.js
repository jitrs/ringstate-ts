import { BoltFFIHandle, WASM_ABI_VERSION, instantiateBoltFFI, wireArraySize, wireOptionalSize, wireStringSize } from "@boltffi/runtime";
import { wasmBindgen as _wasmBindgen } from "./ringstate_ffi_imports.js";
let _module;
let _exports;
const _callbackImports = {};
export default async function init(source) {
    let rollback;
    try {
        await instantiateBoltFFI(source, WASM_ABI_VERSION, {
            env: _callbackImports,
            wasmBindgen: _wasmBindgen,
            bind(module) {
                const previousModule = _module;
                const previousExports = _exports;
                _module = module;
                _exports = module.exports;
                rollback = () => {
                    if (_module !== module)
                        return;
                    _module = previousModule;
                    _exports = previousExports;
                };
            },
        });
    }
    catch (error) {
        rollback?.();
        throw error;
    }
}
// Lower-level counterpart to `options.signal` / `options.cancelId`.
// `callId` must be unique among in-flight calls -- see AsyncFutureManager.cancelById.
export function __boltffiCancelById(callId) {
    _module.asyncManager.cancelById(callId);
}
const CompileOptionsCodec = {
    size: (value) => (((1 + wireOptionalSize(value.optIterLimit, (__boltffiValue0) => 4)) + wireOptionalSize(value.optNodeLimit, (__boltffiValue0) => 4)) + wireArraySize(value.consts, (__boltffiValue0) => FfiConstEntryCodec.size(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeBool(value.fastMath);
        writer.writeOptional(value.optIterLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
        writer.writeOptional(value.optNodeLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
        writer.writeArray(value.consts, (__boltffiValue0) => {
            FfiConstEntryCodec.encode(writer, __boltffiValue0);
        });
    },
    decode: (reader) => {
        const fastMath = reader.readBool();
        const optIterLimit = reader.readOptional(() => reader.readU32());
        const optNodeLimit = reader.readOptional(() => reader.readU32());
        const consts = reader.readArray(() => FfiConstEntryCodec.decode(reader));
        return {
            fastMath: fastMath,
            optIterLimit: optIterLimit,
            optNodeLimit: optNodeLimit,
            consts: consts,
        };
    },
};
const FfiConstEntryCodec = {
    size: (value) => (wireStringSize(value.name) + FfiConstValueCodec.size(value.value)),
    encode: (writer, value) => {
        writer.writeString(value.name);
        FfiConstValueCodec.encode(writer, value.value);
    },
    decode: (reader) => {
        const name = reader.readString();
        const value = FfiConstValueCodec.decode(reader);
        return {
            name: name,
            value: value,
        };
    },
};
export class FfiErrorException extends Error {
    constructor(value) {
        super("FfiError");
        this.value = value;
        this.name = "FfiErrorException";
    }
}
const FfiErrorCodec = {
    size: (value) => wireStringSize(value.message),
    encode: (writer, value) => {
        writer.writeString(value.message);
    },
    decode: (reader) => {
        const message = reader.readString();
        return {
            message: message,
        };
    },
};
const FfiLeanVerificationCodec = {
    size: (value) => (1 + wireArraySize(value.issues, (__boltffiValue0) => wireStringSize(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeBool(value.passed);
        writer.writeArray(value.issues, (__boltffiValue0) => {
            writer.writeString(__boltffiValue0);
        });
    },
    decode: (reader) => {
        const passed = reader.readBool();
        const issues = reader.readArray(() => reader.readString());
        return {
            passed: passed,
            issues: issues,
        };
    },
};
const LspCompletionItemCodec = {
    size: (value) => ((((wireStringSize(value.label) + 4) + wireStringSize(value.detail)) + wireStringSize(value.documentation)) + wireStringSize(value.insertText)),
    encode: (writer, value) => {
        writer.writeString(value.label);
        writer.writeU32(value.kind);
        writer.writeString(value.detail);
        writer.writeString(value.documentation);
        writer.writeString(value.insertText);
    },
    decode: (reader) => {
        const label = reader.readString();
        const kind = reader.readU32();
        const detail = reader.readString();
        const documentation = reader.readString();
        const insertText = reader.readString();
        return {
            label: label,
            kind: kind,
            detail: detail,
            documentation: documentation,
            insertText: insertText,
        };
    },
};
const LspDiagnosticCodec = {
    size: (value) => (((((((wireStringSize(value.code) + 4) + 4) + 4) + 4) + 4) + wireStringSize(value.message)) + wireOptionalSize(value.hint, (__boltffiValue0) => wireStringSize(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeString(value.code);
        writer.writeU32(value.severity);
        writer.writeU32(value.startByte);
        writer.writeU32(value.endByte);
        writer.writeU32(value.line);
        writer.writeU32(value.col);
        writer.writeString(value.message);
        writer.writeOptional(value.hint, (__boltffiValue0) => {
            writer.writeString(__boltffiValue0);
        });
    },
    decode: (reader) => {
        const code = reader.readString();
        const severity = reader.readU32();
        const startByte = reader.readU32();
        const endByte = reader.readU32();
        const line = reader.readU32();
        const col = reader.readU32();
        const message = reader.readString();
        const hint = reader.readOptional(() => reader.readString());
        return {
            code: code,
            severity: severity,
            startByte: startByte,
            endByte: endByte,
            line: line,
            col: col,
            message: message,
            hint: hint,
        };
    },
};
const LspHoverCodec = {
    size: (value) => ((wireStringSize(value.contentsMarkdown) + 4) + 4),
    encode: (writer, value) => {
        writer.writeString(value.contentsMarkdown);
        writer.writeU32(value.startByte);
        writer.writeU32(value.endByte);
    },
    decode: (reader) => {
        const contentsMarkdown = reader.readString();
        const startByte = reader.readU32();
        const endByte = reader.readU32();
        return {
            contentsMarkdown: contentsMarkdown,
            startByte: startByte,
            endByte: endByte,
        };
    },
};
const LspOperatorDocCodec = {
    size: (value) => (((((((wireStringSize(value.name) + wireArraySize(value.aliases, (__boltffiValue0) => wireStringSize(__boltffiValue0))) + wireStringSize(value.category)) + wireStringSize(value.signature)) + wireStringSize(value.summary)) + wireStringSize(value.overPolicy)) + wireStringSize(value.streaming)) + wireArraySize(value.parameters, (__boltffiValue0) => LspParamInfoCodec.size(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeString(value.name);
        writer.writeArray(value.aliases, (__boltffiValue0) => {
            writer.writeString(__boltffiValue0);
        });
        writer.writeString(value.category);
        writer.writeString(value.signature);
        writer.writeString(value.summary);
        writer.writeString(value.overPolicy);
        writer.writeString(value.streaming);
        writer.writeArray(value.parameters, (__boltffiValue0) => {
            LspParamInfoCodec.encode(writer, __boltffiValue0);
        });
    },
    decode: (reader) => {
        const name = reader.readString();
        const aliases = reader.readArray(() => reader.readString());
        const category = reader.readString();
        const signature = reader.readString();
        const summary = reader.readString();
        const overPolicy = reader.readString();
        const streaming = reader.readString();
        const parameters = reader.readArray(() => LspParamInfoCodec.decode(reader));
        return {
            name: name,
            aliases: aliases,
            category: category,
            signature: signature,
            summary: summary,
            overPolicy: overPolicy,
            streaming: streaming,
            parameters: parameters,
        };
    },
};
const LspParamInfoCodec = {
    size: (value) => (wireStringSize(value.label) + wireStringSize(value.documentation)),
    encode: (writer, value) => {
        writer.writeString(value.label);
        writer.writeString(value.documentation);
    },
    decode: (reader) => {
        const label = reader.readString();
        const documentation = reader.readString();
        return {
            label: label,
            documentation: documentation,
        };
    },
};
const LspSignatureHelpCodec = {
    size: (value) => (((wireStringSize(value.label) + wireStringSize(value.documentation)) + wireArraySize(value.parameters, (__boltffiValue0) => LspParamInfoCodec.size(__boltffiValue0))) + 4),
    encode: (writer, value) => {
        writer.writeString(value.label);
        writer.writeString(value.documentation);
        writer.writeArray(value.parameters, (__boltffiValue0) => {
            LspParamInfoCodec.encode(writer, __boltffiValue0);
        });
        writer.writeU32(value.activeParameter);
    },
    decode: (reader) => {
        const label = reader.readString();
        const documentation = reader.readString();
        const parameters = reader.readArray(() => LspParamInfoCodec.decode(reader));
        const activeParameter = reader.readU32();
        return {
            label: label,
            documentation: documentation,
            parameters: parameters,
            activeParameter: activeParameter,
        };
    },
};
const RowFieldSpecCodec = {
    size: (value) => (wireStringSize(value.name) + 4),
    encode: (writer, value) => {
        writer.writeString(value.name);
        RowFieldKindCodec.encode(writer, value.kind);
    },
    decode: (reader) => {
        const name = reader.readString();
        const kind = RowFieldKindCodec.decode(reader);
        return {
            name: name,
            kind: kind,
        };
    },
};
const RowLayoutCodec = {
    size: (value) => ((((4 + 4) + 4) + wireArraySize(value.inputFields, (__boltffiValue0) => RowFieldSpecCodec.size(__boltffiValue0))) + wireArraySize(value.outputFields, (__boltffiValue0) => RowFieldSpecCodec.size(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeU32(value.layoutId);
        writer.writeU32(value.entityIdx);
        writer.writeU32(value.timeIdx);
        writer.writeArray(value.inputFields, (__boltffiValue0) => {
            RowFieldSpecCodec.encode(writer, __boltffiValue0);
        });
        writer.writeArray(value.outputFields, (__boltffiValue0) => {
            RowFieldSpecCodec.encode(writer, __boltffiValue0);
        });
    },
    decode: (reader) => {
        const layoutId = reader.readU32();
        const entityIdx = reader.readU32();
        const timeIdx = reader.readU32();
        const inputFields = reader.readArray(() => RowFieldSpecCodec.decode(reader));
        const outputFields = reader.readArray(() => RowFieldSpecCodec.decode(reader));
        return {
            layoutId: layoutId,
            entityIdx: entityIdx,
            timeIdx: timeIdx,
            inputFields: inputFields,
            outputFields: outputFields,
        };
    },
};
const FfiConstValueCodec = {
    size: (value) => {
        switch (value.tag) {
            case "Int": return (4 + 8);
            case "UInt": return (4 + 8);
            case "Float": return (4 + 8);
            case "Bool": return (4 + 1);
            case "String": return (4 + wireStringSize(value.value0));
            case "Decimal": return (4 + wireStringSize(value.value0));
            case "Date": return (4 + 4);
            case "Time": return (4 + 8);
            case "IntList": return (4 + (4 + (value.value0.length * 8)));
            case "FloatList": return (4 + (4 + (value.value0.length * 8)));
            case "StringList": return (4 + wireArraySize(value.value0, (__boltffiValue0) => wireStringSize(__boltffiValue0)));
        }
    },
    encode: (writer, value) => {
        switch (value.tag) {
            case "Int":
                writer.writeI32(0);
                writer.writeI64(value.value0);
                break;
            case "UInt":
                writer.writeI32(1);
                writer.writeU64(value.value0);
                break;
            case "Float":
                writer.writeI32(2);
                writer.writeF64(value.value0);
                break;
            case "Bool":
                writer.writeI32(3);
                writer.writeBool(value.value0);
                break;
            case "String":
                writer.writeI32(4);
                writer.writeString(value.value0);
                break;
            case "Decimal":
                writer.writeI32(5);
                writer.writeString(value.value0);
                break;
            case "Date":
                writer.writeI32(6);
                writer.writeI32(value.value0);
                break;
            case "Time":
                writer.writeI32(7);
                writer.writeI64(value.value0);
                break;
            case "IntList":
                writer.writeI32(8);
                writer.writeArray(value.value0, (__boltffiValue0) => {
                    writer.writeI64(__boltffiValue0);
                });
                break;
            case "FloatList":
                writer.writeI32(9);
                writer.writeArray(value.value0, (__boltffiValue0) => {
                    writer.writeF64(__boltffiValue0);
                });
                break;
            case "StringList":
                writer.writeI32(10);
                writer.writeArray(value.value0, (__boltffiValue0) => {
                    writer.writeString(__boltffiValue0);
                });
                break;
        }
    },
    decode: (reader) => {
        const tag = reader.readI32();
        switch (tag) {
            case 0: return { tag: "Int", value0: reader.readI64() };
            case 1: return { tag: "UInt", value0: reader.readU64() };
            case 2: return { tag: "Float", value0: reader.readF64() };
            case 3: return { tag: "Bool", value0: reader.readBool() };
            case 4: return { tag: "String", value0: reader.readString() };
            case 5: return { tag: "Decimal", value0: reader.readString() };
            case 6: return { tag: "Date", value0: reader.readI32() };
            case 7: return { tag: "Time", value0: reader.readI64() };
            case 8: return { tag: "IntList", value0: reader.readI64Array() };
            case 9: return { tag: "FloatList", value0: reader.readF64Array() };
            case 10: return { tag: "StringList", value0: reader.readArray(() => reader.readString()) };
            default: throw new Error(`Unknown FfiConstValue wire tag: ${tag}`);
        }
    },
};
export const RowFieldKind = {
    Bool: 0,
    Int8: 1,
    Int16: 2,
    Int32: 3,
    Int64: 4,
    UInt8: 5,
    UInt16: 6,
    UInt32: 7,
    UInt64: 8,
    Float32: 9,
    Float64: 10,
    Date: 11,
    Time: 12,
    DatetimeMs: 13,
    DatetimeUs: 14,
    DatetimeNs: 15,
    DurationMs: 16,
    DurationUs: 17,
    DurationNs: 18,
    String: 19,
    Categorical: 20,
};
const RowFieldKindCodec = {
    size: () => 4,
    encode: (writer, value) => {
        writer.writeI32(value);
    },
    decode: (reader) => {
        const value = reader.readI32();
        switch (value) {
            case 0: return RowFieldKind.Bool;
            case 1: return RowFieldKind.Int8;
            case 2: return RowFieldKind.Int16;
            case 3: return RowFieldKind.Int32;
            case 4: return RowFieldKind.Int64;
            case 5: return RowFieldKind.UInt8;
            case 6: return RowFieldKind.UInt16;
            case 7: return RowFieldKind.UInt32;
            case 8: return RowFieldKind.UInt64;
            case 9: return RowFieldKind.Float32;
            case 10: return RowFieldKind.Float64;
            case 11: return RowFieldKind.Date;
            case 12: return RowFieldKind.Time;
            case 13: return RowFieldKind.DatetimeMs;
            case 14: return RowFieldKind.DatetimeUs;
            case 15: return RowFieldKind.DatetimeNs;
            case 16: return RowFieldKind.DurationMs;
            case 17: return RowFieldKind.DurationUs;
            case 18: return RowFieldKind.DurationNs;
            case 19: return RowFieldKind.String;
            case 20: return RowFieldKind.Categorical;
            default: throw new Error(`Unknown RowFieldKind wire tag: ${value}`);
        }
    },
};
const _LiveEngineFinalizer = typeof FinalizationRegistry === "undefined"
    ? null
    : new FinalizationRegistry((handle) => {
        _exports.boltffi_release_class_13ringstate_ffi10LiveEngine(handle);
    });
export class LiveEngine extends BoltFFIHandle {
    constructor(handle) {
        super(handle);
        _LiveEngineFinalizer?.register(this, handle, this);
    }
    _release(handle) {
        _exports.boltffi_release_class_13ringstate_ffi10LiveEngine(handle);
    }
    _unregister() {
        _LiveEngineFinalizer?.unregister(this);
    }
    static _fromHandle(handle) {
        if (handle === 0) {
            throw new Error("LiveEngine received a null handle");
        }
        return new LiveEngine(handle);
    }
    static build(plan) {
        const __boltffiReturnWriter = _module.allocWriter(4);
        try {
            const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi10LiveEngine5build(Plan._toHandle(plan), __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                FfiErrorCodec.decode(__boltffiErrorReader);
                return null;
            }
            const __boltffiReturnHandle = _module.readerFromWriter(__boltffiReturnWriter).readU32();
            return LiveEngine._fromHandle(__boltffiReturnHandle);
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    static compile(script, options) {
        const __boltffi_script_allocation = _module.allocOwnedString(script);
        const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
        __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
            CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
        });
        try {
            const __boltffiReturnWriter = _module.allocWriter(4);
            try {
                const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi10LiveEngine7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    FfiErrorCodec.decode(__boltffiErrorReader);
                    return null;
                }
                const __boltffiReturnHandle = _module.readerFromWriter(__boltffiReturnWriter).readU32();
                return LiveEngine._fromHandle(__boltffiReturnHandle);
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeWriter(__boltffi_options_writer);
        }
    }
    put(ipcBytes) {
        this._assertNotDisposed();
        const __boltffi_ipcBytes_allocation = _module.allocWireBytes(ipcBytes);
        try {
            const __boltffiReturnWriter = _module.allocWriter(8);
            try {
                const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine3put(this._handle, __boltffi_ipcBytes_allocation.ptr, __boltffi_ipcBytes_allocation.len, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
                }
                return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeAlloc(__boltffi_ipcBytes_allocation);
        }
    }
    rowLayout() {
        this._assertNotDisposed();
        return _module.readPackedBuffer(_exports.boltffi_method_class_13ringstate_ffi10LiveEngine10row_layout(this._handle), (__boltffiReader) => __boltffiReader.readOptional(() => RowLayoutCodec.decode(__boltffiReader)));
    }
    putRowWire(rowBytes, returnIpc) {
        this._assertNotDisposed();
        const __boltffi_rowBytes_allocation = _module.allocWireBytes(rowBytes);
        try {
            const __boltffiReturnWriter = _module.allocWriter(8);
            try {
                const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine12put_row_wire(this._handle, __boltffi_rowBytes_allocation.ptr, __boltffi_rowBytes_allocation.len, returnIpc, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
                }
                return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeAlloc(__boltffi_rowBytes_allocation);
        }
    }
    commit() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine6commit(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    commitAt(ts) {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine9commit_at(this._handle, ts, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    step(ipcBytes) {
        this._assertNotDisposed();
        const __boltffi_ipcBytes_allocation = _module.allocWireBytes(ipcBytes);
        try {
            const __boltffiReturnWriter = _module.allocWriter(8);
            try {
                const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine4step(this._handle, __boltffi_ipcBytes_allocation.ptr, __boltffi_ipcBytes_allocation.len, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
                }
                return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeAlloc(__boltffi_ipcBytes_allocation);
        }
    }
    numEntities() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine12num_entities(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.readerFromWriter(__boltffiReturnWriter).readU64();
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    dumps() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine5dumps(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    loads(bytes) {
        this._assertNotDisposed();
        const __boltffi_bytes_allocation = _module.allocWireBytes(bytes);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine5loads(this._handle, __boltffi_bytes_allocation.ptr, __boltffi_bytes_allocation.len);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
        }
        finally {
            _module.freeAlloc(__boltffi_bytes_allocation);
        }
    }
    inputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine16input_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    outputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine17output_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    entityCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi10LiveEngine10entity_col(this._handle));
    }
    timeCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi10LiveEngine8time_col(this._handle));
    }
    plan() {
        this._assertNotDisposed();
        return Plan._fromHandle(_exports.boltffi_method_class_13ringstate_ffi10LiveEngine4plan(this._handle));
    }
}
LiveEngine._typeName = "LiveEngine";
const _PlanFinalizer = typeof FinalizationRegistry === "undefined"
    ? null
    : new FinalizationRegistry((handle) => {
        _exports.boltffi_release_class_13ringstate_ffi4Plan(handle);
    });
export class Plan extends BoltFFIHandle {
    constructor(handle) {
        super(handle);
        _PlanFinalizer?.register(this, handle, this);
    }
    _release(handle) {
        _exports.boltffi_release_class_13ringstate_ffi4Plan(handle);
    }
    _unregister() {
        _PlanFinalizer?.unregister(this);
    }
    static _fromHandle(handle) {
        if (handle === 0) {
            throw new Error("Plan received a null handle");
        }
        return new Plan(handle);
    }
    inputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi4Plan16input_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    outputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi4Plan17output_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    entityCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi4Plan10entity_col(this._handle));
    }
    timeCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi4Plan8time_col(this._handle));
    }
    isStreaming() {
        this._assertNotDisposed();
        return _exports.boltffi_method_class_13ringstate_ffi4Plan12is_streaming(this._handle) !== 0;
    }
    verifyLean() {
        this._assertNotDisposed();
        return _module.readPackedBuffer(_exports.boltffi_method_class_13ringstate_ffi4Plan11verify_lean(this._handle), (__boltffiReader) => FfiLeanVerificationCodec.decode(__boltffiReader));
    }
}
Plan._typeName = "Plan";
const _StreamEngineFinalizer = typeof FinalizationRegistry === "undefined"
    ? null
    : new FinalizationRegistry((handle) => {
        _exports.boltffi_release_class_13ringstate_ffi12StreamEngine(handle);
    });
export class StreamEngine extends BoltFFIHandle {
    constructor(handle) {
        super(handle);
        _StreamEngineFinalizer?.register(this, handle, this);
    }
    _release(handle) {
        _exports.boltffi_release_class_13ringstate_ffi12StreamEngine(handle);
    }
    _unregister() {
        _StreamEngineFinalizer?.unregister(this);
    }
    static _fromHandle(handle) {
        if (handle === 0) {
            throw new Error("StreamEngine received a null handle");
        }
        return new StreamEngine(handle);
    }
    static build(plan) {
        const __boltffiReturnWriter = _module.allocWriter(4);
        try {
            const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi12StreamEngine5build(Plan._toHandle(plan), __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                FfiErrorCodec.decode(__boltffiErrorReader);
                return null;
            }
            const __boltffiReturnHandle = _module.readerFromWriter(__boltffiReturnWriter).readU32();
            return StreamEngine._fromHandle(__boltffiReturnHandle);
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    static compile(script, options) {
        const __boltffi_script_allocation = _module.allocOwnedString(script);
        const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
        __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
            CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
        });
        try {
            const __boltffiReturnWriter = _module.allocWriter(4);
            try {
                const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi12StreamEngine7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    FfiErrorCodec.decode(__boltffiErrorReader);
                    return null;
                }
                const __boltffiReturnHandle = _module.readerFromWriter(__boltffiReturnWriter).readU32();
                return StreamEngine._fromHandle(__boltffiReturnHandle);
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeWriter(__boltffi_options_writer);
        }
    }
    step(ipcBytes) {
        this._assertNotDisposed();
        const __boltffi_ipcBytes_allocation = _module.allocWireBytes(ipcBytes);
        try {
            const __boltffiReturnWriter = _module.allocWriter(8);
            try {
                const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi12StreamEngine4step(this._handle, __boltffi_ipcBytes_allocation.ptr, __boltffi_ipcBytes_allocation.len, __boltffiReturnWriter.ptr);
                if (__boltffiError !== 0n) {
                    const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                    throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
                }
                return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
            }
            finally {
                _module.freeWriter(__boltffiReturnWriter);
            }
        }
        finally {
            _module.freeAlloc(__boltffi_ipcBytes_allocation);
        }
    }
    inputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi12StreamEngine16input_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    outputSchemaIpc() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi12StreamEngine17output_schema_ipc(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    entityCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi12StreamEngine10entity_col(this._handle));
    }
    timeCol() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi12StreamEngine8time_col(this._handle));
    }
    plan() {
        this._assertNotDisposed();
        return Plan._fromHandle(_exports.boltffi_method_class_13ringstate_ffi12StreamEngine4plan(this._handle));
    }
    dumps() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi12StreamEngine5dumps(this._handle, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            return _module.takePackedBytes(_module.readerFromWriter(__boltffiReturnWriter).readU64());
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    loads(bytes) {
        this._assertNotDisposed();
        const __boltffi_bytes_allocation = _module.allocWireBytes(bytes);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi12StreamEngine5loads(this._handle, __boltffi_bytes_allocation.ptr, __boltffi_bytes_allocation.len);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
        }
        finally {
            _module.freeAlloc(__boltffi_bytes_allocation);
        }
    }
}
StreamEngine._typeName = "StreamEngine";
export function compile(script, options) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
    __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
        CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
    });
    try {
        const __boltffiReturnWriter = _module.allocWriter(4);
        try {
            const __boltffiError = _exports.boltffi_function_13ringstate_ffi7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
            if (__boltffiError !== 0n) {
                const __boltffiErrorReader = _module.takePackedBuffer(__boltffiError);
                throw new FfiErrorException(FfiErrorCodec.decode(__boltffiErrorReader));
            }
            const __boltffiReturnHandle = _module.readerFromWriter(__boltffiReturnWriter).readU32();
            return Plan._fromHandle(__boltffiReturnHandle);
        }
        finally {
            _module.freeWriter(__boltffiReturnWriter);
        }
    }
    finally {
        _module.freeWriter(__boltffi_options_writer);
    }
}
export function lspAnalyze(script) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    return _module.readPackedBuffer(_exports.boltffi_function_13ringstate_ffi11lsp_analyze(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len), (__boltffiReader) => __boltffiReader.readArray(() => LspDiagnosticCodec.decode(__boltffiReader)));
}
export function lspComplete(script, byteOffset) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    return _module.readPackedBuffer(_exports.boltffi_function_13ringstate_ffi12lsp_complete(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, byteOffset), (__boltffiReader) => __boltffiReader.readArray(() => LspCompletionItemCodec.decode(__boltffiReader)));
}
export function lspHover(script, byteOffset) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    return _module.readPackedBuffer(_exports.boltffi_function_13ringstate_ffi9lsp_hover(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, byteOffset), (__boltffiReader) => __boltffiReader.readOptional(() => LspHoverCodec.decode(__boltffiReader)));
}
export function lspListOperators() {
    return _module.readPackedBuffer(_exports.boltffi_function_13ringstate_ffi18lsp_list_operators(), (__boltffiReader) => __boltffiReader.readArray(() => LspOperatorDocCodec.decode(__boltffiReader)));
}
export function lspSignatureHelp(script, byteOffset) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    return _module.readPackedBuffer(_exports.boltffi_function_13ringstate_ffi18lsp_signature_help(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, byteOffset), (__boltffiReader) => __boltffiReader.readOptional(() => LspSignatureHelpCodec.decode(__boltffiReader)));
}
//# sourceMappingURL=ringstate_ffi.js.map