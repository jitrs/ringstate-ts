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
    size: (value) => ((1 + wireOptionalSize(value.optIterLimit, (__boltffiValue0) => 4)) + wireOptionalSize(value.optNodeLimit, (__boltffiValue0) => 4)),
    encode: (writer, value) => {
        writer.writeBool(value.fastMath);
        writer.writeOptional(value.optIterLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
        writer.writeOptional(value.optNodeLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
    },
    decode: (reader) => {
        const fastMath = reader.readBool();
        const optIterLimit = reader.readOptional(() => reader.readU32());
        const optNodeLimit = reader.readOptional(() => reader.readU32());
        return {
            fastMath: fastMath,
            optIterLimit: optIterLimit,
            optNodeLimit: optNodeLimit,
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