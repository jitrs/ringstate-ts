import { BoltFFIHandle, WASM_ABI_VERSION, instantiateBoltFFI, wireOptionalSize, wireStringSize } from "@boltffi/runtime";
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
    size: (value) => ((((1 + wireOptionalSize(value.eggIterLimit, (__boltffiValue0) => 4)) + wireOptionalSize(value.eggNodeLimit, (__boltffiValue0) => 4)) + wireOptionalSize(value.entityCol, (__boltffiValue0) => wireStringSize(__boltffiValue0))) + wireOptionalSize(value.timeCol, (__boltffiValue0) => wireStringSize(__boltffiValue0))),
    encode: (writer, value) => {
        writer.writeBool(value.fastMath);
        writer.writeOptional(value.eggIterLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
        writer.writeOptional(value.eggNodeLimit, (__boltffiValue0) => {
            writer.writeU32(__boltffiValue0);
        });
        writer.writeOptional(value.entityCol, (__boltffiValue0) => {
            writer.writeString(__boltffiValue0);
        });
        writer.writeOptional(value.timeCol, (__boltffiValue0) => {
            writer.writeString(__boltffiValue0);
        });
    },
    decode: (reader) => {
        const fastMath = reader.readBool();
        const eggIterLimit = reader.readOptional(() => reader.readU32());
        const eggNodeLimit = reader.readOptional(() => reader.readU32());
        const entityCol = reader.readOptional(() => reader.readString());
        const timeCol = reader.readOptional(() => reader.readString());
        return {
            fastMath: fastMath,
            eggIterLimit: eggIterLimit,
            eggNodeLimit: eggNodeLimit,
            entityCol: entityCol,
            timeCol: timeCol,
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
    static compile(script, schemaIpc, options) {
        const __boltffi_script_allocation = _module.allocOwnedString(script);
        const __boltffi_schemaIpc_allocation = _module.allocWireBytes(schemaIpc);
        const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
        __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
            CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
        });
        try {
            const __boltffiReturnWriter = _module.allocWriter(4);
            try {
                const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi10LiveEngine7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_schemaIpc_allocation.ptr, __boltffi_schemaIpc_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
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
            _module.freeAlloc(__boltffi_schemaIpc_allocation);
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
    flush() {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine5flush(this._handle, __boltffiReturnWriter.ptr);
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
    flushAt(ts) {
        this._assertNotDisposed();
        const __boltffiReturnWriter = _module.allocWriter(8);
        try {
            const __boltffiError = _exports.boltffi_method_class_13ringstate_ffi10LiveEngine8flush_at(this._handle, ts, __boltffiReturnWriter.ptr);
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
    explain() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi10LiveEngine7explain(this._handle));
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
    explain() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi4Plan7explain(this._handle));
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
    static compile(script, schemaIpc, options) {
        const __boltffi_script_allocation = _module.allocOwnedString(script);
        const __boltffi_schemaIpc_allocation = _module.allocWireBytes(schemaIpc);
        const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
        __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
            CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
        });
        try {
            const __boltffiReturnWriter = _module.allocWriter(4);
            try {
                const __boltffiError = _exports.boltffi_init_class_13ringstate_ffi12StreamEngine7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_schemaIpc_allocation.ptr, __boltffi_schemaIpc_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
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
            _module.freeAlloc(__boltffi_schemaIpc_allocation);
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
    explain() {
        this._assertNotDisposed();
        return _module.takePackedUtf8String(_exports.boltffi_method_class_13ringstate_ffi12StreamEngine7explain(this._handle));
    }
}
StreamEngine._typeName = "StreamEngine";
export function compile(script, schemaIpc, options) {
    const __boltffi_script_allocation = _module.allocOwnedString(script);
    const __boltffi_schemaIpc_allocation = _module.allocWireBytes(schemaIpc);
    const __boltffi_options_writer = _module.allocWriter(wireOptionalSize(options, (__boltffiValue0) => CompileOptionsCodec.size(__boltffiValue0)));
    __boltffi_options_writer.writeOptional(options, (__boltffiValue0) => {
        CompileOptionsCodec.encode(__boltffi_options_writer, __boltffiValue0);
    });
    try {
        const __boltffiReturnWriter = _module.allocWriter(4);
        try {
            const __boltffiError = _exports.boltffi_function_13ringstate_ffi7compile(__boltffi_script_allocation.ptr, __boltffi_script_allocation.len, __boltffi_schemaIpc_allocation.ptr, __boltffi_schemaIpc_allocation.len, __boltffi_options_writer.ptr, __boltffi_options_writer.len, __boltffiReturnWriter.ptr);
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
        _module.freeAlloc(__boltffi_schemaIpc_allocation);
        _module.freeWriter(__boltffi_options_writer);
    }
}
//# sourceMappingURL=ringstate_ffi.js.map