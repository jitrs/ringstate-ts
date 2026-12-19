#!/usr/bin/env node
// Zero-dependency Node.js stdio JSON-RPC 2.0 Language Server for RingState DSL.
// Powered directly by the compiled Rust/WASM language service via BoltFFI.
import {
  analyzeScript,
  complete,
  hover,
  init,
  signatureHelp,
} from "../dist/index.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function posToByteOffset(text, line, character) {
  if (line < 0) return 0;
  const lines = text.split("\n");
  if (line >= lines.length) return encoder.encode(text).length;
  let byteOff = 0;
  for (let i = 0; i < line; i++) {
    byteOff += encoder.encode(`${lines[i]}\n`).length;
  }
  const lineStr = lines[line].replace(/\r$/, "");
  let utf16 = 0;
  for (const ch of lineStr) {
    if (utf16 >= character) break;
    utf16 += ch.length;
    byteOff += encoder.encode(ch).length;
  }
  return byteOff;
}

function byteOffsetToPos(text, byteOffset) {
  const raw = encoder.encode(text).subarray(0, Math.max(0, byteOffset));
  const prefix = decoder.decode(raw);
  const parts = prefix.split("\n");
  const line = parts.length - 1;
  const character = parts[parts.length - 1].replace(/\r$/, "").length;
  return { line, character };
}

function advanceOneUtf8Char(rawBytes, offset) {
  if (offset < 0) return 0;
  if (offset >= rawBytes.length) return rawBytes.length;
  let pos = offset + 1;
  while (pos < rawBytes.length && (rawBytes[pos] & 0xc0) === 0x80) {
    pos++;
  }
  return pos;
}

function writeMessage(payload) {
  const body = Buffer.from(JSON.stringify(payload), "utf8");
  const header = Buffer.from(`Content-Length: ${body.length}\r\n\r\n`, "ascii");
  process.stdout.write(Buffer.concat([header, body]));
}

function publishDiagnostics(uri, text) {
  const diags = analyzeScript(text);
  const rawBytes = encoder.encode(text);
  const lspDiags = diags.map((d) => {
    const endByte =
      d.endByte > d.startByte
        ? d.endByte
        : advanceOneUtf8Char(rawBytes, d.startByte);
    return {
      range: {
        start: byteOffsetToPos(text, d.startByte),
        end: byteOffsetToPos(text, endByte),
      },
      severity: d.severity,
      code: d.code,
      source: "ringstate",
      message: d.hint ? `${d.message}\nhint: ${d.hint}` : d.message,
    };
  });
  writeMessage({
    jsonrpc: "2.0",
    method: "textDocument/publishDiagnostics",
    params: { uri, diagnostics: lspDiags },
  });
}

async function main() {
  await init();

  const documents = new Map();
  let shutdownRequested = false;
  let buffer = Buffer.alloc(0);

  function handleMessage(msg) {
    const { id, method, params = {} } = msg;
    if (method === "initialize") {
      writeMessage({
        jsonrpc: "2.0",
        id,
        result: {
          capabilities: {
            textDocumentSync: 1,
            hoverProvider: true,
            completionProvider: { triggerCharacters: [".", "$"] },
            signatureHelpProvider: { triggerCharacters: ["(", ","] },
          },
          serverInfo: { name: "ringstate-lsp", version: "0.1.0" },
        },
      });
    } else if (method === "initialized") {
      return;
    } else if (method === "shutdown") {
      shutdownRequested = true;
      writeMessage({ jsonrpc: "2.0", id, result: null });
    } else if (method === "exit") {
      process.exit(shutdownRequested ? 0 : 1);
    } else if (method === "textDocument/didOpen") {
      const uri = params.textDocument?.uri ?? "";
      const text = params.textDocument?.text ?? "";
      documents.set(uri, text);
      publishDiagnostics(uri, text);
    } else if (method === "textDocument/didChange") {
      const uri = params.textDocument?.uri ?? "";
      const changes = params.contentChanges ?? [];
      if (changes.length > 0) {
        const text = changes[changes.length - 1].text ?? "";
        documents.set(uri, text);
        publishDiagnostics(uri, text);
      }
    } else if (method === "textDocument/didClose") {
      const uri = params.textDocument?.uri ?? "";
      documents.delete(uri);
      writeMessage({
        jsonrpc: "2.0",
        method: "textDocument/publishDiagnostics",
        params: { uri, diagnostics: [] },
      });
    } else if (method === "textDocument/completion") {
      const uri = params.textDocument?.uri ?? "";
      const pos = params.position ?? { line: 0, character: 0 };
      const text = documents.get(uri) ?? "";
      const off = posToByteOffset(text, pos.line, pos.character);
      const items = complete(text, off).map((it) => ({
        label: it.label,
        kind: it.kind,
        detail: it.detail,
        documentation: it.documentation,
        insertText: it.insertText,
      }));
      writeMessage({ jsonrpc: "2.0", id, result: items });
    } else if (method === "textDocument/hover") {
      const uri = params.textDocument?.uri ?? "";
      const pos = params.position ?? { line: 0, character: 0 };
      const text = documents.get(uri) ?? "";
      const off = posToByteOffset(text, pos.line, pos.character);
      const h = hover(text, off);
      const result = h
        ? {
            contents: { kind: "markdown", value: h.contentsMarkdown },
            range: {
              start: byteOffsetToPos(text, h.startByte),
              end: byteOffsetToPos(text, h.endByte),
            },
          }
        : null;
      writeMessage({ jsonrpc: "2.0", id, result });
    } else if (method === "textDocument/signatureHelp") {
      const uri = params.textDocument?.uri ?? "";
      const pos = params.position ?? { line: 0, character: 0 };
      const text = documents.get(uri) ?? "";
      const off = posToByteOffset(text, pos.line, pos.character);
      const sig = signatureHelp(text, off);
      const result = sig
        ? {
            signatures: [
              {
                label: sig.label,
                documentation: sig.documentation,
                parameters: sig.parameters.map((p) => ({
                  label: p.label,
                  documentation: p.documentation,
                })),
              },
            ],
            activeSignature: 0,
            activeParameter: sig.activeParameter,
          }
        : null;
      writeMessage({ jsonrpc: "2.0", id, result });
    } else if (id !== undefined) {
      writeMessage({ jsonrpc: "2.0", id, result: null });
    }
  }

  process.stdin.on("data", (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (true) {
      const sep = buffer.indexOf("\r\n\r\n");
      if (sep === -1) break;
      const header = buffer.subarray(0, sep).toString("ascii");
      const match = /^content-length:\s*(\d+)\s*$/im.exec(header);
      if (!match) {
        buffer = buffer.subarray(sep + 4);
        continue;
      }
      const length = Number.parseInt(match[1], 10);
      if (!Number.isSafeInteger(length) || length < 0) {
        buffer = buffer.subarray(sep + 4);
        continue;
      }
      const total = sep + 4 + length;
      if (buffer.length < total) break;
      const body = buffer.subarray(sep + 4, total).toString("utf8");
      buffer = buffer.subarray(total);
      let msg;
      try {
        msg = JSON.parse(body);
        if (msg === null || typeof msg !== "object" || Array.isArray(msg)) {
          throw new TypeError("JSON-RPC message must be an object");
        }
      } catch {
        writeMessage({
          jsonrpc: "2.0",
          id: null,
          error: { code: -32700, message: "Parse error" },
        });
        continue;
      }
      try {
        handleMessage(msg);
      } catch (err) {
        if (msg.id !== undefined) {
          writeMessage({
            jsonrpc: "2.0",
            id: msg.id,
            error: {
              code: -32603,
              message: err instanceof Error ? err.message : String(err),
            },
          });
        }
      }
    }
  });
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
