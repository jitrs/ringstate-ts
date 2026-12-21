// Self-contained LSP & Operator Catalog test suite for ringstate-ts.
// 1:1 isomorphic with packages/ringstate-py/tests/test_lsp.py: covers programmatic
// API (analyzeScript, complete, hover, signatureHelp, listOperators) and live stdio
// JSON-RPC 2.0 server roundtrip.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  analyzeScript,
  complete,
  hover,
  init,
  listOperators,
  signatureHelp,
} from "../dist/index.js";

async function main() {
  await init();

  // 1. Declarative operator catalog
  const ops = listOperators();
  assert.ok(ops.length >= 90, `expected >= 90 operators, got ${ops.length}`);
  const names = new Set(ops.map((o) => o.name));
  for (const req of [
    "rolling_mean",
    "mean",
    "rank",
    "opt_price",
    "dt_year",
    "ols_resid",
  ]) {
    assert.ok(names.has(req), `missing operator ${req}`);
  }
  const madOp = ops.find((o) => o.name === "mad_winsorize");
  assert.ok(madOp, "missing mad_winsorize operator");
  assert.deepEqual(
    madOp.parameters.map((p) => p.label.split(":")[0]),
    ["x", "n", "k"],
  );

  // 2. Multi-error schema-optional analysis with typo hint + OfflineOnly info
  const script =
    'key entity = "symbol"\n' +
    'key time = "timestamp"\n' +
    'export a = rolling_maen($close, 5).over("symbol")\n' +
    "export b = rolling_mean($close, 5)\n" +
    'export lead = lag($close, -1).over("symbol")\n';
  const diags = analyzeScript(script);
  const codes = new Set(diags.map((d) => d.code));
  assert.ok(codes.has("E203") && codes.has("E202") && codes.has("E501"));
  const typo = diags.find((d) => d.code === "E203");
  assert.equal(typo.hint, "did you mean 'rolling_mean'?");
  const offline = diags.find((d) => d.code === "E501");
  assert.equal(offline.severity, 3);

  // 3. Context-aware completion with in-script schema (`$`), function prefix, and `.over`
  const colScript =
    "schema {\n" +
    "    timestamp: Int64\n" +
    "    symbol: String\n" +
    "    close: Float64\n" +
    "}\n" +
    "export x = $cl";
  const colItems = complete(colScript, Buffer.byteLength(colScript, "utf8"));
  assert.deepEqual(
    colItems.map((it) => it.label),
    ["$close"],
  );

  const fnItems = complete("export x = rolling_m", 20);
  assert.ok(fnItems.some((it) => it.label === "rolling_mean"));
  const overItems = complete("export x = rolling_mean($close, 5).ov", 37);
  assert.deepEqual(
    overItems.map((it) => it.label),
    ["over"],
  );

  // 4. Hover & Signature Help
  const sOpt = "export p = opt_price(true, $s, $k, $t, $r, $q, $v)";
  const h = hover(sOpt, 13);
  assert.ok(h && h.contentsMarkdown.includes("opt_price"));
  const sig = signatureHelp(sOpt, sOpt.indexOf("$t"));
  assert.ok(sig && sig.label.startsWith("opt_price("));
  assert.equal(sig.activeParameter, 3);

  // 5. Live stdio JSON-RPC 2.0 roundtrip against bin/ringstate-lsp.mjs
  const frame = (obj) => {
    const body = Buffer.from(JSON.stringify(obj), "utf8");
    return Buffer.concat([
      Buffer.from(`Content-Length: ${body.length}\r\n\r\n`, "ascii"),
      body,
    ]);
  };
  const input = Buffer.concat([
    frame({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} }),
    frame({ jsonrpc: "2.0", method: "initialized", params: {} }),
    frame({
      jsonrpc: "2.0",
      method: "textDocument/didOpen",
      params: {
        textDocument: {
          uri: "file:///test.txt",
          languageId: "plaintext",
          version: 1,
          text: 'export a = rolling_maen($close, 5).over("symbol")\n',
        },
      },
    }),
    frame({
      jsonrpc: "2.0",
      id: 2,
      method: "textDocument/hover",
      params: {
        textDocument: { uri: "file:///test.txt" },
        position: { line: 0, character: 36 },
      },
    }),
    frame({ jsonrpc: "2.0", id: 3, method: "shutdown", params: null }),
    frame({ jsonrpc: "2.0", method: "exit", params: null }),
  ]);

  const proc = spawnSync(
    process.execPath,
    [new URL("../bin/ringstate-lsp.mjs", import.meta.url).pathname],
    {
      input,
    },
  );
  assert.equal(proc.status, 0, proc.stderr.toString("utf8"));

  const raw = proc.stdout;
  const responses = [];
  let idx = 0;
  while (idx < raw.length) {
    const sep = raw.indexOf("\r\n\r\n", idx);
    const header = raw.subarray(idx, sep).toString("ascii");
    const len = Number.parseInt(header.split(":")[1].trim(), 10);
    const start = sep + 4;
    responses.push(
      JSON.parse(raw.subarray(start, start + len).toString("utf8")),
    );
    idx = start + len;
  }

  const initResp = responses.find((r) => r.id === 1);
  assert.equal(initResp.result.serverInfo.name, "ringstate-lsp");
  const diagNotif = responses.find(
    (r) => r.method === "textDocument/publishDiagnostics",
  );
  assert.ok(diagNotif.params.diagnostics.some((d) => d.code === "E203"));
  const hoverResp = responses.find((r) => r.id === 2);
  assert.ok(
    hoverResp.result && hoverResp.result.contents.value.includes(".over("),
  );

  // 6. In-script schema { ... } LSP analysis & completion
  {
    const validScript =
      "schema {\n" +
      "    timestamp: Int64\n" +
      "    symbol: String\n" +
      "    close: Float64\n" +
      "}\n" +
      'key entity = "symbol"\n' +
      'key time = "timestamp"\n' +
      'export ma2 = rolling_mean($close, 2).over("symbol")\n';
    assert.deepEqual(analyzeScript(validScript), []);

    const badDiags = analyzeScript(
      validScript + "export bad = $missing_col + 1.0\n",
    );
    assert.ok(badDiags.some((d) => d.code === "E301"));

    const compScript =
      "schema {\n" +
      "    timestamp: Int64\n" +
      "    symbol: String\n" +
      "    script_col: Float64\n" +
      "}\n" +
      'key entity = "symbol"\n' +
      'key time = "timestamp"\n' +
      "export x = $sc";
    const items = complete(compScript, Buffer.byteLength(compScript, "utf8"));
    assert.deepEqual(
      items.map((it) => it.label),
      ["$script_col"],
    );
  }

  // 7. Framing recovery (bad headers + malformed JSON) & CRLF + multi-byte UTF-8 LSP
  {
    const parseResponses = (raw) => {
      const out = [];
      let idx = 0;
      while (idx < raw.length) {
        const sep = raw.indexOf("\r\n\r\n", idx);
        const header = raw.subarray(idx, sep).toString("ascii");
        const len = Number.parseInt(header.split(":")[1].trim(), 10);
        const start = sep + 4;
        out.push(JSON.parse(raw.subarray(start, start + len).toString("utf8")));
        idx = start + len;
      }
      return out;
    };

    const badJson = Buffer.from("{bad json", "utf8");
    const recoveryInput = Buffer.concat([
      Buffer.from("X-No-Length: 1\r\n\r\n", "ascii"),
      Buffer.from("X-Content-Length: 99\r\n\r\n", "ascii"),
      Buffer.from("Content-Length: -5\r\n\r\n", "ascii"),
      Buffer.from("Content-Length: 9999999999999999999999999\r\n\r\n", "ascii"),
      Buffer.from(`Content-Length: ${badJson.length}\r\n\r\n`, "ascii"),
      badJson,
      frame({ jsonrpc: "2.0", id: 10, method: "initialize", params: {} }),
      frame({
        jsonrpc: "2.0",
        method: "textDocument/didOpen",
        params: {
          textDocument: {
            uri: "file:///utf8.txt",
            languageId: "plaintext",
            version: 1,
            text: '# 中文\r\nexport a = rolling_maen($close, 5).over("symbol")\r\n',
          },
        },
      }),
      frame({
        jsonrpc: "2.0",
        id: 11,
        method: "textDocument/signatureHelp",
        params: {
          textDocument: { uri: "file:///utf8.txt" },
          position: { line: 1, character: 27 },
        },
      }),
      frame({ jsonrpc: "2.0", id: 12, method: "shutdown", params: null }),
      frame({ jsonrpc: "2.0", method: "exit", params: null }),
    ]);

    const proc2 = spawnSync(
      process.execPath,
      [new URL("../bin/ringstate-lsp.mjs", import.meta.url).pathname],
      { input: recoveryInput },
    );
    assert.equal(proc2.status, 0, proc2.stderr.toString("utf8"));
    const resps = parseResponses(proc2.stdout);
    const parseErr = resps.find((r) => r.error?.code === -32700);
    assert.ok(parseErr, "expected JSON-RPC -32700 parse error");
    const initResp2 = resps.find((r) => r.id === 10);
    assert.equal(initResp2.result.serverInfo.name, "ringstate-lsp");
    const diagNotif2 = resps.find(
      (r) => r.method === "textDocument/publishDiagnostics",
    );
    const e203 = diagNotif2.params.diagnostics.find((d) => d.code === "E203");
    assert.ok(e203, "expected E203 diagnostic on CRLF UTF-8 script");
    assert.equal(e203.range.start.line, 1);
    assert.equal(e203.range.start.character, 11);

    // Programmatic UTF-8 signature help
    const utf8SigScript = "x = 中rolling_mean($close, ";
    const utf8Sig = signatureHelp(
      utf8SigScript,
      Buffer.byteLength(utf8SigScript, "utf8"),
    );
    assert.ok(utf8Sig && utf8Sig.label.startsWith("rolling_mean("));
    assert.equal(utf8Sig.activeParameter, 1);
  }

  console.log("ringstate-ts test_lsp: ALL CHECKS PASSED");
}

await main();
