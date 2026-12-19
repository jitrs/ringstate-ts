import { test } from "bun:test";

test("ringstate-ts core suite", async () => {
  await import("./test_core.mjs");
});

test("ringstate-ts inputs suite", async () => {
  await import("./test_inputs.mjs");
});

test("ringstate-ts lsp suite", async () => {
  await import("./test_lsp.mjs");
});
