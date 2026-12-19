
import init from "./ringstate_ffi.js";
export * from "./ringstate_ffi.js";
export { default as init } from "./ringstate_ffi.js";
export const initialized = (async () => {
  const response = await fetch(new URL("./ringstate_ffi_bg.wasm", import.meta.url));
  await init(response);
})();
