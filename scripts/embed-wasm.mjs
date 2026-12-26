// Post-bundle step: baileys-core loads its WASM kernels at runtime with
// readFileSync(new URL("./wasm/<variant>.wasm", import.meta.url)). In a
// single-file esbuild bundle those files are not present, so inline both
// WASM binaries as base64 data URLs and teach readWasm() to decode them.
// Runs automatically via the "postbundle" npm lifecycle script.
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const bundlePath = path.join(root, "build", "server.mjs");
const wasmDir = path.join(root, "node_modules", "baileys-core", "dist", "wasm");

const variants = ["simd", "nosimd"];
const dataUrls = {};
for (const variant of variants) {
  const bytes = readFileSync(path.join(wasmDir, `${variant}.wasm`));
  dataUrls[variant] = `data:application/wasm;base64,${bytes.toString("base64")}`;
}

let code = readFileSync(bundlePath, "utf8");

const oldLocations = `wasmLocations = {
      simd: new URL("./wasm/simd.wasm", import.meta.url),
      nosimd: new URL("./wasm/nosimd.wasm", import.meta.url)
    };`;
const newLocations = `wasmLocations = {
      simd: new URL(${JSON.stringify(dataUrls.simd)}),
      nosimd: new URL(${JSON.stringify(dataUrls.nosimd)})
    };`;
if (!code.includes(oldLocations)) {
  throw new Error("embed-wasm: could not find baileys-core wasmLocations in build/server.mjs");
}
code = code.replace(oldLocations, newLocations);

const oldRead = `function readWasm(location) {
  try {
    return readFileSync(location);
  } catch (error) {`;
const newRead = `function readWasm(location) {
  try {
    const href = String(location);
    if (href.startsWith("data:")) {
      return Buffer.from(href.slice(href.indexOf(",") + 1), "base64");
    }
    return readFileSync(location);
  } catch (error) {`;
if (!code.includes(oldRead)) {
  throw new Error("embed-wasm: could not find baileys-core readWasm in build/server.mjs");
}
code = code.replace(oldRead, newRead);

// esbuild's ESM output leaves dynamic CJS require() calls (e.g. pino's
// require("node:os")) routed through __require, which throws in ESM where no
// global require exists. Provide a real require() via createRequire.
const requireShim = `import { createRequire as __strawberryCreateRequire } from "node:module";
const require = __strawberryCreateRequire(import.meta.url);
`;
if (!code.startsWith(requireShim)) {
  code = requireShim + code;
}

writeFileSync(bundlePath, code);
console.log(`[embed-wasm] inlined baileys-core WASM (${variants.join(", ")}) into build/server.mjs`);
