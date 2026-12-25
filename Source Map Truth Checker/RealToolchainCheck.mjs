// Runs the checker against maps written by real build tools, with known damage added.
// npm install rescript@12 esbuild@0.25 terser@5 rollup@4 typescript@5 lodash-es@4 @jridgewell/trace-mapping@0.3
// npx rescript build && node RealToolchainCheck.mjs [seed]
import fs from "node:fs";
import * as esbuild from "esbuild";
import { minify } from "terser";
import { rollup } from "rollup";
import ts from "typescript";
import { TraceMap, decodedMappings, originalPositionFor } from "@jridgewell/trace-mapping";
import * as Codec from "./SourceMapCodec.res.mjs";
import * as Text from "./SourceText.res.mjs";
import * as Alignment from "./MapAlignment.res.mjs";
import * as Inspection from "./MapInspection.res.mjs";

let state = Number(process.argv[2] ?? 1) >>> 0;
const random = () => {
  state = (state + 0x6d2b79f5) >>> 0;
  let t = Math.imul(state ^ (state >>> 15), 1 | state);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const below = (n) => Math.floor(random() * n);

const entry = "node_modules/lodash-es/lodash.js";
const bundles = {};
const withEsbuild = async (name, options) => {
  const { outputFiles } = await esbuild.build({
    entryPoints: [entry], bundle: true, write: false, sourcemap: "external", outfile: "out.js", ...options,
  });
  const pick = (end) => outputFiles.find((f) => f.path.endsWith(end)).text;
  bundles[name] = { code: pick("out.js"), map: pick(".map") };
};
await withEsbuild("esbuild", {});
await withEsbuild("esbuild minified", { minify: true });
await withEsbuild("esbuild es2015", { target: "es2015", minifyWhitespace: true });
{
  const build = await rollup({ input: entry });
  const { output } = await build.generate({ sourcemap: true });
  bundles.rollup = { code: output[0].code, map: output[0].map.toString() };
  const result = await minify(
    { "in.js": output[0].code },
    { sourceMap: { content: JSON.parse(bundles.rollup.map), includeSources: true }, module: true },
  );
  bundles["rollup then terser"] = { code: result.code, map: result.map };
}
{
  // The library's own files joined, so tsc has a large input.
  const folder = "node_modules/lodash-es/";
  const source = fs.readdirSync(folder).filter((f) => /^_base\w+\.js$/.test(f)).slice(0, 80)
    .map((f) => fs.readFileSync(folder + f, "utf8").replace(/^(import|export) .*$/gm, "")).join("\n");
  const out = ts.transpileModule(source, {
    fileName: "base.ts",
    compilerOptions: { sourceMap: true, inlineSources: true, target: ts.ScriptTarget.ES5, module: ts.ModuleKind.CommonJS },
  });
  bundles["tsc es5"] = { code: out.outputText, map: out.sourceMapText };
}

let failed = 0;
const expect = (ok, message) => {
  if (!ok) { failed++; console.error("FAIL " + message); }
};
const options = { isPublic: false, requireMaps: false, sourceRoot: "/nonexistent" };
const inspect = (text, mapText) =>
  Inspection.inspectMap("out.js", text, mapText, undefined, "NoMap", options);

for (const [name, { code, map }] of Object.entries(bundles)) {
  // 1. Decoding and lookups agree with the reference implementation.
  const decoded = Codec.decode(map)._0[0];
  const reference = new TraceMap(map);
  const flat = decodedMappings(reference).flatMap((line, l) =>
    line.map((s) => [l, s[0], s[1] ?? -1, s[2] ?? 0, s[3] ?? 0, s[4] ?? -1].join()));
  const mine = decoded.segments.map((s) =>
    [s.genLine, s.genCol, s.source, s.origLine, s.origCol, s.name].join());
  expect(flat.length === mine.length && flat.every((s, i) => s === mine[i]), `${name}: decoding differs`);
  expect(Codec.encodeMappings(decoded.segments) === JSON.parse(map).mappings.replace(/;+$/, ""),
    `${name}: encoding differs`);
  const text = Text.make(code, "Script");
  for (let i = 0; i < 2000; i++) {
    const [line, col] = Text.positionOf(text, below(code.length));
    const at = Codec.findSegment(decoded.segments, line, col);
    const s = decoded.segments[at];
    const want = originalPositionFor(reference, { line: line + 1, column: col });
    const same = s === undefined || s.source < 0
      ? want.source === null
      : want.source !== null && want.line === s.origLine + 1 && want.column === s.origCol;
    if (!same) { expect(false, `${name}: lookup ${line}:${col} differs`); break; }
  }

  // 2. The untouched build is faithful.
  expect(inspect(code, map).verdict === "Faithful", `${name}: healthy build not faithful`);

  // 3. A map from another tool is never called faithful or shifted.
  for (const [other, { map: wrong }] of Object.entries(bundles)) {
    if (other !== name) {
      expect(inspect(code, wrong).verdict === "Mismatched", `${name} with the ${other} map not mismatched`);
    }
  }

  // 4. Random edits after the build. Ground truth is known for every segment.
  let segments = 0, before = 0, after = 0, repaired = 0;
  const rounds = 40;
  for (let round = 0; round < rounds; round++) {
    const edits = [];
    const count = 1 + below(3);
    while (edits.length < count) {
      const at = random() < 0.4 ? 0 : code.indexOf(";", below(code.length)) + 1;
      const filler = "/*" + "banner ".repeat(1 + below(12)) + "*/" + "\n".repeat(random() < 0.3 ? 1 + below(3) : 0);
      const remove = at > 0 && random() < 0.3 ? 1 + below(60) : 0;
      if (edits.every((e) => Math.abs(e.at - at) > 200)) edits.push({ at, filler: remove ? "" : filler, remove });
    }
    edits.sort((a, b) => a.at - b.at);
    let edited = "", from = 0;
    for (const e of edits) { edited += code.slice(from, e.at) + e.filler; from = e.at + e.remove; }
    edited += code.slice(from);
    const truth = (offset) => {
      let moved = offset;
      for (const e of edits) {
        if (offset >= e.at && offset < e.at + e.remove) return -1;
        if (offset >= e.at) moved += e.filler.length - e.remove;
      }
      return moved;
    };
    const editedText = Text.make(edited, "Script");
    const inspection = inspect(edited, map);
    const placed = new Set(
      Alignment.correct(decoded, editedText, inspection.evidence.analysis).map(({ segment: s }) =>
        [Text.offsetOf(editedText, s.genLine, s.genCol), s.source, s.origLine, s.origCol].join()));
    for (const s of decoded.segments) {
      const want = truth(Text.offsetOf(text, s.genLine, s.genCol));
      if (want < 0) continue;
      segments++;
      if (Text.offsetOf(editedText, s.genLine, s.genCol) === want) before++;
      if (placed.has([want, s.source, s.origLine, s.origCol].join())) after++;
    }
    expect(inspection.verdict !== "Mismatched", `${name}: ${count} edits called mismatched`);
    if (Inspection.repair(inspection).TAG === "Ok") repaired++;
  }
  const percent = (n) => ((100 * n) / segments).toFixed(3) + "%";
  console.log(`${name.padEnd(20)} ${String(decoded.segments.length).padStart(6)} segments, correct before ${percent(before)}, after ${percent(after)}, repair accepted ${repaired}/${rounds}`);
  expect(after / segments > 0.99, `${name}: placement below 99%`);
}
console.log(failed ? `${failed} checks failed` : "all checks passed");
process.exitCode = failed ? 1 : 0;
