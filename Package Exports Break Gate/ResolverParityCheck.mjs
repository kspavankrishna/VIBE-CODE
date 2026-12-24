// Fuzzes the PureScript resolver against the real ones: the Node binary running this
// script, plus TypeScript and esbuild when they can be found.
//
//   node ResolverParityCheck.mjs [--packages N] [--seed N] [--libs DIR]
//
// --libs names a directory whose node_modules holds typescript and esbuild.
// PURS_OUTPUT overrides the compiler output directory, ./output by default.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";

const option = (name, fallback) => {
  const at = process.argv.indexOf(name);
  return at === -1 ? fallback : process.argv[at + 1];
};
const packageCount = Number(option("--packages", "400"));
const seed = Number(option("--seed", "1"));
const libs = path.resolve(option("--libs", "."));
const output = path.resolve(process.env.PURS_OUTPUT ?? "output");

const load = (name) => import(pathToFileURL(path.join(output, name, "index.js")).href);
const { buildTree } = await load("PackageTree");
const { resolve } = await load("ExportsResolver");
const { builtInProfiles } = await load("ConsumerProfiles");
const Maybe = await load("Data.Maybe");
const Either = await load("Data.Either");

const optional = (name) => {
  try {
    return createRequire(path.join(libs, "noop.js"))(name);
  } catch {
    return null;
  }
};
const ts = optional("typescript");
const esbuild = optional("esbuild");

let state = seed >>> 0;
const random = () => {
  state = (state + 0x6d2b79f5) >>> 0;
  let t = state;
  t = Math.imul(t ^ (t >>> 15), t | 1);
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
const below = (n) => Math.floor(random() * n);
const pick = (items) => items[below(items.length)];
const chance = (p) => random() < p;

const directories = ["", "lib/", "lib/sub/", "dist/", "dist/esm/", "feature/"];
const stems = ["index", "a", "b", "a.min", "util"];
const extensions = [".js", ".js", ".mjs", ".cjs", ".json", ".d.ts", ".d.mts", ".d.cts", ".node", ".jsx"];
const conditions = [
  "import", "require", "node", "default", "types", "browser", "module", "module-sync",
  "node-addons", "production", "development", "react-server", "types@>=4.2",
];
const strange = [
  "lib/a.js", "../escape.js", "./lib/../a.js", "./node_modules/x.js", "./lib/%2e%2e/a.js", "/etc/x.js",
  "./lib//a.js", "./lib/%61.js", "./lib%2fa.js", "./lib", "", "./missing.js", "./Node_Modules/a.js",
];
const anyFile = () => "./" + pick(directories) + pick(stems) + pick(extensions);
const starTarget = () =>
  "./" + pick(directories) + pick(["*", "*.js", "*.mjs", "*.cjs", "*/index.js", "*/*.js", "sub/*.js", "*.d.ts"]);

const makeTarget = (star, folder, depth = 0) => {
  const roll = random();
  if (roll < 0.04) return null;
  if (roll < 0.06) return pick([false, 7, true]);
  if (roll < 0.12) return pick(strange);
  if (roll < 0.18) return Array.from({ length: below(4) }, () => makeTarget(star, folder, depth + 1));
  if (roll < 0.5 && depth < 3) {
    const object = {};
    for (let n = below(5); n > 0; n--) object[pick(conditions)] = makeTarget(star, folder, depth + 1);
    if (chance(0.01)) object["0"] = "./a.js";
    return object;
  }
  if (folder) return "./" + pick(directories);
  return star && chance(0.9) ? starTarget() : anyFile();
};

const makeExports = () => {
  const roll = random();
  if (roll < 0.15) return makeTarget(false, false);
  const object = {};
  if (chance(0.8)) object["."] = makeTarget(false, false);
  for (let n = below(5); n > 0; n--) {
    const key = pick([
      "./a", "./a.js", "./lib/a", "./feature", "./lib/*", "./*", "./*.js", "./lib/*.js", "./lib/sub/*",
      "./feature/*/x", "./lib/", "./dist/", "./a*", "./lib/a*.js", "./feature/", "./lib/*/a.js",
    ]);
    object[key] = makeTarget(key.includes("*"), key.endsWith("/"));
  }
  if (chance(0.02)) object["import"] = "./a.js";
  return object;
};

const makeManifest = (name) => {
  const manifest = { name, version: "1.0.0" };
  if (chance(0.5)) manifest.type = pick(["module", "commonjs"]);
  const entry = () => pick([anyFile, () => "lib", () => "./lib/", () => "lib/index", () => "dist/a", () => "missing"])();
  if (chance(0.6)) manifest.main = entry();
  if (chance(0.3)) manifest.module = entry();
  if (chance(0.3)) manifest[pick(["types", "typings"])] = pick([entry, () => "index.d.ts"])();
  if (chance(0.15)) {
    manifest.typesVersions = {
      [pick([">=4.2", "<4.0", "*", ">=3.1 <6"])]: {
        [pick(["*", "lib/*", "a"])]: [pick(["dist/*", "lib/*", "lib/sub/a.d.ts", "dist/esm/*"])],
      },
    };
  }
  if (chance(0.65)) manifest.exports = makeExports();
  return manifest;
};

const makeFiles = () => {
  const files = new Map();
  for (let n = 4 + below(22); n > 0; n--) {
    files.set(pick(directories) + pick(stems) + pick(extensions), "");
  }
  for (const directory of ["lib/", "dist/esm/", "feature/"]) {
    if (!chance(0.2)) continue;
    const nested = {};
    if (chance(0.6)) nested.type = pick(["module", "commonjs"]);
    if (chance(0.5)) nested.main = pick(["a.js", "./sub/a", "../a.js", "missing", "sub"]);
    if (chance(0.3)) nested.types = pick(["a.d.ts", "./sub/a.d.ts"]);
    files.set(directory + "package.json", JSON.stringify(nested));
  }
  return files;
};

const specifiersFor = (files) => {
  const names = new Set([".", "./package.json", "./a", "./a.js", "./lib", "./lib/a", "./lib/sub", "./feature", "./feature/a/x", "./nope", "./lib/sub/a.js", "./ab"]);
  for (const file of files.keys()) {
    if (/\.d\.[mc]?ts$/.test(file)) names.add("./" + file.replace(/\.d\.[mc]?ts$/, ""));
    else {
      names.add("./" + file);
      names.add("./" + file.replace(/\.[^./]+$/, ""));
    }
  }
  return [...names];
};

const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "exports-parity-")));
process.on("exit", () => fs.rmSync(root, { recursive: true, force: true }));
fs.writeFileSync(path.join(root, "package.json"), "{}");
fs.writeFileSync(path.join(root, "probe.mjs"), "export const locate = (s) => import.meta.resolve(s);\n");
fs.writeFileSync(path.join(root, "use.mts"), "");
const { locate } = await import(pathToFileURL(path.join(root, "probe.mjs")).href);
const requireHere = createRequire(path.join(root, "probe.cjs"));

const failureCodes = {
  NotExported: "ERR_PACKAGE_PATH_NOT_EXPORTED",
  InvalidTarget: "ERR_INVALID_PACKAGE_TARGET",
  InvalidConfig: "ERR_INVALID_PACKAGE_CONFIG",
  InvalidSpecifier: "ERR_INVALID_MODULE_SPECIFIER",
};

const relativeTo = (home, file) => "./" + path.relative(home, file).split(path.sep).join("/");
const isFile = (file) => fs.statSync(file, { throwIfNoEntry: false })?.isFile() === true;

const viaNode = (mode) => (request, home) => {
  try {
    const file = mode === "import" ? fileURLToPath(locate(request)) : requireHere.resolve(request);
    return isFile(file) ? relativeTo(home, file) : "missing";
  } catch (error) {
    return Object.values(failureCodes).includes(error.code) ? error.code : "missing";
  }
};

const viaTypeScript = (settings, resolutionMode) => (request, home) => {
  const found = ts.resolveModuleName(
    request, path.join(root, "use.mts"), { ...settings, resolveJsonModule: true }, ts.sys, undefined, undefined, resolutionMode,
  ).resolvedModule;
  if (!found || /^\.([mc]?jsx?)$/.test(found.extension)) return "missing";
  return relativeTo(home, found.resolvedFileName);
};

// esbuild resolves inside a running build, so one build per profile stays open for the
// whole run and hands out its resolver.
const openBuilds = [];
const viaEsbuild = async (profile) => {
  let handOver;
  const ready = new Promise((settle) => (handOver = settle));
  let finish;
  const finished = new Promise((settle) => (finish = settle));
  const build = esbuild.build({
    stdin: { contents: "", resolveDir: root },
    write: false,
    bundle: true,
    logLevel: "silent",
    platform: "neutral",
    conditions: profile.conditions.filter((name) => name !== "import"),
    mainFields: profile.mainFields,
    resolveExtensions: [".js", ".json", ".mjs", ".wasm"],
    plugins: [{
      name: "hand-over",
      setup(api) {
        api.onLoad({ filter: /.*/ }, () => ({ contents: "" }));
        api.onStart(async () => {
          handOver(api);
          await finished;
        });
      },
    }],
  });
  openBuilds.push(async () => {
    finish();
    await build;
  });
  const api = await ready;
  return async (request, home) => {
    const found = await api.resolve(request, { resolveDir: root, kind: "import-statement" });
    return found.errors.length > 0 || found.path === "" ? "missing" : relativeTo(home, found.path);
  };
};

const profileNamed = (name) => builtInProfiles.find((profile) => profile.name === name);
const contests = [
  { profile: "node-import", reference: viaNode("import"), codes: true },
  { profile: "node-require", reference: viaNode("require"), codes: true },
];
if (ts?.resolveModuleName) {
  const next = { module: ts.ModuleKind.Node16, moduleResolution: ts.ModuleResolutionKind.Node16 };
  const bundler = { module: ts.ModuleKind.ESNext, moduleResolution: ts.ModuleResolutionKind.Bundler };
  contests.push(
    { profile: "ts-node-import", reference: viaTypeScript(next, ts.ModuleKind.ESNext) },
    { profile: "ts-node-require", reference: viaTypeScript(next, ts.ModuleKind.CommonJS) },
    { profile: "ts-bundler", reference: viaTypeScript(bundler, ts.ModuleKind.ESNext) },
  );
}
if (esbuild) {
  for (const name of ["bundler-browser", "react-server", "workerd"]) {
    contests.push({ profile: name, reference: await viaEsbuild(profileNamed(name)) });
  }
}

const describeModel = (result, codes) => {
  if (result instanceof Either.Right) return result.value0.file;
  const failure = result.value0;
  const kind = failure.constructor.name;
  if (codes && failureCodes[kind]) return failureCodes[kind];
  return "missing";
};

process.removeAllListeners("warning");
process.on("warning", () => {});

const tally = Object.fromEntries(contests.map(({ profile }) => [profile, { checked: 0, resolved: 0, differed: 0 }]));
const samples = [];
for (let index = 0; index < packageCount; index++) {
  const name = `fuzz-${index}`;
  const home = path.join(root, "node_modules", name);
  const files = makeFiles();
  const manifest = JSON.stringify(makeManifest(name));
  files.set("package.json", manifest);
  for (const [file, text] of files) {
    fs.mkdirSync(path.dirname(path.join(home, file)), { recursive: true });
    fs.writeFileSync(path.join(home, file), text);
  }
  const entries = [...files].map(([file, text]) => ({
    path: "./" + file,
    text: file.endsWith("package.json") ? Maybe.Just.create(text) : Maybe.Nothing.value,
  }));
  const tree = buildTree(name)(entries).value0;
  for (const specifier of specifiersFor(files)) {
    const request = name + specifier.slice(1);
    for (const { profile, reference, codes } of contests) {
      const expected = await reference(request, home);
      const actual = describeModel(resolve(tree)(profileNamed(profile))(specifier), codes);
      const row = tally[profile];
      row.checked++;
      if (expected.startsWith("./")) row.resolved++;
      if (expected !== actual) {
        row.differed++;
        if (samples.filter((s) => s.profile === profile).length < 4) {
          samples.push({ profile, specifier, expected, actual, manifest, files: [...files.keys()].join(" ") });
        }
      }
    }
  }
}

for (const close of openBuilds) await close();

console.log(`node ${process.version}, typescript ${ts?.version ?? "not found"}, esbuild ${esbuild?.version ?? "not found"}`);
console.log(`${packageCount} random packages, seed ${seed}`);
for (const [profile, row] of Object.entries(tally)) {
  console.log(`${profile.padEnd(16)} ${row.checked} lookups, ${row.resolved} resolved, ${row.differed} differences`);
}
for (const sample of samples) console.log(JSON.stringify(sample));
process.exitCode = samples.length > 0 ? 1 : 0;
