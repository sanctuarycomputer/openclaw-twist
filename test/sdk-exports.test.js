// twist-plugin-515: every openclaw/plugin-sdk name the plugin imports must be exported by
// each OpenClaw version it runs on, or the plugin fails to load (OpenClaw 2026.12.6 dropped
// plugin-sdk/channel-lifecycle and runStoppablePassiveMonitor). The export maps and .d.ts
// names come from test/fixtures/plugin-sdk-exports.json, built from the npm packages
// (see its "about"); this test reads only that file and the plugin's source.
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { clauseNames, parseDtsValueExports, scanSdkImports } from "./helpers/sdk-exports.js";

const ROOT = fileURLToPath(new URL("..", import.meta.url));
const FIXTURE = JSON.parse(readFileSync(new URL("./fixtures/plugin-sdk-exports.json", import.meta.url), "utf8"));
const VERSIONS = ["2026.10.35", "2026.12.6"];

/** Every import the version can't satisfy, as "file: specifier#name (why)". */
function missing(imports, version) {
  const v = FIXTURE.versions[version];
  const out = [];
  for (const { file, specifier, key, names } of imports) {
    if (!v.exports.includes(key)) {
      out.push(`${file}: ${specifier} (subpath not in the exports map)`);
      continue;
    }
    if (!(key in v.names)) {
      out.push(`${file}: ${specifier} (no names recorded: rebuild the fixture)`);
      continue;
    }
    if (v.names[key] === null) {
      out.push(`${file}: ${specifier} (no .d.ts: names can't be checked)`);
      continue;
    }
    for (const name of names)
      if (name === "*" || !v.names[key].includes(name)) out.push(`${file}: ${specifier}#${name} (not exported)`);
  }
  return out;
}

test("515: the fixture holds every version checked, each with its exports map", () => {
  for (const v of VERSIONS) {
    assert.ok(FIXTURE.versions[v], `fixture has ${v}`);
    assert.ok(FIXTURE.versions[v].exports.includes("./plugin-sdk/channel-core"), `${v} exports channel-core`);
  }
});

test("515: the scan finds the plugin's SDK imports, in the entry files and src", () => {
  const imports = scanSdkImports(ROOT);
  const seen = imports.map((i) => `${i.file}:${i.key}`);
  assert.ok(seen.includes("index.js:./plugin-sdk/channel-core"), seen.join(", "));
  assert.ok(seen.includes("src/channel.js:./plugin-sdk/channel-core"), seen.join(", "));
  assert.ok(seen.includes("src/webhook-route.js:./plugin-sdk/security-runtime"), seen.join(", "));
  assert.ok(!seen.some((s) => s.startsWith("test/")), "tests are left out");
});

// 652: the oldest OpenClaw the plugin says it runs on is the oldest one its imports are checked against.
test("652: package.json asks for the oldest OpenClaw checked here, in all three places", () => {
  const { openclaw, peerDependencies } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url), "utf8"));
  const oldest = `>=${VERSIONS[0]}`;
  assert.deepEqual([openclaw.install.minHostVersion, openclaw.compat.pluginApi, peerDependencies.openclaw], [oldest, oldest, oldest]);
});

/** The plugin's own source files under `root`, and those of them that name a call openclaw is removing. */
function scanDeprecated(root) {
  // The root and every folder but these, so a new one is read too.
  const folders = readdirSync(root, { withFileTypes: true }).filter((d) => d.isDirectory() && !/^(?:\..*|node_modules|test|docs)$/.test(d.name));
  const files = [...readdirSync(root), ...folders.flatMap((d) => readdirSync(join(root, d.name), { recursive: true }).map((f) => `${d.name}/${f}`))].filter((f) => /\.[cm]?js$/.test(f));
  // \b: the awaited replacements, readSessionUpdatedAtAsync and createChannelInboundEnvelopeBuilderAsync, are allowed.
  const old = /resolveInboundRouteEnvelopeBuilder|readSessionUpdatedAt\b|plugin-sdk\/inbound-envelope|createChannelInboundEnvelopeBuilder\b|resolveChannelInboundRouteEnvelope/;
  return { files, named: files.filter((f) => old.test(readFileSync(join(root, f), "utf8"))).sort() };
}

test("652: the plugin names no deprecated inbound call, nor the subpath the first two come from", () => {
  const { files, named } = scanDeprecated(ROOT);
  for (const f of ["index.js", "setup-entry.js", "src/inbound.js"]) assert.ok(files.includes(f), f);
  assert.deepEqual(named, []);
});

test("701: the scan reports a file for each deprecated name, and none for the awaited replacements", () => {
  const dir = mkdtempSync(join(tmpdir(), "twist-701-scan-"));
  try {
    mkdirSync(join(dir, "src"));
    const write = (f, name, from = "channel-inbound") => writeFileSync(join(dir, f), `import { ${name} } from "openclaw/plugin-sdk/${from}";\n`);
    write("src/builder.js", "createChannelInboundEnvelopeBuilder");
    write("src/envelope.js", "resolveChannelInboundRouteEnvelope");
    write("src/runtime.js", "resolveInboundRouteEnvelopeBuilderWithRuntime");
    write("src/session.js", "readSessionUpdatedAt", "session-store-runtime");
    write("src/subpath.js", "anything", "inbound-envelope");
    write("src/awaited.js", "createChannelInboundEnvelopeBuilderAsync, readSessionUpdatedAtAsync");
    assert.deepEqual(scanDeprecated(dir).named, ["src/builder.js", "src/envelope.js", "src/runtime.js", "src/session.js", "src/subpath.js"]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

for (const version of VERSIONS)
  test(`515: every plugin-sdk name the plugin imports is exported by OpenClaw ${version}`, () => {
    assert.deepEqual(missing(scanSdkImports(ROOT), version), []);
  });

test("515: the check reports a subpath missing from the map, an unrecorded one, and a missing name", () => {
  const imports = [
    { file: "a.js", specifier: "openclaw/plugin-sdk/channel-lifecycle", key: "./plugin-sdk/channel-lifecycle", names: ["x"] },
    { file: "b.js", specifier: "openclaw/plugin-sdk/channel-core", key: "./plugin-sdk/channel-core", names: ["noSuchName"] },
    { file: "c.js", specifier: "openclaw/plugin-sdk/channel-core", key: "./plugin-sdk/channel-core", names: ["*"] },
    { file: "d.js", specifier: "openclaw/plugin-sdk/sandbox", key: "./plugin-sdk/sandbox", names: ["y"] },
  ];
  assert.deepEqual(missing(imports, "2026.12.6"), [
    "a.js: openclaw/plugin-sdk/channel-lifecycle (subpath not in the exports map)",
    "b.js: openclaw/plugin-sdk/channel-core#noSuchName (not exported)",
    "c.js: openclaw/plugin-sdk/channel-core#* (not exported)",
    "d.js: openclaw/plugin-sdk/sandbox (no names recorded: rebuild the fixture)",
  ]);
});

test("515: parseDtsValueExports keeps value names and drops type-only ones", () => {
  const src = [
    'import { a as b } from "../x.js";',
    "export { type T, f, g as h, type U as V };",
    "export type { W };",
    "export declare function run(): void;",
    "export declare const k: number;",
    "export declare class C {}",
    "export type Alias = string;",
    "export interface I {}",
  ].join("\n");
  assert.deepEqual(parseDtsValueExports(src), ["C", "f", "h", "k", "run"]);
});

test("515: parseDtsValueExports throws on an export form it doesn't know", () => {
  assert.throws(() => parseDtsValueExports('export * from "./x.js";'), /unknown export form/);
  assert.throws(() => parseDtsValueExports("export = foo;"), /unknown export form/);
});

test("515: clauseNames reads named, renamed, default and namespace imports", () => {
  assert.deepEqual(clauseNames("{ a, b as c }"), ["a", "b"]);
  assert.deepEqual(clauseNames("d, { e }"), ["e", "default"]);
  assert.deepEqual(clauseNames("* as ns"), ["*"]);
});

test("515: the scan throws on an SDK reference it can't read as a static import", () => {
  const dir = mkdtempSync(join(tmpdir(), "twist-515-scan-"));
  try {
    mkdirSync(join(dir, "src"));
    writeFileSync(join(dir, "src/a.js"), 'import { x } from "openclaw/plugin-sdk/channel-core";\n');
    writeFileSync(join(dir, "src/b.js"), 'const m = await import("openclaw/plugin-sdk/channel-lifecycle");\n');
    assert.throws(() => scanSdkImports(dir), /src\/b\.js: 1 quoted openclaw\/ specifiers, 0 read as static imports/);
    writeFileSync(join(dir, "src/b.js"), 'const s = "open" + "claw/plugin-sdk/channel-lifecycle";\n');
    assert.throws(() => scanSdkImports(dir), /src\/b\.js: 1 quoted strings holding plugin-sdk, 0 read as static imports/);
    writeFileSync(join(dir, "src/b.js"), "const m = await import(name);\n");
    assert.throws(() => scanSdkImports(dir), /src\/b\.js: an import\(\) or require\(\) of something other than a relative or node: path/);
    writeFileSync(join(dir, "src/b.js"), '/** @type {typeof import("./a.js")} */\nexport const y = 1;\n');
    assert.deepEqual(scanSdkImports(dir), [
      { file: "src/a.js", specifier: "openclaw/plugin-sdk/channel-core", key: "./plugin-sdk/channel-core", names: ["x"] },
    ]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("515: the scan reads .js, .mjs and .cjs files, test and docs folders inside src, and leaves out only the top-level ones", () => {
  const dir = mkdtempSync(join(tmpdir(), "twist-515-scan-"));
  try {
    for (const d of ["src/test", "src/docs", "test", "docs"]) mkdirSync(join(dir, d), { recursive: true });
    for (const d of ["test", "docs"]) writeFileSync(join(dir, d, "x.js"), 'import { a } from "openclaw/plugin-sdk/channel-lifecycle";\n');
    writeFileSync(join(dir, "src/test/y.js"), 'import { b } from "openclaw/plugin-sdk/channel-lifecycle";\n');
    writeFileSync(join(dir, "src/docs/z.js"), 'import { c } from "openclaw/plugin-sdk/channel-lifecycle";\n');
    writeFileSync(join(dir, "src/m.mjs"), 'import { d } from "openclaw/plugin-sdk/channel-lifecycle";\n');
    writeFileSync(join(dir, "src/c.cjs"), 'export { e } from "openclaw/plugin-sdk/channel-lifecycle";\n');
    assert.deepEqual(
      scanSdkImports(dir).map((i) => i.file),
      ["src/c.cjs", "src/docs/z.js", "src/m.mjs", "src/test/y.js"],
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
