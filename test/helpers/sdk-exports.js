// twist-plugin-515: helpers for test/sdk-exports.test.js, which checks that every
// openclaw/plugin-sdk import the plugin makes is exported by each OpenClaw version in
// test/fixtures/plugin-sdk-exports.json. Both parsers fail closed: a form they don't know
// throws instead of being skipped, so the check can't pass by not seeing an import.
// (No tests in this file: under `node --test` it loads and reports nothing.)
import { readdirSync, readFileSync } from "node:fs";
import { join, relative } from "node:path";

const IDENT = /^[A-Za-z_$][\w$]*$/;

function splitList(body) {
  return body
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

/**
 * The value names a .d.ts file exports (type-only names left out: a JS import of one fails
 * at load time). Knows `export { a, type B, c as d } [from "…"]`, `export type { … }`,
 * `export declare function|const|let|var|class|abstract class|enum|namespace X`,
 * `export type X` and `export interface X`; any other `export` throws.
 * @param {string} src
 * @returns {string[]} sorted, unique
 */
export function parseDtsValueExports(src) {
  const names = new Set();
  const lines = src.split("\n");
  let offset = 0;
  for (const line of lines) {
    const at = offset;
    offset += line.length + 1;
    if (!/^export\b/.test(line)) continue;
    if (/^export\s+type\s*\{/.test(line)) continue;
    if (/^export\s*\{/.test(line)) {
      const m = /^export\s*\{([^}]*)\}/.exec(src.slice(at));
      if (!m) throw new Error(`unclosed export list: ${line.slice(0, 80)}`);
      for (const item of splitList(m[1])) {
        if (/^type\s/.test(item)) continue;
        const parts = item.split(/\s+as\s+/);
        const name = (parts[1] ?? parts[0]).trim();
        if (!IDENT.test(name)) throw new Error(`unreadable export name: ${item}`);
        names.add(name);
      }
      continue;
    }
    const decl = /^export\s+declare\s+(?:abstract\s+)?(?:async\s+)?(?:function\*?|const|let|var|class|enum|namespace)\s+([A-Za-z_$][\w$]*)/.exec(line);
    if (decl) {
      names.add(decl[1]);
      continue;
    }
    if (/^export\s+(?:declare\s+)?(?:type|interface)\s+[A-Za-z_$]/.test(line)) continue;
    throw new Error(`unknown export form: ${line.slice(0, 80)}`);
  }
  return [...names].sort();
}

const SDK = /^openclaw\/plugin-sdk(?:\/[a-z0-9-]+)?$/;

/** "openclaw/plugin-sdk/x" → "./plugin-sdk/x", the key in openclaw's package.json exports. */
export function exportKey(specifier) {
  return `./${specifier.slice("openclaw/".length)}`;
}

/**
 * The names one import or re-export clause takes: `{ a, b as c }` gives a and b, a default
 * binding gives "default", `* as ns` gives "*" (every name: the check refuses it).
 * @param {string} clause the text between `import`/`export` and `from`
 */
export function clauseNames(clause) {
  const c = clause.trim();
  const out = [];
  const brace = /\{([^}]*)\}/.exec(c);
  const rest = brace ? c.replace(brace[0], "") : c;
  if (brace)
    for (const item of splitList(brace[1])) {
      if (/^type\s/.test(item)) continue;
      const name = item.split(/\s+as\s+/)[0].trim();
      if (!IDENT.test(name) && name !== "default") throw new Error(`unreadable import name: ${item}`);
      out.push(name);
    }
  for (const part of splitList(rest)) {
    if (/^\*/.test(part)) out.push("*");
    else if (IDENT.test(part)) out.push("default");
    else throw new Error(`unreadable import clause: ${clause}`);
  }
  return out;
}

// Left out only at the plugin's top level: a `test` or `docs` folder inside src/ is still read.
const SKIP_TOP = new Set(["test", "node_modules", ".git", ".state", "docs"]);

function sourceFiles(dir, out = [], top = true) {
  for (const e of readdirSync(dir, { withFileTypes: true })) {
    if (e.isDirectory()) {
      if (e.name === "node_modules" || (top && SKIP_TOP.has(e.name))) continue;
      sourceFiles(join(dir, e.name), out, false);
    } else if (/\.(?:m|c)?js$/.test(e.name)) out.push(join(dir, e.name));
  }
  return out.sort();
}

/**
 * Every `openclaw/plugin-sdk` import and re-export in the plugin's own source (the top-level
 * test, docs, .state and .git folders and every node_modules left out). It throws, so no
 * reference goes unchecked, on: a quoted `openclaw/…` specifier that isn't a static
 * `import … from` / `export … from` (a side-effect import, a dynamic import(), a require); any
 * other string holding `plugin-sdk` (a specifier built by joining strings); and an `import(` or
 * `require(` whose argument isn't a quoted relative or `node:` path. A specifier computed
 * some other way (from a variable holding neither word) is beyond a source read.
 * @param {string} root the plugin's folder
 * @returns {{file: string, specifier: string, key: string, names: string[]}[]}
 */
export function scanSdkImports(root) {
  const found = [];
  for (const file of sourceFiles(root)) {
    const src = readFileSync(file, "utf8");
    const rel = relative(root, file);
    const stmt = /(?:^|[\n;])\s*(?:import|export)\s+([^;]*?)\s+from\s*["'](openclaw\/[^"']*)["']/g;
    let n = 0;
    for (const m of src.matchAll(stmt)) {
      const specifier = m[2];
      if (!SDK.test(specifier)) throw new Error(`${rel}: openclaw import outside plugin-sdk: ${specifier}`);
      found.push({ file: rel, specifier, key: exportKey(specifier), names: clauseNames(m[1].replace(/^type\s+/, "")) });
      n++;
    }
    const quoted = [...src.matchAll(/["'`]openclaw\//g)].length;
    if (quoted !== n) throw new Error(`${rel}: ${quoted} quoted openclaw/ specifiers, ${n} read as static imports`);
    const sdkText = [...src.matchAll(/["'`][^"'`\n]*plugin-sdk/g)].length;
    if (sdkText !== n) throw new Error(`${rel}: ${sdkText} quoted strings holding plugin-sdk, ${n} read as static imports`);
    for (const m of src.matchAll(/\b(?:import|require)\s*\(\s*([^)]{0,40})/g))
      if (!/^["'`](?:\.\.?\/|node:)/.test(m[1]))
        throw new Error(`${rel}: an import() or require() of something other than a relative or node: path: ${m[0].slice(0, 60)}`);
  }
  return found;
}
