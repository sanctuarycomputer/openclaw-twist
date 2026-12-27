// twist-plugin-515: the channel's gateway.startAccount, end to end with the monitor faked.
// openclaw isn't installed here, so channel.js loads under an in-thread loader hook (node:module
// registerHooks, Node >=22.15; on older Node the file skips). The SDK stubs export only names
// every OpenClaw version in the fixture exports (2026.10.35, 2026.12.6: sdk-exports.test.js);
// any other openclaw specifier throws. ./monitor.js and ./state.js are faked too: the monitor
// needs a live Twist account, and the cursor store would write the plugin's own .state folder.
import test from "node:test";
import assert from "node:assert/strict";
import module from "node:module";
import { FLAG_CASES } from "./helpers/flag-cases.js";

const canHook = typeof module.registerHooks === "function";
const skip = canHook ? false : "needs node:module registerHooks (Node >=22.15)";

const STUBS = {
  "openclaw/plugin-sdk/channel-core": `
    export const createChatChannelPlugin = (o) => o;`,
  "openclaw/plugin-sdk/extension-shared": `
    export const resolveLoggerBackedRuntime = (runtime, logger) => runtime ?? { fallbackFor: logger };`,
  "openclaw/plugin-sdk/channel-outbound": `
    export const createAccountStatusSink = (p) => (s) => { p.setStatus({ accountId: p.accountId, ...s }); };`,
  "openclaw/plugin-sdk/runtime-store": `
    export function createPluginRuntimeStore({ errorMessage }) {
      let rt = null;
      return {
        setRuntime: (r) => { rt = r; },
        getRuntime: () => { if (!rt) throw new Error(errorMessage); return rt; },
        clearRuntime: () => { rt = null; },
      };
    }`,
  "openclaw/plugin-sdk/channel-config-helpers": `
    export const createTopLevelChannelConfigAdapter = (o) => o;`,
};
const LOCAL = {
  "/src/monitor.js": `
    export async function monitorTwistProvider(opts) {
      const t = globalThis.__twist515;
      t.monitorCalls.push(opts);
      t.loadsAtMonitorStart.push(t.cursorLoads.length);
      return { stop: () => { t.stops++; } };
    }`,
  "/src/state.js": `
    export function createCursorStore(path, opts) {
      const t = globalThis.__twist515;
      t.cursorPaths.push(path);
      t.cursorOpts.push(opts);
      // load finishes a tick later, so a start that doesn't await it reaches the monitor first.
      const store = { load: async (now) => { await new Promise((r) => setImmediate(r)); t.cursorLoads.push(now); } };
      t.cursorStores.push(store);
      return store;
    }`,
};

let channel, config, runtime;
if (canHook) {
  module.registerHooks({
    resolve(spec, ctx, next) {
      if (spec in STUBS) return { url: `stub:${spec}`, shortCircuit: true };
      if (spec.startsWith("openclaw/")) throw new Error(`unstubbed openclaw specifier: ${spec}`);
      const r = next(spec, ctx);
      const local = Object.keys(LOCAL).find((s) => r.url.endsWith(s));
      return local ? { url: `stub:${local}`, shortCircuit: true } : r;
    },
    load(url, ctx, next) {
      if (url.startsWith("stub:")) {
        const key = url.slice(5);
        return { format: "module", source: STUBS[key] ?? LOCAL[key], shortCircuit: true };
      }
      return next(url, ctx);
    },
  });
  channel = await import("../src/channel.js");
  config = await import("../src/config.js");
  runtime = await import("../src/runtime.js");
}

const tick = () => new Promise((r) => setImmediate(r));

/** `p`, or a rejection naming `label` after `ms`: a wait that never ends fails here, not the whole run. */
function within(p, label, ms = 2000) {
  let timer;
  const limit = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label}: still pending after ${ms} ms`)), ms);
  });
  return Promise.race([p, limit]).finally(() => clearTimeout(timer));
}
const CFG = { channels: { twist: { token: "tok-515", workspaceId: "11", botUserId: "22" } } };

delete process.env.OPENCLAW_STATE_DIR; // the runner's own (a box has one) is not this file's

function setup() {
  globalThis.__twist515 = { monitorCalls: [], stops: 0, cursorPaths: [], cursorOpts: [], cursorLoads: [], cursorStores: [], loadsAtMonitorStart: [] };
  runtime.setTwistRuntime({ logging: { getChildLogger: (b) => ({ bindings: b }) } });
  return globalThis.__twist515;
}

function ctxFor(over = {}) {
  const ac = new AbortController();
  const statuses = [];
  const ctx = {
    cfg: CFG,
    accountId: "default",
    abortSignal: ac.signal,
    setStatus: (s) => statuses.push(s),
    log: { info: () => {} },
    ...over,
  };
  return { ctx, ac, statuses };
}

test("515: startAccount starts the monitor, wires account status, and stops it once on abort", { skip }, async () => {
  const t = setup();
  const { ctx, ac, statuses } = ctxFor();
  let done = false;
  const run = channel.twistPlugin.base.gateway.startAccount(ctx).then(() => {
    done = true;
  });
  await tick();
  assert.equal(t.monitorCalls.length, 1);
  const opts = t.monitorCalls[0];
  assert.equal(opts.accountId, "default");
  assert.equal(opts.config, CFG);
  assert.equal(opts.abortSignal, ctx.abortSignal);
  assert.deepEqual(opts.runtime, { fallbackFor: { bindings: { channel: "twist", accountId: "default" } } });
  assert.match(opts.queuePath, /[/\\]\.state[/\\]queue\.json$/);
  assert.match(opts.tracePath, /[/\\]\.state[/\\]webhook-trace\.jsonl$/);
  assert.match(t.cursorPaths[0], /[/\\]\.state[/\\]cursors\.json$/);
  assert.equal(opts.cursors, t.cursorStores[0], "the monitor gets the cursor store");
  assert.equal(t.cursorLoads.length, 1, "the cursors are loaded once before the monitor starts");
  assert.equal(typeof t.cursorLoads[0], "number");
  assert.deepEqual(t.loadsAtMonitorStart, [1], "the load finished before the monitor started");
  opts.statusSink({ running: true, lastStartAt: 5 });
  assert.deepEqual(statuses, [{ accountId: "default", running: true, lastStartAt: 5 }]);
  assert.equal(done, false, "pending while the monitor runs");
  assert.equal(t.stops, 0);
  ac.abort();
  await within(run, "the channel run after abort");
  assert.equal(t.stops, 1);
});

test("680: a relative OPENCLAW_STATE_DIR fails the channel's start, before the monitor", { skip }, async (t) => {
  const s = setup();
  process.env.OPENCLAW_STATE_DIR = "state";
  t.after(() => delete process.env.OPENCLAW_STATE_DIR);
  const { ctx } = ctxFor();
  await assert.rejects(within(channel.twistPlugin.base.gateway.startAccount(ctx), "the refused start"), /OPENCLAW_STATE_DIR is "state", which is not an absolute path/);
  assert.equal(s.monitorCalls.length, 0);
});

test("680: the cursor store's write failures go to the account's error log", { skip }, async () => {
  const t = setup();
  const errors = [];
  const { ctx, ac } = ctxFor({ log: { info: () => {}, error: (m) => errors.push(m) } });
  const run = channel.twistPlugin.base.gateway.startAccount(ctx);
  t.cursorOpts[0].logError("cannot save");
  assert.deepEqual(errors, ["[default] twist: cannot save"]);
  await tick();
  ac.abort();
  await within(run, "the channel run after abort");
});

test("515: with no setStatus the monitor gets no status sink", { skip }, async () => {
  const t = setup();
  const { ctx, ac } = ctxFor({ setStatus: undefined });
  const run = channel.twistPlugin.base.gateway.startAccount(ctx);
  await tick();
  assert.equal(t.monitorCalls[0].statusSink, undefined);
  ac.abort();
  await within(run, "the channel run after abort");
  assert.equal(t.stops, 1);
});

test("515: an unconfigured account is refused before the monitor starts", { skip }, async () => {
  const t = setup();
  const saved = {};
  for (const k of ["TWIST_TOKEN", "TWIST_WORKSPACE_ID", "TWIST_BOT_USER_ID"]) {
    saved[k] = process.env[k];
    delete process.env[k];
  }
  try {
    const { ctx } = ctxFor({ cfg: { channels: { twist: {} } } });
    await assert.rejects(
      within(channel.twistPlugin.base.gateway.startAccount(ctx), "the unconfigured start"),
      /Twist is not configured for "default"/,
    );
    assert.equal(t.monitorCalls.length, 0);
  } finally {
    for (const [k, v] of Object.entries(saved)) if (v !== undefined) process.env[k] = v;
  }
});

test("557: the resolved account's enabled follows channels.twist.enabled", { skip }, () => {
  for (const [section, on] of FLAG_CASES)
    assert.equal(config.resolveTwistAccount({ channels: { twist: section } }).enabled, on, JSON.stringify(section));
  assert.equal(config.resolveTwistAccount({}).enabled, true, "no channels at all");
  const off = { channels: { twist: { ...CFG.channels.twist, enabled: false } } };
  assert.equal(config.resolveTwistAccount(off).configured, true, "a channel turned off keeps its configured state");
});

test("701: another channel's enabled does not turn Twist on or off", { skip }, () => {
  for (const comms of [false, true])
    for (const [own, on] of [[{ enabled: true }, true], [{ enabled: false }, false], [{}, true]]) {
      const cfg = { channels: { "todoist-comms": { enabled: comms }, twist: { ...CFG.channels.twist, ...own } } };
      const account = config.resolveTwistAccount(cfg);
      const name = `Comms ${comms}, Twist ${own.enabled ?? "not set"}`;
      assert.equal(account.enabled, on, `account: ${name}`);
      assert.equal(channel.twistPlugin.base.config.isEnabled(account, cfg), on, `isEnabled: ${name}`); // openclaw passes both
    }
});

test("557: the plugin's config.isEnabled answers from the account", { skip }, () => {
  const { isEnabled } = channel.twistPlugin.base.config;
  assert.equal(typeof isEnabled, "function", "the plugin defines config.isEnabled");
  assert.equal(isEnabled({ enabled: false }), false);
  assert.equal(isEnabled({ enabled: true }), true);
  assert.equal(isEnabled({}), true, "an account with no enabled is on");
  for (const [section, on] of FLAG_CASES)
    assert.equal(isEnabled(config.resolveTwistAccount({ channels: { twist: section } })), on, JSON.stringify(section));
});

test("557: a channel turned off still answers as configured", { skip }, () => {
  const { isConfigured, hasConfiguredState } = channel.twistPlugin.base.config;
  const cfg = { channels: { twist: { ...CFG.channels.twist, enabled: false } } };
  assert.equal(isConfigured(config.resolveTwistAccount(cfg)), true, "isConfigured");
  assert.equal(hasConfiguredState({ cfg }), true, "hasConfiguredState");
});
