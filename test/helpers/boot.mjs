// One boot of the plugin for restart.test.js: `node boot.mjs <plugin copy>`. The real channel.js, monitor, stores,
// producer and consumer of that copy run; openclaw is stubbed, and Twist is the test's fake at $FAKE_TWIST.
// Each turn openclaw would run is posted there as `turn/<message id>`; the fake's answer says what the turn does.
import { cpSync } from "node:fs";
import module from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const [COPY] = process.argv.slice(2);
if (!COPY) process.exit(0); // `node --test` runs every file under test/, this one too
const { FAKE_TWIST } = process.env;
const realFetch = globalThis.fetch;
globalThis.fetch = (url, init) => {
  const u = new URL(url);
  if (u.hostname !== "api.twist.com") throw new Error(`fetch to ${u.hostname} refused`);
  return realFetch(`${FAKE_TWIST}${u.pathname}${u.search}`, init);
};

// The webhook is off here (no token), but webhook-route.js builds its limiters as it loads.
const named = (...names) => names.map((n) => `export const ${n} = () => ({});`).join("\n");
const STUBS = {
  "openclaw/plugin-sdk/channel-core": "export const createChatChannelPlugin = (o) => o;",
  "openclaw/plugin-sdk/extension-shared": "export const resolveLoggerBackedRuntime = (runtime) => runtime;",
  "openclaw/plugin-sdk/channel-outbound": "export const createAccountStatusSink = () => () => {};",
  "openclaw/plugin-sdk/channel-config-helpers": "export const createTopLevelChannelConfigAdapter = (o) => o;",
  "openclaw/plugin-sdk/runtime-store": `export const createPluginRuntimeStore = () => {
    let rt; return { setRuntime: (r) => { rt = r; }, getRuntime: () => rt, clearRuntime: () => { rt = null; } }; };`,
  "openclaw/plugin-sdk/channel-ingress-runtime": `export const defineStableChannelIngressIdentity = (x) => x;
    export const createChannelIngressResolver = () => ({ message: async () => ({ ingress: { admission: "dispatch" }, commandAccess: { authorized: false } }) });`,
  "openclaw/plugin-sdk/channel-inbound": "export const createChannelInboundEnvelopeBuilderAsync = async () => ({ body }) => body;",
  "openclaw/plugin-sdk/security-runtime": named("safeEqualSecret"),
  "openclaw/plugin-sdk/webhook-ingress": named(
    "WEBHOOK_ANOMALY_COUNTER_DEFAULTS", "WEBHOOK_IN_FLIGHT_DEFAULTS", "WEBHOOK_RATE_LIMIT_DEFAULTS", "applyBasicWebhookRequestGuards",
    "createFixedWindowRateLimiter", "createWebhookAnomalyTracker", "createWebhookInFlightLimiter", "readJsonWebhookBodyOrReject",
    "registerWebhookTargetWithPluginRoute", "resolveRequestClientIp", "resolveWebhookTargetWithAuthOrRejectSync", "withResolvedWebhookRequestPipeline",
  ),
};
module.registerHooks({
  resolve(spec, ctx, next) {
    if (spec in STUBS) return { url: `stub:${spec}`, shortCircuit: true };
    if (spec.startsWith("openclaw/")) throw new Error(`unstubbed openclaw specifier: ${spec}`);
    return next(spec, ctx);
  },
  load: (url, ctx, next) => (url.startsWith("stub:") ? { format: "module", source: STUBS[url.slice(5)], shortCircuit: true } : next(url, ctx)),
});

/** As openclaw 2026.10.35 does it: it remembers each message id for the life of the process, and refuses one it
 *  remembers with no word. A restart inside the process (`cutOff`) ends every turn with nothing. It forgets the id of a
 *  turn so ended only if the plugin asked to hear of its claim (`turnAdoptionLifecycle`) and there was none yet. */
const remembered = new Set();
let cutOff = new AbortController();
async function dispatchReply({ ctxPayload, delivery, turnAdoptionLifecycle: lifecycle }) {
  const id = ctxPayload.MessageSid;
  if (remembered.has(id)) return void console.log(`info openclaw refuses ${id}: duplicate`);
  remembered.add(id);
  const { signal } = cutOff;
  const ask = (what) => realFetch(`${FAKE_TWIST}/${what}/${id}`, { method: "POST", signal }).then((res) => res.text());
  let claimed = false;
  let text;
  try {
    await ask("claim");
    claimed = true;
    await lifecycle?.onAdopted();
    text = await ask("turn");
  } catch (err) {
    if (!signal.aborted) throw err;
    if (lifecycle && !claimed) remembered.delete(id);
    return;
  }
  await delivery.deliver({ text });
}
const runtime = {
  logging: { getChildLogger: () => ({}) },
  config: { current: () => null },
  channel: {
    routing: { resolveAgentRoute: () => ({ agentId: "main", sessionKey: "s", accountId: "default" }) },
    session: { resolveStorePath: () => "/nonexistent", recordInboundSession: () => {} },
    reply: { finalizeInboundContext: (c) => c, dispatchReplyWithBufferedBlockDispatcher: () => {} },
    inbound: { dispatchReply },
  },
};
async function load(copy) {
  const src = (f) => import(pathToFileURL(join(copy, "src", f)).href);
  (await src("runtime.js")).setTwistRuntime(runtime);
  return (await src("channel.js")).twistPlugin;
}
let twistPlugin = await load(COPY);
const line = (level) => (m) => console.log(`${level} ${m}`);
/** One start of the channel; `tag` marks its error lines. */
function start(tag) {
  const stop = new AbortController();
  void twistPlugin.base.gateway.startAccount({
    cfg: { channels: { twist: { token: "made-up", workspaceId: "11", botUserId: "22", pollIntervalMs: 100, defaultTo: "thread:900" } } },
    accountId: "default",
    abortSignal: stop.signal,
    log: { info: line("info"), error: line(tag) },
    runtime: { log: line("info"), error: line(tag) },
  });
  return stop;
}
let running = start("error");
// openclaw's hot reload: the channel stops and starts again in the same process.
process.on("SIGUSR2", () => {
  running.abort();
  running = start("error-after-reload");
  console.log("info reloaded");
});
// openclaw's own restart inside the process: it cuts its turns off, stops the channel, and loads the plugin again from
// a new copy.
let restarts = 0;
process.on("SIGHUP", async () => {
  cutOff.abort();
  cutOff = new AbortController();
  await new Promise((r) => setTimeout(r, 300)); // the channel's stop comes 0.2 to 0.4 s after the cut
  running.abort();
  const copy = `${COPY}-${++restarts}`;
  cpSync(COPY, copy, { recursive: true });
  twistPlugin = await load(copy);
  running = start("error");
  console.log("info restarted");
});
