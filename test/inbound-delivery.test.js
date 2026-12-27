// The delivery object handleTwistInbound hands to openclaw's dispatchReply. openclaw emits
// message_sent on this path only when delivery.observeMessageSent is set; that event is how
// deliveries get counted. openclaw isn't installed here, so the four plugin-sdk modules
// inbound.js reaches are stubbed with an in-thread loader hook (node:module registerHooks,
// Node >=22.15); on older Node the file skips.
import test from "node:test";
import assert from "node:assert/strict";
import module from "node:module";
import { routingPeer } from "../src/routing.js";

const canHook = typeof module.registerHooks === "function";
const skip = canHook ? false : "needs node:module registerHooks (Node >=22.15)";

const STUBS = {
  "openclaw/plugin-sdk/channel-ingress-runtime": `
    export function createChannelIngressResolver() { throw new Error("stub: admission is passed in"); }
    export const defineStableChannelIngressIdentity = (x) => x;`,
  // The envelope builder is the test's to set, so the 652 cases can stand in for openclaw's own.
  "openclaw/plugin-sdk/channel-inbound": `
    export const createChannelInboundEnvelopeBuilderAsync = (p) => globalThis.builderOf652(p);`,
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

globalThis.builderOf652 = async () => ({ body }) => body;
const routing = { resolveAgentRoute: () => ({ agentId: "main", sessionKey: "agent:main:twist:direct:u1", accountId: "default" }) };
const session = { resolveStorePath: () => "/nonexistent", recordInboundSession: () => {} };

let inbound, runtimeStore;
if (canHook) {
  module.registerHooks({
    resolve(spec, ctx, next) {
      if (spec in STUBS) return { url: `stub:${spec}`, shortCircuit: true };
      // A new SDK import fails here, loudly, instead of resolving to nothing.
      if (spec.startsWith("openclaw/")) throw new Error(`unstubbed openclaw specifier: ${spec}`);
      return next(spec, ctx);
    },
    load(url, ctx, next) {
      if (url.startsWith("stub:")) return { format: "module", source: STUBS[url.slice(5)], shortCircuit: true };
      return next(url, ctx);
    },
  });
  inbound = await import("../src/inbound.js");
  runtimeStore = await import("../src/runtime.js");
}

// One admitted message, a DM unless `over` says otherwise, through handleTwistInbound; returns what dispatchReply received, what was
// posted to Twist, and what onDelivery heard.
async function runDm(over = {}, { cfg = { session: {} }, channel = {}, accountId = "default" } = {}) {
  let captured;
  const posts = [];
  const deliveries = [];
  runtimeStore.setTwistRuntime({
    channel: {
      reply: { finalizeInboundContext: (c) => c, dispatchReplyWithBufferedBlockDispatcher: () => {} },
      inbound: { dispatchReply: (p) => { captured = p; } },
      routing,
      session,
      ...channel,
    },
  });
  await inbound.handleTwistInbound({
    message: { kind: "conv", conversationId: 77, peerId: "u1", peerKind: "direct", isGroup: false, text: "hello", ...over },
    account: { accountId, botUserId: 1 },
    cfg,
    runtime: { log() {}, error() {} },
    client: { addConversationMessage: async (id, body) => { posts.push([id, body]); return { id: 1 }; } },
    verdict: { admit: true, commandAuthorized: false },
    onDelivery: (o) => deliveries.push(o),
  });
  return { captured, posts, deliveries };
}

test("the dispatchReply delivery sets observeMessageSent: true", { skip }, async () => {
  const { captured } = await runDm();
  assert.equal(captured.delivery.observeMessageSent, true);
});

for (const [version, text] of [
  ["2026.10.35", "⚠️ Agent couldn't generate a response. Please try again."],
  ["2026.10.35, after a tool", "⚠️ Agent couldn't generate a response. Note: some tool actions may have already been executed — please verify before retrying."],
  ["2026.12.17", "No answer was returned. Ask again if you still need one."],
  ["2026.12.17, after a tool", "No answer was returned. Ask again if you still need one. Note: some tool actions may have already been executed — please verify before retrying."],
])
  test(`693: openclaw ${version}'s no-answer text is not posted, and is heard as no answer`, { skip }, async () => {
    const { captured, posts, deliveries } = await runDm();
    await captured.delivery.deliver({ text, isError: true });
    assert.deepEqual([posts, deliveries], [[], [{ suppressed: "incomplete-turn" }]]);
  });

test("the delivery object gains only observeMessageSent", { skip }, async () => {
  // No onDelivered, preparePayload, durable or provider-send variant: those would change delivery.
  const { captured } = await runDm();
  assert.deepEqual(Object.keys(captured.delivery).sort(), ["deliver", "observeMessageSent", "onError"]);
});

test("a DM reply is still posted once, as written", { skip }, async () => {
  const { captured, posts, deliveries } = await runDm();
  await captured.delivery.deliver({ text: "hi there" });
  assert.deepEqual(posts, [[77, "hi there"]]);
  assert.deepEqual(deliveries, [{ delivered: true }]);
});

// twist-plugin-506: a message that is only files starts a turn; one with nothing does not.
const FILE_ONLY_2 = "[This message has no text, only 2 attached files (Twist conversation 77, message 501). Read the attachments as TOOLS.md says before answering.]";

test("506: a file-only DM (no text, 2 files) is dispatched with the fixed file-only body", { skip }, async () => {
  const { captured } = await runDm({ text: "", attachmentCount: 2, messageId: "501" });
  assert.ok(captured, "dispatchReply was called");
  const { Body, BodyForAgent, RawBody, CommandBody } = captured.ctxPayload;
  assert.deepEqual({ Body, BodyForAgent, RawBody, CommandBody }, { Body: FILE_ONLY_2, BodyForAgent: FILE_ONLY_2, RawBody: FILE_ONLY_2, CommandBody: FILE_ONLY_2 });
});

test("506: a file-only DM with one file gets the singular note", { skip }, async () => {
  const { captured } = await runDm({ text: "", attachmentCount: 1, messageId: "501" });
  assert.equal(
    captured?.ctxPayload.BodyForAgent,
    "[This message has no text, only 1 attached file (Twist conversation 77, message 501). Read the attachment as TOOLS.md says before answering.]",
  );
});

test("506: text that cleans to nothing but a file counts as file-only", { skip }, async () => {
  const { captured } = await runDm({ text: "  \n ", attachmentCount: 2, messageId: "501" });
  assert.equal(captured?.ctxPayload.BodyForAgent, FILE_ONLY_2);
});

test("506: a DM with no text and no file is not dispatched (missing count reads 0)", { skip }, async () => {
  assert.equal((await runDm({ text: "", attachmentCount: 0 })).captured, undefined);
  assert.equal((await runDm({ text: "" })).captured, undefined);
  // Only a positive whole number is a file count (spec-2 SQ3).
  for (const attachmentCount of ["2", -1, 1.5, true, null]) {
    assert.equal((await runDm({ text: "", attachmentCount })).captured, undefined, `attachmentCount ${JSON.stringify(attachmentCount)}`);
  }
});

test("506: a message with text and a file keeps its text as the body, unchanged", { skip }, async () => {
  const { captured } = await runDm({ text: "see attached", attachmentCount: 1 });
  assert.equal(captured.ctxPayload.BodyForAgent, "see attached");
});

// 652: one DM through the awaited envelope builder, with stand-ins for openclaw's answers. What is asked, and what the turn
// is handed, are as with resolveInboundRouteEnvelopeBuilderWithRuntime. The old handler and the new were also run side by side
// on OpenClaw 2026.10.35's own runtime (stacksbot: docs/devteam/project/tickets/bot-config-652-plugins-off-deprecated-inbound/tools/compare-envelope.sh).
test("652: a DM's route, session store and envelope are what the deprecated call built", { skip }, async (t) => {
  const plain = globalThis.builderOf652;
  t.after(() => { globalThis.builderOf652 = plain; });
  const cfg = { session: { store: "/stores/{agentId}/sessions.json", dmScope: "per-channel-peer" } };
  const route = { agentId: "helper", sessionKey: "agent:helper:twist:direct:dm:77", accountId: "work" };
  const asked = [];
  let prepared = false;
  globalThis.builderOf652 = async (p) => {
    asked.push(["envelope", p]);
    await new Promise((r) => setImmediate(r)); // openclaw reads its session store here
    prepared = true;
    return (input) => {
      asked.push(["format", input]);
      const { channel, from, timestamp, body } = input;
      return `[${channel} ${from} +5m ${new Date(timestamp).toISOString()}] ${body}`;
    };
  };
  const { captured } = await runDm({ kind: "dm", peerId: "dm:77", text: "hello", senderId: 1000003, senderName: "User A", timestamp: Date.UTC(2026, 11, 23, 15), transcript: [{ name: "User B", content: "before" }],
  }, {
    cfg,
    accountId: "second",
    channel: {
      routing: { resolveAgentRoute: (p) => { asked.push(["route", p]); return route; } },
      session: { ...session, resolveStorePath: (...p) => { asked.push(["store", ...p]); return "/stores/helper/sessions.json"; } },
    },
  });
  assert.ok(prepared, "the builder was awaited");
  const forAgent = "\nConversation so far:\nUser B: before\n\nNew message from User A:\nhello";
  assert.deepEqual(asked, [
    ["route", { cfg, channel: "twist", accountId: "second", peer: { kind: "direct", id: "dm:77" } }],
    ["store", "/stores/{agentId}/sessions.json", { agentId: "helper" }],
    ["envelope", { cfg, route }],
    // These four and no more: openclaw's formatter also takes a previousTimestamp and envelope options, which the old call never passed.
    ["format", { channel: "Twist", from: "User A", timestamp: Date.UTC(2026, 11, 23, 15), body: forAgent }],
  ]);
  // The config itself, not a copy with a part left out: openclaw routes by more than `session`.
  for (const [name, p] of asked) if (name === "route" || name === "envelope") assert.equal(p.cfg, cfg, `${name}: the config whole`);
  const { agentId, routeSessionKey, storePath, ctxPayload } = captured;
  assert.deepEqual({ agentId, routeSessionKey, storePath }, { agentId: "helper", routeSessionKey: "agent:helper:twist:direct:dm:77", storePath: "/stores/helper/sessions.json" });
  const { SessionKey, AccountId, Body, BodyForAgent, RawBody } = ctxPayload;
  assert.deepEqual({ SessionKey, AccountId, Body, BodyForAgent, RawBody }, {
    SessionKey: "agent:helper:twist:direct:dm:77", AccountId: "work",
    Body: `[Twist User A +5m 2026-12-23T15:00:00.000Z] ${forAgent}`, BodyForAgent: forAgent, RawBody: "hello",
  });
});

test("652: when openclaw can't read the session store the handler rejects, so the turn is retried, and nothing is dispatched", { skip }, async (t) => {
  const plain = globalThis.builderOf652;
  t.after(() => { globalThis.builderOf652 = plain; });
  globalThis.builderOf652 = async () => { throw new Error("session store unreadable"); };
  let dispatched = false;
  await assert.rejects(runDm({}, { channel: { inbound: { dispatchReply: () => { dispatched = true; } } } }), /session store unreadable/);
  assert.equal(dispatched, false);
});

test("691: a message asked again goes under its new id, and its text still names Twist's own", { skip }, async () => {
  const { captured } = await runDm({ text: "", attachmentCount: 1, messageId: "501", turnId: "501-retry-1" });
  assert.equal(captured.ctxPayload.MessageSid, "501-retry-1");
  assert.match(captured.ctxPayload.RawBody, /message 501\)/);
  const first = await runDm({ messageId: "501" });
  assert.equal(first.captured.ctxPayload.MessageSid, "501");
});

// openclaw keeps a session per peer, so a group asked for as a DM would land in the wrong one. Twist's two shared
// places, a group conversation and a thread, are both openclaw's kind "group"; the id tells them apart.
for (const [name, ids, id] of [
  ["group", { kind: "groupdm", conversationId: 88 }, "conv:88"],
  ["thread", { kind: "thread", conversationId: undefined, threadId: 99, groupId: 5 }, "thread:99"],
])
  test(`701: a ${name} message asks for the route of kind "group"`, { skip }, async () => {
    const asked = [];
    const { captured } = await runDm({ ...ids, ...routingPeer(ids) }, {
      channel: { routing: { resolveAgentRoute: (p) => { asked.push(p.peer); return routing.resolveAgentRoute(); } } },
    });
    assert.ok(captured, "the message was dispatched");
    assert.deepEqual(asked, [{ kind: "group", id }]);
  });
