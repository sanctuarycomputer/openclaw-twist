import test, { after } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createQueueStore } from "../src/queue.js";
import { createCursorStore } from "../src/state.js";
import { createProducer, MAX_PAGES_PER_POLL } from "../src/producer.js";
import { createBotSenders, ADA_BOT_USER_ID, MISS_REFRESH_MS } from "../src/bot-senders.js";
import { createMuteList } from "../src/mutes.js";
import { composeCycleSignal } from "../src/cycle.js";
import { TwistError } from "../src/twist-client.js";

// twist-plugin-399: every temp folder this file makes is removed after its tests, pass or fail.
const tempDirs = [];
const tempDir = (prefix) => {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
};
after(() => {
  const errors = [];
  for (const dir of tempDirs) {
    try {
      rmSync(dir, { recursive: true, force: true });
    } catch (err) {
      errors.push(err);
    }
  }
  if (errors.length) throw new AggregateError(errors, `twist-plugin-399: ${errors.length} temp folder(s) not removed`);
});

const BOT = 634870;
const NOW_MS = 1_785_900_000_000;
const FRESH_TS = 1_785_890_000; // seconds; poller "boot minus grace"

// Mirrors the real API's ordering contract: a bare {limit} call returns the NEWEST `limit`
// items (Twist defaults to order_by=desc); passing fromObjIndex returns the OLDEST `limit`
// items at/above that index (order_by=asc + from_obj_index).
function fakeClient(state) {
  const page = (id, all, opts = {}) => {
    const limit = opts.limit ?? 30;
    (state.fetches ??= []).push({ id, limit, fromObjIndex: opts.fromObjIndex ?? null });
    if (opts.fromObjIndex == null) return all.slice(-limit);
    return all.filter((it) => (it.obj_index ?? 0) >= opts.fromObjIndex).slice(0, limit);
  };
  return {
    getUnreadConversations: async () => ((state.unreadCalls ??= []).push("convs"), state.convs ?? []),
    getUnreadThreads: async () => ((state.unreadCalls ??= []).push("threads"), state.threads ?? []),
    getConversationMessages: async (id, opts) => page(id, state.convMsgs?.[id] ?? [], opts),
    getThreadComments: async (id, opts) => page(id, state.threadComments?.[id] ?? [], opts),
    getThread: async (id) => {
      (state.getThreadCalls ??= []).push(id);
      if (state.getThreadThrows) throw new Error("threads/getone exploded");
      return state.threadObjs?.[id];
    },
    markThreadRead: async (id, idx) => { (state.marked ??= []).push([id, idx]); },
    getWorkspaceUsers: async () => {
      (state.userCalls ??= []).push(1);
      if (state.usersThrow) throw new Error("workspaces/get_users exploded");
      return state.users ?? [];
    },
  };
}
async function build(state, { logs, fastAck, botSenders, mutes } = {}) {
  const dir = tempDir("twistp-");
  const queue = createQueueStore(join(dir, "queue.json"));
  const cursors = createCursorStore(join(dir, "cursors.json"));
  await queue.load(); await cursors.load();
  const producer = createProducer({ client: fakeClient(state), queue, cursors, botUserId: BOT, freshSinceTs: FRESH_TS, now: () => NOW_MS, log: (m) => logs?.push(m), fastAck, botSenders, mutes });
  return { queue, cursors, producer };
}
const MENTION = `[Bot](twist-mention://${BOT}) ping`;
// Ascending run of messages, all fresh and all from a human.
const msgRun = (from, to) =>
  Array.from({ length: to - from + 1 }, (_, i) => ({
    id: 1000 + from + i, obj_index: from + i, creator: 427360, posted_ts: FRESH_TS + from + i, content: `m${from + i}`,
  }));

test("enqueues fresh conversation messages incl. obj_index 0; excludes self; advances cursor", async () => {
  const { queue, cursors, producer } = await build({
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [
      { id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS + 100, content: "hey bot" },
      { id: 502, obj_index: 1, creator: BOT, posted_ts: FRESH_TS + 101, content: "self" },
    ] },
  });
  await producer.pollOnce();
  assert.equal(queue.has("conv-msg:501"), true);
  assert.equal(queue.has("conv-msg:502"), false);
  assert.equal(queue.get("conv-msg:501").firstSightBacklog, false);
  assert.equal(cursors.getCursor("conversations", 9), 1); // advanced past self post too
});

test("first-sight backlog items are enqueued flagged, not dropped", async () => {
  const { queue, producer } = await build({
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [{ id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS - 5000, content: "old" }] },
  });
  await producer.pollOnce();
  assert.equal(queue.get("conv-msg:501").firstSightBacklog, true);
});

test("thread sweep enqueues comments AND synthesizes the opening post on first sight", async () => {
  const { queue, producer } = await build({
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "Budget?", content: "[Bot](twist-mention://634870) thoughts?", creator: 427360, posted_ts: FRESH_TS + 50 } },
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping" }] },
  });
  await producer.pollOnce();
  assert.equal(queue.has("thread-post:7"), true);
  assert.equal(queue.has("thread-comment:88"), true);
  assert.equal(queue.get("thread-post:7").peerId, "thread:7");
});

// The reply must notify who the TRIGGER notified (see replyAudience), which means the
// recipient list has to survive the queue — the agent turn runs long after the poll that
// read the comment, and nothing refetches it.
test("queued items carry the recipient list Twist reported for the comment and the opening post", async () => {
  const { queue, producer } = await build({
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "Budget?", content: "[Bot](twist-mention://634870) thoughts?", creator: 427360, posted_ts: FRESH_TS + 50, recipients: [634870, 552266] } },
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping", recipients: [634870] }] },
  });
  await producer.pollOnce();
  assert.deepEqual(queue.get("thread-comment:88").recipients, [634870]);
  assert.deepEqual(queue.get("thread-post:7").recipients, [634870, 552266]);
});

// An empty `recipients` alongside a group is how Twist records a default-audience comment,
// so the groups are half of the audience — without them replyAudience cannot tell that
// shape apart from one addressed to named users alone.
test("queued items carry the groups Twist notified, not just the named users", async () => {
  const { queue, producer } = await build({
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping", recipients: [], groups: [1] }] },
  });
  await producer.pollOnce();
  assert.deepEqual(queue.get("thread-comment:88").groups, [1]);
});

// The queue is a record of what Twist said, not an interpretation of it: EVERYONE is
// stored verbatim so replyAudience stays the single place that decides what a recipient
// list means.
test("a recipients value of EVERYONE is queued verbatim, not flattened away", async () => {
  const { queue, producer } = await build({
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping", recipients: "EVERYONE" }] },
  });
  await producer.pollOnce();
  assert.equal(queue.get("thread-comment:88").recipients, "EVERYONE");
});

test("an item Twist gave no recipients for carries null, not a fabricated list", async () => {
  const { queue, producer } = await build({
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [{ id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS + 100, content: "hey bot" }] },
  });
  await producer.pollOnce();
  assert.equal(queue.get("conv-msg:501").recipients, null);
});

test("second poll is a no-op (idempotent), cursor bounds refetch", async () => {
  const state = {
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [{ id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS + 100, content: "hey" }] },
  };
  const { queue, producer } = await build(state);
  await producer.pollOnce();
  await producer.pollOnce();
  assert.equal(queue.itemsInState("queued").length, 1);
});

// A burst larger than one fetch window used to be lost forever: the newest-N fetch never
// saw the older items, but the cursor jumped past them anyway. The producer now pages
// FORWARD from the cursor, so the cursor only crosses items it actually enqueued.
test("burst above the cursor is paged forward, not truncated to the newest window", async () => {
  const state = { convs: [{ conversation_id: 9 }], convMsgs: { 9: msgRun(1, 75) } };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("conversations", 9, 30); // not first sight: swept up to obj_index 30

  await producer.pollOnce();

  const enqueued = queue.itemsInState("queued");
  assert.equal(enqueued.length, 45); // 31..75 — all of them, not just the newest 30
  assert.deepEqual(enqueued.map((i) => i.objIndex).sort((a, b) => a - b), msgRun(31, 75).map((m) => m.obj_index));
  assert.equal(cursors.getCursor("conversations", 9), 75);
  // every fetch was an ascending page anchored at the live cursor + 1
  assert.deepEqual(state.fetches.map((f) => f.fromObjIndex), [31, 61]);
});

test("pagination stops at MAX_PAGES_PER_POLL and the next poll resumes exactly where it stopped", async () => {
  const total = 30 * MAX_PAGES_PER_POLL + 10; // one poll's worth of pages, plus a remainder
  const state = { convs: [{ conversation_id: 9 }], convMsgs: { 9: msgRun(1, total) } };
  const logs = [];
  const { queue, cursors, producer } = await build(state, { logs });
  await cursors.setCursor("conversations", 9, 0);

  await producer.pollOnce();
  assert.equal(queue.itemsInState("queued").length, 30 * MAX_PAGES_PER_POLL);
  assert.equal(cursors.getCursor("conversations", 9), 30 * MAX_PAGES_PER_POLL); // only over what was fetched
  assert.match(logs.join("\n"), /page cap/);

  await producer.pollOnce();
  assert.equal(queue.itemsInState("queued").length, total); // remainder picked up, nothing skipped
  assert.equal(cursors.getCursor("conversations", 9), total);
});

test("first sight still baselines on the newest window (backlog flags intact)", async () => {
  const old = msgRun(1, 20).map((m) => ({ ...m, posted_ts: FRESH_TS - 9000 })); // pre-boot backlog
  const state = { convs: [{ conversation_id: 9 }], convMsgs: { 9: [...old, ...msgRun(21, 40)] } };
  const { queue, cursors, producer } = await build(state);

  await producer.pollOnce();

  assert.deepEqual(state.fetches.map((f) => f.fromObjIndex), [null]); // desc window, no pagination
  assert.equal(queue.itemsInState("queued").length, 30);             // newest window only
  assert.equal(queue.has("conv-msg:1011"), true);                    // obj_index 11 (oldest of the window)
  assert.equal(queue.get("conv-msg:1011").firstSightBacklog, true);  // posted before the grace window
  assert.equal(queue.get("conv-msg:1040").firstSightBacklog, false); // fresh
  assert.equal(cursors.getCursor("conversations", 9), 40);
});

// The ⏳ used to be added when the CONSUMER claimed an item, which is queue-depth dependent:
// a mention behind 15 unprocessed comments waited 15 ticks for any sign of life. The ack is
// now fired at ingestion — but only ever AFTER the batch is durably persisted.
test("fast-ack fires once per newly-enqueued item, after it is persisted", async () => {
  const acked = [];
  const state = {
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: MENTION }] },
  };
  const { producer, queue } = await build(state, { fastAck: async (item) => { acked.push([item.id, queue.has(item.id)]); } });
  await producer.pollOnce();
  assert.deepEqual(acked, [["thread-comment:88", true]]); // durable before acknowledged
});

test("fast-ack is never fired for first-sight backlog items", async () => {
  const acked = [];
  const { queue, producer } = await build({
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [
      { id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS - 5000, content: MENTION },
      { id: 502, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 10, content: MENTION },
    ] },
  }, { fastAck: async (item) => { acked.push(item.id); } });
  await producer.pollOnce();
  assert.equal(queue.get("conv-msg:501").firstSightBacklog, true);
  assert.deepEqual(acked, ["conv-msg:502"]); // the backlog mention is enqueued, never acknowledged
});

// The ack is cosmetic; ingestion is not. A reaction API blip must not cost a message.
test("a rejecting fast-ack is logged and never derails the sweep", async () => {
  const logs = [];
  const { queue, cursors, producer } = await build(
    { convs: [{ conversation_id: 9 }], convMsgs: { 9: msgRun(1, 3) } },
    { logs, fastAck: async (item) => { throw new Error(`reactions down for ${item.id}`); } },
  );
  await producer.pollOnce();
  assert.equal(queue.itemsInState("queued").length, 3);   // every item still enqueued
  assert.equal(cursors.getCursor("conversations", 9), 3); // sweep ran to completion
  assert.equal(logs.filter((m) => m.includes("fast-ack failed")).length, 3);
});

test("re-seen items are not re-acked (at most one ack per item, ever)", async () => {
  const acked = [];
  const state = { convs: [{ conversation_id: 9 }], convMsgs: { 9: msgRun(1, 2) } };
  const { cursors, producer } = await build(state, { fastAck: async (item) => { acked.push(item.id); } });
  await producer.pollOnce();
  assert.deepEqual(acked, ["conv-msg:1001", "conv-msg:1002"]);
  // Rewind the cursor so the SAME messages are refetched and re-offered to the queue: the
  // enqueue is a no-op (dedup by id) and so is the ack.
  await cursors.setCursor("conversations", 9, 0);
  await producer.pollOnce();
  assert.deepEqual(acked, ["conv-msg:1001", "conv-msg:1002"]);
});

test("first-sight thread with no comments does not mark as read", async () => {
  const state = {
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "Empty thread", content: "No comments yet", creator: 427360, posted_ts: FRESH_TS + 50 } },
    threadComments: { 7: [] },
  };
  const { queue, producer } = await build(state);
  await producer.pollOnce();
  assert.equal(state.marked, undefined);
  assert.equal(queue.has("thread-post:7"), true);
});

// ---------------------------------------------------------------- sweepContainer
//
// The targeted entry point webhook hints funnel into. Its whole job is to reuse the poll
// path's per-container internals verbatim, so these tests mostly assert SAMENESS: the
// cursor, dedup, fast-ack and mark-read behaviour must be indistinguishable from pollOnce.

test("sweepContainer(conversation) sweeps a TRACKED conversation without touching the unread lists", async () => {
  const state = {
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [{ id: 501, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 100, content: "hey bot" }] },
  };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("conversations", 9, 0); // the poll already tracks this conversation

  const outcome = await producer.sweepContainer({ kind: "conversation", id: 9 });

  assert.deepEqual(outcome, { swept: true });
  assert.equal(queue.has("conv-msg:501"), true);
  assert.equal(queue.get("conv-msg:501").peerId, "conv:9");
  assert.equal(cursors.getCursor("conversations", 9), 1);
  assert.equal(state.unreadCalls, undefined, "a targeted sweep must not fetch the unread lists");
});

// Conversations are gated for a different reason than threads: pollOnce only ever sweeps
// conversations off the UNREAD list, so an ungated hint would let whoever holds the URL
// token name ANY conversation id and have the bot fetch it — an authenticated enumeration
// primitive. Gating on "already tracked" removes it.
test("sweepContainer(conversation) does NOT sweep an untracked conversation — no enumeration primitive", async () => {
  const state = {
    convMsgs: { 9: msgRun(1, 5) },
  };
  const { queue, cursors, producer } = await build(state);
  assert.equal(cursors.isFirstSight("conversations", 9), true, "precondition: never tracked");

  const outcome = await producer.sweepContainer({ kind: "conversation", id: 9 });

  assert.deepEqual(outcome, { swept: false, reason: "untracked-conversation" });
  assert.equal(queue.itemsInState("queued").length, 0, "nothing durable was created");
  assert.equal(state.fetches, undefined, "the conversation was never fetched — nothing is learned about it");
  assert.equal(cursors.isFirstSight("conversations", 9), true, "and it is still untracked");
});

test("sweepContainer gate is per-container: a tracked conversation sweeps while an untracked one degrades", async () => {
  const state = { convMsgs: { 9: msgRun(1, 2), 10: msgRun(1, 2) } };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("conversations", 9, 0);

  assert.deepEqual(await producer.sweepContainer({ kind: "conversation", id: 9 }), { swept: true });
  assert.deepEqual(await producer.sweepContainer({ kind: "conversation", id: 10 }), {
    swept: false,
    reason: "untracked-conversation",
  });
  assert.deepEqual(
    queue.itemsInState("queued").map((i) => i.conversationId),
    [9, 9],
  );
});

// The gate that keeps the webhook purely ACCELERATIVE. pollOnce filters unread threads to
// direct_mention before sweeping, so a thread the bot was never mentioned in is never
// first-sighted. A hint names whatever container the upstream integration is installed on,
// so without this gate a workspace-wide integration would first-sight every chattered-in
// thread and turn all of it into durable queue rows (with 30-day tombstones).
test("sweepContainer(thread) does NOT sweep an untracked thread — it asks for a full poll instead", async () => {
  const state = {
    threadObjs: { 7: { id: 7, channel_id: 3, content: "opening", creator: 427360, posted_ts: FRESH_TS + 50 } },
    threadComments: { 7: msgRun(1, 5) },
  };
  const { queue, cursors, producer } = await build(state);
  assert.equal(cursors.isFirstSight("threads", 7), true, "precondition: never tracked");

  const outcome = await producer.sweepContainer({ kind: "thread", id: 7 });

  assert.deepEqual(outcome, { swept: false, reason: "untracked-thread" });
  assert.equal(queue.itemsInState("queued").length, 0, "nothing durable was created");
  assert.equal(queue.has("thread-post:7"), false);
  assert.equal(state.fetches, undefined, "no comments were even fetched");
  assert.equal(state.getThreadCalls, undefined, "no metadata call either");
  assert.equal(cursors.isFirstSight("threads", 7), true, "and the thread is still untracked");
});

test("sweepContainer(thread) sweeps a TRACKED thread (a cursor exists), resolving channel_id from the API", async () => {
  const state = {
    threadObjs: { 7: { id: 7, channel_id: 3, title: "Budget?" } },
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping" }] },
  };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("threads", 7, 0); // the poll already tracks this thread

  const outcome = await producer.sweepContainer({ kind: "thread", id: 7 });

  assert.deepEqual(outcome, { swept: true });
  assert.equal(queue.get("thread-comment:88").channelId, 3);
  assert.ok(state.getThreadCalls.includes(7), "channel_id came from an authenticated threads/getone");
  assert.deepEqual(state.marked, [[7, 1]], "mark-read still runs");
});

test("sweepContainer(thread) gate is per-thread: a tracked thread sweeps while an untracked one degrades", async () => {
  const state = {
    threadObjs: { 7: { id: 7, channel_id: 3 }, 8: { id: 8, channel_id: 3 } },
    threadComments: { 7: msgRun(1, 2), 8: msgRun(1, 2) },
  };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("threads", 7, 0);

  assert.deepEqual(await producer.sweepContainer({ kind: "thread", id: 7 }), { swept: true });
  assert.deepEqual(await producer.sweepContainer({ kind: "thread", id: 8 }), {
    swept: false,
    reason: "untracked-thread",
  });
  assert.deepEqual(
    queue.itemsInState("queued").map((i) => i.threadId),
    [7, 7],
  );
});

// Hints arrive as strings; the poll path treats Twist ids as numbers (markThreadRead POSTs
// them). The coercion happens once, at this boundary.
test("sweepContainer coerces a string id to a number at the boundary", async () => {
  const state = {
    convMsgs: { 9: [{ id: 501, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 100, content: "hey" }] },
    threadObjs: { 7: { id: 7, channel_id: 3 } },
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: "ping" }] },
  };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("conversations", 9, 0);
  await cursors.setCursor("threads", 7, 0);

  await producer.sweepContainer({ kind: "conversation", id: "9" });
  await producer.sweepContainer({ kind: "thread", id: "7" });

  assert.equal(queue.get("conv-msg:501").conversationId, 9, "a number, not the string \"9\"");
  assert.equal(queue.get("thread-comment:88").threadId, 7);
  assert.deepEqual(state.marked, [[7, 1]], "markThreadRead gets a numeric id like the poll path");
});

test("sweepContainer(thread) pages forward from an existing cursor, same as the poll path", async () => {
  const state = {
    threadObjs: { 7: { id: 7, channel_id: 3 } },
    threadComments: { 7: msgRun(1, 45) },
  };
  const { queue, cursors, producer } = await build(state);
  await cursors.setCursor("threads", 7, 30); // not first sight

  await producer.sweepContainer({ kind: "thread", id: 7 });

  assert.equal(queue.itemsInState("queued").length, 15); // 31..45
  assert.equal(cursors.getCursor("threads", 7), 45);
  assert.equal(queue.has("thread-post:7"), false, "no opening post outside first sight");
});

test("sweepContainer(thread) survives a failed metadata fetch: comments still sweep, channelId is left unset", async () => {
  const logs = [];
  const state = {
    getThreadThrows: true,
    threadComments: { 7: msgRun(1, 2) },
  };
  const { queue, cursors, producer } = await build(state, { logs });
  await cursors.setCursor("threads", 7, 0);

  await producer.sweepContainer({ kind: "thread", id: 7 });

  assert.equal(queue.itemsInState("queued").length, 2);
  assert.equal(queue.itemsInState("queued")[0].channelId, undefined);
  assert.match(logs.join("\n"), /metadata fetch failed/);
});

test("sweepContainer then pollOnce does not double-enqueue or double-ack", async () => {
  const acked = [];
  const state = {
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: msgRun(1, 3) },
  };
  const { queue, cursors, producer } = await build(state, { fastAck: async (item) => { acked.push(item.id); } });
  await cursors.setCursor("conversations", 9, 0);

  await producer.sweepContainer({ kind: "conversation", id: 9 });
  await producer.pollOnce();

  assert.equal(queue.itemsInState("queued").length, 3);
  assert.deepEqual(acked, ["conv-msg:1001", "conv-msg:1002", "conv-msg:1003"]);
});

test("sweepContainer fast-acks newly enqueued items exactly like a poll sweep", async () => {
  const acked = [];
  const state = { convMsgs: { 9: msgRun(1, 2) } };
  const { cursors, producer } = await build(state, { fastAck: async (item) => { acked.push(item.id); } });
  await cursors.setCursor("conversations", 9, 0);
  await producer.sweepContainer({ kind: "conversation", id: 9 });
  assert.deepEqual(acked, ["conv-msg:1001", "conv-msg:1002"]);
});

test("sweepContainer rejects a container it cannot address instead of sweeping something arbitrary", async () => {
  const { producer } = await build({});
  await assert.rejects(() => producer.sweepContainer({ kind: "channel", id: 1 }), /unknown container kind/);
  await assert.rejects(() => producer.sweepContainer({ kind: "thread" }), /id is required/);
  await assert.rejects(() => producer.sweepContainer({ kind: "thread", id: "" }), /id is required/);
  await assert.rejects(() => producer.sweepContainer(), /id is required/);
  // A non-numeric id can only come from a bug or a forged hint that slipped the extractor;
  // it must never reach an API query.
  for (const bad of ["abc", "../../x", "1 OR 1=1", "1.5", "-3", "0", "9".repeat(30), Number.NaN]) {
    await assert.rejects(
      () => producer.sweepContainer({ kind: "thread", id: bad }),
      /must be a positive integer id/,
      `expected rejection for ${String(bad)}`,
    );
  }
});

// ------------------------------------------ cursor/queue durability ordering
//
// The invariant producer.js has always claimed: "the cursor advances only after the enqueue
// batch is durably persisted". Concurrent sweeps (the webhook fast path racing the poll
// loop) can break it in a way serialized sweeps could not — sweep B dedups to added=0
// against rows sweep A has inserted in memory but NOT yet fsynced, so B's enqueueAll skips
// its persist entirely and B's cursor write (a much smaller, much faster file) can commit
// first. A crash in that window loses those messages silently: they sit below the cursor,
// so nothing ever refetches them.

/** Queue store with the real one's semantics and a persist we can hold open. */
function gatedQueue() {
  const items = new Map();
  const gates = [];
  let writeChain = Promise.resolve();
  let lastPersist = Promise.resolve();
  return {
    persistsOpened: 0,
    openAll() {
      for (const release of gates.splice(0)) release();
    },
    has: (id) => items.has(id),
    count: () => items.size,
    async enqueueAll(list) {
      let added = 0;
      for (const it of list) {
        if (items.has(it.id)) continue; // same dedup predicate as the real store
        items.set(it.id, it);
        added++;
      }
      if (added) {
        const p = writeChain.then(() => new Promise((release) => gates.push(release)));
        writeChain = p.catch(() => {});
        lastPersist = p;
        await p;
      }
      return added;
    },
    whenPersisted: () => lastPersist,
  };
}

const settleMicrotasks = async () => {
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
};

test("a cursor cannot commit while another sweep's queue write is still in flight", async () => {
  const state = { convMsgs: { 9: msgRun(1, 3) } };
  const queue = gatedQueue();
  const cursorWrites = [];
  const cursors = {
    isFirstSight: () => false, // tracked, so the hint gate lets the sweep through
    getCursor: () => 0,
    setCursor: async (kind, id, idx) => cursorWrites.push(`${kind}:${id}=${idx}`),
  };
  const producer = createProducer({
    client: fakeClient(state), queue, cursors, botUserId: BOT,
    freshSinceTs: FRESH_TS, now: () => NOW_MS, log: () => {},
  });

  // Sweep A enqueues the batch and blocks on its (artificially slow) persist.
  const sweepA = producer.sweepContainer({ kind: "conversation", id: 9 });
  await settleMicrotasks();
  assert.equal(queue.count(), 3, "A has the rows in memory");
  assert.deepEqual(cursorWrites, [], "and has not moved the cursor — its persist is pending");

  // Sweep B sees every id already present, so it adds nothing and has no persist of its own.
  const sweepB = producer.sweepContainer({ kind: "conversation", id: 9 });
  await settleMicrotasks();

  assert.deepEqual(
    cursorWrites,
    [],
    "B must NOT advance the cursor past rows that are only in A's memory — that is the crash window that loses messages",
  );

  queue.openAll();
  await Promise.all([sweepA, sweepB]);
  assert.ok(cursorWrites.length > 0, "once the queue write lands, the cursor is free to move");
});

test("a failed queue persist aborts the sweep instead of advancing the cursor over it", async () => {
  const state = { convMsgs: { 9: msgRun(1, 2) } };
  const cursorWrites = [];
  const queue = {
    has: () => false,
    enqueueAll: async () => 2,
    whenPersisted: () => Promise.reject(new Error("ENOSPC")),
  };
  const producer = createProducer({
    client: fakeClient(state), queue,
    cursors: { isFirstSight: () => false, getCursor: () => 0, setCursor: async (...a) => cursorWrites.push(a) },
    botUserId: BOT, freshSinceTs: FRESH_TS, now: () => NOW_MS, log: () => {},
  });

  await assert.rejects(() => producer.sweepContainer({ kind: "conversation", id: 9 }), /ENOSPC/);
  assert.deepEqual(cursorWrites, [], "a cursor must never move past a write that failed");
});

test("the sweep's own signal reaches fastAck, so a hung reaction is cancellable", async () => {
  const state = { convMsgs: { 9: msgRun(1, 1) } };
  const controller = new AbortController();
  const seen = [];
  const { queue, cursors } = await build(state, {});
  await cursors.setCursor("conversations", 9, 0);
  const producer = createProducer({
    client: fakeClient(state), queue, cursors, botUserId: BOT,
    freshSinceTs: FRESH_TS, now: () => NOW_MS, log: () => {},
    abortSignal: controller.signal,
    fastAck: async (item, signal) => seen.push([item.id, signal]),
  });

  await producer.sweepContainer({ kind: "conversation", id: 9 });
  assert.equal(seen.length, 1);
  assert.equal(seen[0][1], controller.signal, "fastAck receives the sweep's signal, not undefined");
});

// ------------------------------------------------------------------- bot senders

// 2026-10-02 → 11-10: Ada Bot auto-replied to every message in its DM with the bot, the bot
// answered every Ada message, and the pair traded ~748k messages. A bot's post must never
// become a queue item, and the cursor must still move past it so it is not refetched.
const HUMAN = 427360;
const BOT_USER = 55501;
const withBots = (state, logs) => {
  const client = fakeClient(state);
  return createBotSenders({ client, log: (m) => logs?.push(m), now: () => NOW_MS, env: {} });
};

test("bot senders: a Twist bot's DM messages are dropped, the human's dispatched, cursor advances past both", async () => {
  const logs = [];
  const state = {
    users: [{ id: HUMAN, bot: false }, { id: BOT_USER, bot: true }],
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [
      { id: 501, obj_index: 0, creator: BOT_USER, creator_name: "Some Bot", posted_ts: FRESH_TS + 100, content: "beep" },
      { id: 502, obj_index: 1, creator: HUMAN, posted_ts: FRESH_TS + 101, content: "hey bot" },
      { id: 503, obj_index: 2, creator: BOT_USER, posted_ts: FRESH_TS + 102, content: "beep again" },
    ] },
  };
  const acked = [];
  const { queue, cursors, producer } = await build(state, { logs, botSenders: withBots(state, logs), fastAck: async (it) => acked.push(it.id) });
  await producer.pollOnce();
  assert.equal(queue.has("conv-msg:501"), false);
  assert.equal(queue.has("conv-msg:503"), false);
  assert.equal(queue.has("conv-msg:502"), true);
  assert.deepEqual(acked, ["conv-msg:502"]); // a dropped item is never ⏳-acked either
  assert.equal(cursors.getCursor("conversations", 9), 2);
  // One line per bot per minute, carrying the count it stands for — a flood can't spam.
  const drops = logs.filter((l) => l.startsWith("dropped "));
  assert.equal(drops.length, 1);
  assert.match(drops[0], /conv-msg:501 from bot Some Bot \(55501\)/);
});

test("bot senders: Ada Bot (2601) is dropped even when the user lookup fails; humans still pass", async () => {
  const logs = [];
  const state = {
    usersThrow: true,
    convs: [{ conversation_id: 1349360 }],
    convMsgs: { 1349360: [
      { id: 601, obj_index: 0, creator: ADA_BOT_USER_ID, creator_name: "Ada Bot", posted_ts: FRESH_TS + 100, content: "Sorry, I don't know the answer" },
      { id: 602, obj_index: 1, creator: HUMAN, posted_ts: FRESH_TS + 101, content: "hi" },
    ] },
  };
  const { queue, cursors, producer } = await build(state, { logs, botSenders: withBots(state, logs) });
  await producer.pollOnce();
  assert.equal(queue.has("conv-msg:601"), false);
  assert.equal(queue.has("conv-msg:602"), true); // a failed lookup fails OPEN for people
  assert.equal(cursors.getCursor("conversations", 1349360), 1);
  assert.ok(logs.some((l) => l.startsWith("bot-sender lookup failed")));
});

test("bot senders: thread comments and a bot-authored opening post are dropped too; the read marker still moves", async () => {
  const state = {
    users: [{ id: HUMAN, bot: false }, { id: BOT_USER, bot: true }],
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "Billing", content: MENTION, creator: BOT_USER, posted_ts: FRESH_TS + 50 } },
    threadComments: { 7: [
      { id: 88, obj_index: 1, creator: BOT_USER, posted_ts: FRESH_TS + 60, content: MENTION },
      { id: 89, obj_index: 2, creator: HUMAN, posted_ts: FRESH_TS + 61, content: MENTION },
    ] },
  };
  const { queue, cursors, producer } = await build(state, { botSenders: withBots(state) });
  await producer.pollOnce();
  assert.equal(queue.has("thread-post:7"), false);
  assert.equal(queue.has("thread-comment:88"), false);
  assert.equal(queue.has("thread-comment:89"), true);
  assert.equal(cursors.getCursor("threads", 7), 2);
  assert.deepEqual(state.marked, [[7, 2]]);
});

test("bot senders: forward pages drop bots and the cursor walks the whole page; lookups are cached", async () => {
  const state = {
    users: [{ id: HUMAN, bot: false }, { id: ADA_BOT_USER_ID, bot: true }],
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: msgRun(1, 40).map((m) => (m.obj_index % 2 ? { ...m, creator: ADA_BOT_USER_ID } : m)) },
  };
  const { queue, cursors, producer } = await build(state, { botSenders: withBots(state) });
  await cursors.setCursor("conversations", 9, 0);
  await producer.pollOnce();
  await producer.pollOnce();
  assert.equal(queue.itemsInState("queued").length, 20);
  assert.ok(queue.itemsInState("queued").every((i) => i.senderId === HUMAN));
  assert.equal(cursors.getCursor("conversations", 9), 40);
  assert.equal(state.userCalls.length, 1); // one users fetch, not one per page or poll
});

test("bot senders: allowBots answers flagged bots again, but never Ada", async () => {
  const state = { users: [{ id: BOT_USER, bot: true }] };
  const bots = createBotSenders({ client: fakeClient(state), log: () => {}, now: () => NOW_MS, allowBots: true, env: {} });
  await bots.prime([BOT_USER]);
  assert.equal(bots.isBot(BOT_USER), false);
  assert.equal(bots.isBot(ADA_BOT_USER_ID), true);
  assert.equal(state.userCalls, undefined); // no lookup needed when bots are allowed
});

test("bot senders: a failed lookup is retried after MISS_REFRESH_MS, not every poll, and then recognizes bots", async () => {
  const clock = { t: NOW_MS };
  const state = { usersThrow: true, users: [{ id: BOT_USER, bot: true }] };
  const bots = createBotSenders({ client: fakeClient(state), log: () => {}, now: () => clock.t, env: {} });
  await bots.prime([BOT_USER]);
  await bots.prime([BOT_USER]);
  assert.equal(state.userCalls.length, 1);
  assert.equal(bots.isBot(BOT_USER), false); // unknown while the lookup is down: fail open
  state.usersThrow = false;
  clock.t += MISS_REFRESH_MS;
  await bots.prime([BOT_USER]);
  assert.equal(state.userCalls.length, 2);
  assert.equal(bots.isBot(BOT_USER), true);
  await bots.prime([BOT_USER]); // known now: cached until the TTL
  assert.equal(state.userCalls.length, 2);
});

// ------------------------------------------------------------------- mute list

// A muted conversation or thread is dropped exactly where bot senders are: never queued,
// never acked, and the cursor still walks past it so the next poll does not refetch it.
test("mute list: a muted conversation and thread are dropped, the cursor advances, other peers still enqueue", async () => {
  const dir = tempDir("twistm-");
  const path = join(dir, "twist-muted.json");
  const entry = { kind: "dm", reason: "spend", mutedAt: "2026-11-10T00:00:00Z", until: null, by: "spend-guard" };
  writeFileSync(path, JSON.stringify({ version: 1, conversations: { 9: entry }, threads: { 7: { ...entry, kind: "thread" } } }));
  const logs = [];
  const mutes = createMuteList({ path, log: (m) => logs.push(m), now: () => NOW_MS });
  const state = {
    convs: [{ conversation_id: 9 }, { conversation_id: 10 }],
    convMsgs: {
      9: [
        { id: 701, obj_index: 0, creator: 427360, creator_name: "Loopy", posted_ts: FRESH_TS + 1, content: "again" },
        { id: 702, obj_index: 1, creator: 427360, creator_name: "Loopy", posted_ts: FRESH_TS + 2, content: "again" },
      ],
      10: [{ id: 801, obj_index: 0, creator: 427361, posted_ts: FRESH_TS + 3, content: "hi" }],
    },
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "t", content: MENTION, creator: 427360, posted_ts: FRESH_TS } },
    threadComments: { 7: [{ id: 90, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 4, content: MENTION }] },
  };
  const acked = [];
  const { queue, cursors, producer } = await build(state, { logs, mutes, fastAck: async (it) => acked.push(it.id) });
  await producer.pollOnce();
  assert.equal(queue.has("conv-msg:701"), false);
  assert.equal(queue.has("conv-msg:702"), false);
  assert.equal(queue.has("thread-comment:90"), false);
  assert.equal(queue.has("thread-post:7"), false);
  assert.equal(queue.has("conv-msg:801"), true);
  assert.deepEqual(acked, ["conv-msg:801"]);
  assert.equal(cursors.getCursor("conversations", 9), 1);
  assert.equal(cursors.getCursor("threads", 7), 1);
  // Rate-limited: one line for the muted conversation (+1 counted), one for the thread.
  const drops = logs.filter((l) => l.startsWith("dropped "));
  assert.equal(drops.length, 2);
  assert.match(drops[0], /conv-msg:701 in muted conv:9 \(by spend-guard/);
});

// ------------------------------------------------------------- twist-plugin-506: file-only

const ATTACHMENT_NAME = "Quarterly deck 506.pdf";
const ATTACHMENT_URL = "https://files.twist.com/as/506/deck.pdf";
const attachment = { attachment_id: "a1", file_name: ATTACHMENT_NAME, title: ATTACHMENT_NAME, file_size: 10, url: ATTACHMENT_URL, url_type: "file" };
// Twist puts link previews in `attachments` too, with no file_name or file_size (supervisor's 506 probe).
const linkPreview = { attachment_id: "p1", title: "A page", description: "d", favicon: "f", image: "i", image_height: 1, image_width: 1, url: "https://example.com/506", url_type: "website" };

test("506: the queue item keeps the attachment count, never a file name or link", async () => {
  const { queue, producer } = await build({
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [
      { id: 501, obj_index: 0, creator: 427360, posted_ts: FRESH_TS + 100, content: "", attachments: [attachment, { ...attachment, attachment_id: "a2" }] },
      { id: 502, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 101, content: "hi" },
      { id: 503, obj_index: 2, creator: 427360, posted_ts: FRESH_TS + 102, content: "", attachments: "not a list" },
      { id: 504, obj_index: 3, creator: 427360, posted_ts: FRESH_TS + 103, content: "", attachments: [linkPreview] },
      { id: 505, obj_index: 4, creator: 427360, posted_ts: FRESH_TS + 104, content: "", attachments: [linkPreview, attachment, { file_name: "x.pdf" }, { file_size: 5, url_type: "file" }, { file_name: 7, file_size: 5 }, { file_name: "empty.txt", file_size: 0 }, null] },
    ] },
  });
  await producer.pollOnce();
  assert.equal(queue.get("conv-msg:501").attachmentCount, 2);
  assert.equal(queue.get("conv-msg:502").attachmentCount, 0);
  assert.equal(queue.get("conv-msg:503").attachmentCount, 0);
  // Only files count: a link preview, a half-formed entry and null do not (a link-only message reads 0).
  assert.equal(queue.get("conv-msg:504").attachmentCount, 0);
  // A name that isn't a string doesn't count; a file of 0 bytes does (task-1 T1-1, T1-2).
  assert.equal(queue.get("conv-msg:505").attachmentCount, 2);
  const stored = JSON.stringify(queue.get("conv-msg:501"));
  assert.equal(stored.includes(ATTACHMENT_NAME), false);
  assert.equal(stored.includes(ATTACHMENT_URL), false);
});

test("506: thread comments and opening posts keep the attachment count too", async () => {
  const { queue, producer } = await build({
    threads: [{ thread_id: 7, channel_id: 3, direct_mention: true }],
    threadObjs: { 7: { id: 7, title: "t", content: MENTION, creator: 427360, posted_ts: FRESH_TS + 50, attachments: [attachment] } },
    threadComments: { 7: [{ id: 88, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + 60, content: MENTION, attachments: [attachment] }] },
  });
  await producer.pollOnce();
  assert.equal(queue.get("thread-post:7").attachmentCount, 1);
  assert.equal(queue.get("thread-comment:88").attachmentCount, 1);
});

test("506: a file-only message is deduped, and dropped for a bot sender or a muted peer, as text is", async () => {
  const fileOnly = (id, creator, idx) => ({ id, obj_index: idx, creator, posted_ts: FRESH_TS + 100 + idx, content: "", attachments: [attachment] });
  const state = {
    users: [{ id: HUMAN, bot: false }, { id: BOT_USER, bot: true }],
    convs: [{ conversation_id: 9 }],
    convMsgs: { 9: [fileOnly(601, BOT_USER, 0), fileOnly(602, HUMAN, 1)] },
  };
  const logs = [];
  const acked = [];
  const { queue, producer } = await build(state, { logs, botSenders: withBots(state, logs), fastAck: async (it) => acked.push(it.id) });
  await producer.pollOnce();
  assert.equal(queue.has("conv-msg:601"), false);
  assert.equal(queue.has("conv-msg:602"), true);
  // The same message fetched again from a cursor that never moved (a lost cursors.json, or a
  // second sweep) is not queued or acked twice: the queue's id is the dedup (spec-1 SP1).
  const cursors2 = createCursorStore(join(tempDir("twistc506-"), "cursors.json"));
  await cursors2.load();
  const again = createProducer({
    client: fakeClient(state), queue, cursors: cursors2, botUserId: BOT, freshSinceTs: FRESH_TS, now: () => NOW_MS,
    log: () => {}, fastAck: async (it) => acked.push(it.id), botSenders: withBots(state, logs),
  });
  await again.pollOnce();
  assert.equal(queue.itemsInState("queued").length, 1);
  assert.deepEqual(acked, ["conv-msg:602"]);

  const dir = tempDir("twistm506-");
  const path = join(dir, "twist-muted.json");
  writeFileSync(path, JSON.stringify({ version: 1, conversations: { 9: { kind: "dm", reason: "spend", mutedAt: "2026-11-10T00:00:00Z", until: null, by: "spend-guard" } }, threads: {} }));
  const mutes = createMuteList({ path, log: () => {}, now: () => NOW_MS });
  const m = await build({ convs: [{ conversation_id: 9 }], convMsgs: { 9: [fileOnly(701, HUMAN, 0)] } }, { mutes });
  await m.producer.pollOnce();
  assert.equal(m.queue.has("conv-msg:701"), false);
});

// ------------------------------------------------------------------- 508: a poll cut off part-way
//
// A deploy aborts the poll mid-list. It used to go on through the list, each sweep failing on the
// aborted signal and logging its own line. Now the poll ends there with one line.

const SHUTDOWN = "poll stopped by shutdown (AbortError: This operation was aborted): ";
const TIMED_OUT = "poll stopped, it timed out (TimeoutError: The operation was aborted due to timeout): ";

/** fakeClient whose calls honour the signal as fetch does: an aborted signal rejects with its reason.
 *  `abortOn(call, calls)` true = the signal fires during that call; `failOn` = calls that fail, with `failure` or a 500. */
function cutOffClient(state, { controller, reason, abortOn = () => false, failOn = [], failure = new Error("HTTP 500") }) {
  const inner = fakeClient(state);
  const calls = [];
  const wrap = (name, signalOf) => async (...args) => {
    const call = typeof args[0] === "number" ? `${name} ${args[0]}` : name;
    calls.push(call);
    if (abortOn(call, calls)) controller.abort(reason);
    if (failOn.includes(call)) throw failure;
    const signal = signalOf(args);
    if (signal?.aborted) throw signal.reason;
    return inner[name](...args);
  };
  return {
    calls,
    getUnreadConversations: wrap("getUnreadConversations", ([s]) => s),
    getUnreadThreads: wrap("getUnreadThreads", ([s]) => s),
    getConversationMessages: wrap("getConversationMessages", ([, o]) => o?.signal),
    getThreadComments: wrap("getThreadComments", ([, o]) => o?.signal),
    getThread: wrap("getThread", ([, s]) => s),
    markThreadRead: wrap("markThreadRead", ([, , s]) => s),
  };
}

/** One process's poll over `stores` (made when omitted), so a second call is the next process. */
async function poll508(state, opts = {}, stores) {
  if (!stores) {
    const dir = tempDir("twist508-");
    stores = { queue: createQueueStore(join(dir, "queue.json")), cursors: createCursorStore(join(dir, "cursors.json")) };
    await stores.queue.load();
    await stores.cursors.load();
    await opts.seed?.(stores);
  }
  const controller = new AbortController();
  if (opts.abortedAtStart) controller.abort(opts.reason);
  const client = cutOffClient(state, { ...opts, controller });
  const logs = [];
  const producer = createProducer({
    client, ...stores, botUserId: BOT, freshSinceTs: FRESH_TS, now: () => NOW_MS,
    log: (m) => logs.push(m), abortSignal: controller.signal,
    fastAck: async (item, signal) => opts.fastAck?.(item, signal, controller),
  });
  let error = null;
  await producer.pollOnce().catch((err) => { error = err; });
  return { ...stores, calls: client.calls, logs, error };
}

const dm = (id) => ({ id: 5000 + id, obj_index: 3, creator: 427360, posted_ts: FRESH_TS + id, content: `dm ${id}` });
const convState = (...ids) => ({
  convs: ids.map((id) => ({ conversation_id: id })),
  convMsgs: Object.fromEntries(ids.map((id) => [id, [dm(id)]])),
});
const threadState = (...ids) => ({
  threads: ids.map((id) => ({ thread_id: id, channel_id: 3, direct_mention: true })),
  threadObjs: Object.fromEntries(ids.map((id) => [id, { id, title: "t", content: MENTION, creator: 427360, posted_ts: FRESH_TS + id }])),
  threadComments: Object.fromEntries(ids.map((id) => [id, [{ id: 8000 + id, obj_index: 1, creator: 427360, posted_ts: FRESH_TS + id, content: MENTION }]])),
});

test("508: a shutdown mid-conversations starts no further sweep and logs one line with the count left", async () => {
  const state = { ...convState(1, 2, 3, 4, 5), ...threadState(7) };
  const cut = await poll508(state, { abortOn: (c) => c === "getConversationMessages 2" });
  assert.deepEqual(cut.calls, ["getUnreadConversations", "getConversationMessages 1", "getConversationMessages 2"]);
  assert.deepEqual(cut.logs, [`${SHUTDOWN}4 conversation sweeps left, unread threads not read`]);
  assert.equal(cut.error, null);
});

test("508: a shutdown mid-threads starts no further sweep and logs one line with the count left", async () => {
  const cut = await poll508(threadState(7, 8, 9), { abortOn: (c) => c === "getThreadComments 8" });
  assert.equal(cut.calls.at(-1), "getThreadComments 8");
  assert.deepEqual(cut.logs, [`${SHUTDOWN}2 thread sweeps left`]);
  assert.equal(cut.error, null);
});

test("508: no cursor moves for a sweep cut off or never started, and the next process picks those messages up", async () => {
  const state = { ...convState(1, 2, 3), ...threadState(7) };
  const cut = await poll508(state, { abortOn: (c) => c === "getConversationMessages 2" });
  assert.equal(cut.cursors.getCursor("conversations", 1), 3);
  for (const id of [2, 3]) assert.equal(cut.cursors.isFirstSight("conversations", id), true, `conversation ${id}`);
  assert.equal(cut.cursors.isFirstSight("threads", 7), true);
  const next = await poll508(state, {}, cut);
  for (const id of ["conv-msg:5001", "conv-msg:5002", "conv-msg:5003", "thread-post:7", "thread-comment:8007"]) {
    assert.equal(next.queue.has(id), true, id);
  }
  assert.deepEqual(next.logs, []);
});

test("508: a tracked conversation cut off between pages keeps the cursor of the last page it queued", async () => {
  const state = { convs: [{ conversation_id: 9 }], convMsgs: { 9: msgRun(1, 45) } };
  const cut = await poll508(state, {
    seed: ({ cursors }) => cursors.setCursor("conversations", 9, 0),
    abortOn: (c, calls) => calls.filter((x) => x === "getConversationMessages 9").length === 2,
  });
  assert.equal(cut.cursors.getCursor("conversations", 9), 30);
  assert.deepEqual(cut.logs, [`${SHUTDOWN}1 conversation sweep left, unread threads not read`]);
  const next = await poll508(state, {}, cut);
  assert.equal(next.cursors.getCursor("conversations", 9), 45);
  assert.equal(next.queue.has("conv-msg:1045"), true);
});

test("508: a new thread cut off while its opening post is fetched is not marked seen, so the post is not lost", async () => {
  const state = threadState(7, 8);
  const cut = await poll508(state, { abortOn: (c) => c === "getThread 7" });
  assert.equal(cut.cursors.isFirstSight("threads", 7), true);
  assert.deepEqual(cut.logs, [`${SHUTDOWN}2 thread sweeps left`]);
  const next = await poll508(state, {}, cut);
  assert.equal(next.queue.has("thread-post:7"), true);
  assert.equal(next.queue.has("thread-comment:8007"), true);
});

test("508: a mark-read cut off adds no line of its own, and that thread's messages are already queued", async () => {
  const cut = await poll508(threadState(7, 8), { abortOn: (c) => c === "markThreadRead 7" });
  assert.equal(cut.calls.at(-1), "markThreadRead 7");
  assert.deepEqual(cut.logs, [`${SHUTDOWN}1 thread sweep left`]);
  assert.equal(cut.cursors.getCursor("threads", 7), 1);
  assert.equal(cut.queue.has("thread-comment:8007"), true);
});

test("508: a fast-ack cut off adds no line of its own, and its message is already queued", async () => {
  // As the monitor's fastAck does when its participant lookup is cut off: it rejects with the signal's reason.
  const acked = [];
  const cut = await poll508(convState(1, 2), {
    fastAck: async (item, signal, controller) => {
      acked.push(item.id);
      controller.abort();
      throw signal.reason;
    },
  });
  assert.deepEqual(acked, ["conv-msg:5001"]);
  assert.equal(cut.calls.at(-1), "getConversationMessages 1");
  assert.deepEqual(cut.logs, [`${SHUTDOWN}1 conversation sweep left, unread threads not read`]);
  assert.equal(cut.queue.has("conv-msg:5001"), true);
  assert.equal(cut.cursors.getCursor("conversations", 1), 3);
});

test("508: a signal that fires before or during the unread lists ends the poll with one line", async () => {
  const state = { ...convState(1), ...threadState(7) };
  const before = await poll508(state, { abortedAtStart: true });
  assert.deepEqual(before.calls, []);
  assert.deepEqual(before.logs, [`${SHUTDOWN}unread conversations and threads not read`]);
  const convs = await poll508(state, { abortOn: (c) => c === "getUnreadConversations" });
  assert.deepEqual(convs.calls, ["getUnreadConversations"]);
  assert.deepEqual(convs.logs, [`${SHUTDOWN}unread conversations and threads not read`]);
  const threads = await poll508(state, { abortOn: (c) => c === "getUnreadThreads" });
  assert.equal(threads.calls.at(-1), "getUnreadThreads");
  assert.deepEqual(threads.logs, [`${SHUTDOWN}0 conversation sweeps left, unread threads not read`]);
  for (const r of [before, convs, threads]) assert.equal(r.error, null);
});

test("508: a sweep that fails for another reason is logged by itself and the rest of the list is swept", async () => {
  const state = { ...convState(1, 2, 3), ...threadState(7, 8) };
  const r = await poll508(state, { failOn: ["getConversationMessages 1", "getThreadComments 7"] });
  assert.deepEqual(r.logs, ["conv sweep 1 failed: Error: HTTP 500", "thread sweep 7 failed: Error: HTTP 500"]);
  for (const id of ["conv-msg:5002", "conv-msg:5003", "thread-comment:8008"]) assert.equal(r.queue.has(id), true, id);
  assert.equal(r.error, null);
});

test("508: a real failure that lands as the signal fires keeps its own line beside the stop line", async () => {
  const c = "getConversationMessages 1";
  const conv = await poll508(convState(1, 2, 3), { abortOn: (x) => x === c, failOn: [c] });
  assert.equal(conv.calls.at(-1), c, "no call starts after the signal");
  assert.deepEqual(conv.logs, ["conv sweep 1 failed: Error: HTTP 500", `${SHUTDOWN}2 conversation sweeps left, unread threads not read`]);
  const t = "getThreadComments 7";
  const thread = await poll508(threadState(7, 8), { abortOn: (x) => x === t, failOn: [t] });
  assert.equal(thread.calls.at(-1), t, "no call starts after the signal");
  assert.deepEqual(thread.logs, ["thread sweep 7 failed: Error: HTTP 500", `${SHUTDOWN}1 thread sweep left`]);
});

test("508: a real opening-post or mark-read failure keeps its own line, also as the signal fires", async () => {
  const post = "thread post fetch failed 7: Error: HTTP 500";
  const mark = "markThreadRead 7 failed: Error: HTTP 500";
  const plain = await poll508(threadState(7), { failOn: ["getThread 7", "markThreadRead 7"] });
  assert.deepEqual(plain.logs, [post, mark]);
  const late = await poll508(threadState(7), { failOn: ["markThreadRead 7"], abortOn: (c) => c === "markThreadRead 7" });
  assert.deepEqual(late.logs, [mark, `${SHUTDOWN}0 thread sweeps left`]);
  const latePost = await poll508(threadState(7), { failOn: ["getThread 7"], abortOn: (c) => c === "getThread 7" });
  assert.deepEqual(latePost.logs, [post, `${SHUTDOWN}0 thread sweeps left`]);
});

test("508: a signal that fires as the last conversation finishes reads no thread list; a real fast-ack failure then keeps its line", async () => {
  const stop = `${SHUTDOWN}0 conversation sweeps left, unread threads not read`;
  const quiet = await poll508(convState(1), { fastAck: async (_item, _signal, controller) => controller.abort() });
  assert.equal(quiet.calls.at(-1), "getConversationMessages 1");
  assert.deepEqual(quiet.logs, [stop]);
  const failed = await poll508(convState(1), {
    fastAck: async (_item, _signal, controller) => {
      controller.abort();
      throw new Error("HTTP 500");
    },
  });
  assert.deepEqual(failed.logs, ["fast-ack failed for conv-msg:5001: Error: HTTP 500", stop]);
});

test("508: a list that fails for another reason still rejects the poll, unlogged here, as before", async () => {
  for (const call of ["getUnreadConversations", "getUnreadThreads"]) {
    for (const abortOn of [undefined, (c) => c === call]) {
      const r = await poll508(convState(1), { failOn: [call], abortOn });
      assert.match(String(r.error), /HTTP 500/, call);
      assert.deepEqual(r.logs, [], call);
    }
  }
});

test("508: a poll that runs out of time says TimeoutError, never shutdown, and still rejects", async () => {
  // The reason a real cycle deadline gives, through the same composed signal the monitor hands over.
  const { signal } = composeCycleSignal(new AbortController().signal, { deadlineMs: 1 });
  if (!signal.aborted) await new Promise((r) => signal.addEventListener("abort", r, { once: true }));
  const { reason } = signal;
  const convs = await poll508(convState(1, 2, 3), { reason, abortOn: (c) => c === "getConversationMessages 2" });
  assert.deepEqual(convs.logs, [`${TIMED_OUT}2 conversation sweeps left, unread threads not read`]);
  assert.equal(convs.calls.at(-1), "getConversationMessages 2");
  assert.equal(convs.error, reason, "rejects as a timed-out poll always has, so an abandoned cycle claims nothing");
  const threads = await poll508(threadState(7, 8), { reason, abortOn: (c) => c === "getThreadComments 7" });
  assert.deepEqual(threads.logs, [`${TIMED_OUT}2 thread sweeps left`]);
  assert.equal(threads.error, reason);
});

test("508: a poll that runs out of time before or during the unread lists says so too, and still rejects", async () => {
  const reason = new DOMException("The operation was aborted due to timeout", "TimeoutError");
  const before = await poll508(convState(1), { reason, abortedAtStart: true });
  const convs = await poll508(convState(1), { reason, abortOn: (c) => c === "getUnreadConversations" });
  const threads = await poll508(convState(1), { reason, abortOn: (c) => c === "getUnreadThreads" });
  assert.deepEqual(before.logs, [`${TIMED_OUT}unread conversations and threads not read`]);
  assert.deepEqual(convs.logs, [`${TIMED_OUT}unread conversations and threads not read`]);
  assert.deepEqual(threads.logs, [`${TIMED_OUT}0 conversation sweeps left, unread threads not read`]);
  for (const [name, r] of Object.entries({ before, convs, threads })) assert.equal(r.error, reason, name);
});

// ------------------------------------------------------------------- 522: an opening post whose fetch fails
//
// A thread's opening post is read once, at first sight. When that read failed, the thread still got its
// cursor, so a mention in the post was never seen. Now a later poll reads it again.

const http = (status) => new TwistError(`twist threads/getone: HTTP ${status}`, { status });
const PASSING = {
  "an HTTP 500": () => { throw http(500); },
  "an HTTP 503": () => { throw http(503); },
  "an HTTP 429": () => { throw http(429); },
  "an HTTP 400": () => { throw http(400); },
  "a lost connection": () => { throw new TypeError("fetch failed"); },
  "a timeout": () => { throw new DOMException("The operation was aborted due to timeout", "TimeoutError"); },
};
const HOUR = 3600_000;
const WAITING_AT_MOST = 100;
const RETRIES_PER_POLL = 3;

/** A fetch that never answers, until its signal ends it. The post's own 15 s limit passes in 20 ms; any other
 *  limit keeps its length. */
function hang522(t) {
  const { timeout } = AbortSignal;
  t.mock.method(AbortSignal, "timeout", (ms) => timeout.call(AbortSignal, ms === 15_000 ? 20 : ms));
  return (_id, s) => new Promise((_, reject) => s.addEventListener("abort", () => reject(s.reason), { once: true }));
}

/** Processes over one folder: each `start()` loads both stores from disk, as a boot does. `clock.now` is the time;
 *  `twist.getThread`, when set, answers instead of the fake (it gets the id and the signal). */
function world522(state) {
  const dir = tempDir("twist522-");
  const w = { clock: { now: NOW_MS }, twist: {}, posts: [], acked: [], logs: [] };
  w.start = async ({ freshSinceTs = FRESH_TS, wrap = (stores) => stores, ...deps } = {}) => {
    const stores = { queue: createQueueStore(join(dir, "queue.json")), cursors: createCursorStore(join(dir, "cursors.json")) };
    await stores.queue.load();
    await stores.cursors.load();
    const inner = fakeClient(state);
    const client = {
      ...inner,
      getThread: async (id, signal) => {
        w.posts.push(id);
        return w.twist.getThread ? w.twist.getThread(id, signal) : inner.getThread(id);
      },
    };
    const producer = createProducer({
      client, ...wrap(stores), botUserId: BOT, freshSinceTs, now: () => w.clock.now, log: (m) => w.logs.push(m),
      fastAck: async (item) => { w.acked.push(item.id); }, ...deps,
    });
    return { ...stores, poll: () => producer.pollOnce(), sweep: (hint) => producer.sweepContainer(hint) };
  };
  /** Polls every `step` ms until `for` ms have passed. */
  w.pollFor = async (p, ms, step = 5_000) => {
    for (const end = w.clock.now + ms; w.clock.now < end;) {
      w.clock.now += step;
      await p.poll();
    }
  };
  return w;
}

for (const [name, fail] of Object.entries(PASSING)) {
  test(`522: after ${name} the opening post is read by a later poll and queued once`, async () => {
    const state = threadState(7);
    const w = world522(state);
    const p = await w.start();
    w.twist.getThread = fail;
    await p.poll();
    assert.equal(p.queue.has("thread-comment:8007"), true, "the comments don't wait for the post");
    assert.deepEqual(w.posts, [7], "the same poll doesn't try twice");
    state.threads = []; // marked read by that sweep, so Twist no longer lists it
    delete w.twist.getThread;
    await w.pollFor(p, 60_000);
    assert.equal(p.queue.get("thread-post:7")?.content, MENTION);
    assert.equal(p.queue.get("thread-post:7").channelId, 3);
    assert.equal(p.queue.get("thread-post:7").firstSightBacklog, false);
    assert.deepEqual(w.posts, [7, 7], "and not read again once it is queued");
    assert.deepEqual(w.acked, ["thread-comment:8007", "thread-post:7"]);
  });
}

test("522: an opening post with no comments under it is retried too", async () => {
  const state = { ...threadState(7), threadComments: {} };
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  delete w.twist.getThread;
  await w.pollFor(p, 60_000);
  assert.deepEqual(p.queue.itemsInState("queued").map((i) => i.id), ["thread-post:7"]);
});

for (const status of [403, 404, 410]) {
  test(`522: an opening post Twist answers with ${status} is given up at once, and its comments are queued`, async () => {
    const w = world522(threadState(7));
    const p = await w.start();
    w.twist.getThread = () => { throw http(status); };
    await p.poll();
    assert.equal(p.queue.has("thread-comment:8007"), true, "the comments don't wait for the post");
    await w.pollFor(p, HOUR, 60_000);
    assert.deepEqual(w.posts, [7]);
    assert.equal(p.cursors.getCursor("threads", 7), 1);
    assert.deepEqual(w.logs, [`thread post fetch failed 7: TwistError: twist threads/getone: HTTP ${status} (not tried again: Twist won't give it)`]);
  });
}

test("522: a thread deleted between two tries is given up at that try", async () => {
  const w = world522(threadState(7));
  const p = await w.start();
  w.twist.getThread = () => { throw http(w.posts.length === 1 ? 500 : 404); };
  await p.poll();
  await w.pollFor(p, HOUR, 60_000);
  assert.deepEqual(w.posts, [7, 7]);
  assert.equal(w.logs.length, 2);
  assert.match(w.logs[1], /HTTP 404 \(not tried again/);
});

test("522: an opening post that keeps failing is tried for 24 hours, at most 15 minutes apart, with two log lines", async () => {
  const w = world522(threadState(7));
  const tries = [];
  w.twist.getThread = () => { tries.push(w.clock.now - NOW_MS); throw http(500); };
  const p = await w.start();
  await p.poll();
  assert.equal(p.queue.has("thread-comment:8007"), true);
  await w.pollFor(p, 10 * 60_000);
  assert.ok(tries.length >= 5 && tries.length <= 12, `${tries.length} tries in the first ten minutes: ${tries}`);
  assert.equal(tries[1], 5_000, "the next poll tries again");
  await w.pollFor(p, 26 * HOUR, 60_000);
  const gaps = tries.slice(1).map((t, i) => t - tries[i]);
  assert.ok(Math.max(...gaps) <= 16 * 60_000, `longest wait ${Math.max(...gaps)} ms`);
  assert.ok(tries.length < 120, `${tries.length} tries`);
  assert.ok(tries.at(-1) >= 24 * HOUR && tries.at(-1) < 24.5 * HOUR, `last try at ${tries.at(-1)} ms`);
  assert.deepEqual(w.logs, [
    "thread post fetch failed 7: TwistError: twist threads/getone: HTTP 500",
    "thread post fetch failed 7: TwistError: twist threads/getone: HTTP 500 (not tried again: 24 h of tries)",
  ]);
  const next = await w.start();
  await w.pollFor(next, HOUR, 60_000);
  assert.equal(tries.length, w.posts.length);
  assert.ok(tries.at(-1) < 24.5 * HOUR, "a restart doesn't start it again");
});

test("522: the 24 hours count from the first failure, across a restart", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  w.clock.now += 25 * HOUR;
  const p = await w.start();
  await p.poll();
  assert.match(w.logs.at(-1), /not tried again: 24 h of tries/);
  const tried = w.posts.length;
  await w.pollFor(p, HOUR, 60_000);
  assert.equal(w.posts.length, tried);
});

test("522: an opening post whose fetch hangs doesn't hold its comments back, and is tried again", async (t) => {
  const state = threadState(7);
  const w = world522(state);
  // The cycle's own deadline, far longer than the post's shortened one.
  const { signal } = composeCycleSignal(new AbortController().signal, { deadlineMs: 2_000 });
  const p = await w.start({ abortSignal: signal });
  w.twist.getThread = hang522(t);
  await p.poll().catch(() => {}); // a poll that runs out of time rejects
  assert.equal(p.queue.has("thread-comment:8007"), true, "the comments don't wait for the post");
  assert.equal(signal.aborted, false, "the poll goes on inside its own deadline");
  assert.match(w.logs.join("\n"), /^thread post fetch failed 7: TimeoutError/);
  delete w.twist.getThread;
  await w.pollFor(p, 60_000);
  assert.equal(p.queue.has("thread-post:7"), true);
});

test("522: a retry that hangs counts as a failed try: the next waits longer, and the 24 hours end it", async (t) => {
  const state = threadState(7);
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  state.threads = [];
  w.twist.getThread = hang522(t);
  w.clock.now += 60_000;
  await p.poll();
  w.clock.now += 5_000;
  await p.poll();
  assert.deepEqual(w.posts, [7, 7], "not tried again at once");
  w.clock.now += 24 * HOUR;
  await p.poll();
  assert.match(w.logs.at(-1), /TimeoutError.*not tried again: 24 h of tries/);
  assert.equal(p.queue.pendingPostCount(), 0);
});

/** The next process lost the cursor write: the thread looks new again, and the fresh line has moved past it. */
const newAgain = { freshSinceTs: FRESH_TS + 100, wrap: ({ queue, cursors }) => ({ queue, cursors: { ...cursors, isFirstSight: () => true } }) };

test("522: a thread made new again by a lost cursor write keeps its retry as it was, with one try a poll", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  w.clock.now += 60_000;
  const p = await w.start(newAgain);
  await p.poll();
  assert.deepEqual(w.posts, [7, 7], "one try in that poll");
  assert.deepEqual(p.queue.getPendingPost(7), { channelId: 3, freshSinceTs: FRESH_TS, since: NOW_MS, nextAt: NOW_MS + 120_000 });
  assert.equal(w.logs.length, 1);
  delete w.twist.getThread;
  w.clock.now += 60_000;
  await p.poll();
  assert.equal(p.queue.get("thread-post:7").firstSightBacklog, false, "still answered");
});

test("522: a thread made new again and gone is given up once", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  w.twist.getThread = () => { throw http(404); };
  w.clock.now += 60_000;
  const p = await w.start(newAgain);
  await p.poll();
  assert.deepEqual(w.posts, [7, 7]);
  assert.equal(w.logs.length, 2);
  assert.equal(p.queue.pendingPostCount(), 0);
});

test("522: a failed retry in a later process keeps the fresh line of the first sight", async () => {
  const state = threadState(7);
  const w = world522(state);
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  state.threads = [];
  w.clock.now += 60_000;
  const p = await w.start({ freshSinceTs: FRESH_TS + 100 });
  await p.poll();
  delete w.twist.getThread;
  w.clock.now += HOUR;
  await p.poll();
  assert.equal(p.queue.get("thread-post:7").firstSightBacklog, false);
});

test("522: retries come after the unread threads", async () => {
  const state = threadState(7, 8);
  const [seven, eight] = state.threads;
  state.threads = [seven];
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  state.threads = [eight];
  w.posts.length = 0;
  w.clock.now += 5_000;
  await p.poll();
  assert.deepEqual(w.posts, [8, 7]);
});

test("522: a retry ends when Twist's answer is empty, or the post is a bot's or in a muted thread", async () => {
  const dropped = [];
  const drop = { noteDropped: (it) => dropped.push(it.id) };
  for (const [name, deps, answer] of [
    ["empty", {}, async () => null],
    ["a bot's", { botSenders: { ...drop, prime: async () => {}, isBot: () => true } }],
    ["muted", { mutes: { ...drop, isMuted: () => true } }],
  ]) {
    const state = threadState(7);
    const w = world522(state);
    w.twist.getThread = PASSING["an HTTP 500"];
    await (await w.start()).poll();
    state.threads = [];
    w.twist.getThread = answer;
    const p = await w.start(deps);
    await w.pollFor(p, HOUR, 60_000);
    assert.deepEqual(w.posts, [7, 7], name);
    assert.equal(p.queue.has("thread-post:7"), false, name);
    assert.equal(p.queue.pendingPostCount(), 0, name);
  }
  assert.deepEqual(dropped, ["thread-post:7", "thread-post:7"]);
});

test("522: the reasons to give up come in order: gone, then backlog, then 100 waiting", async () => {
  const state = threadState(7);
  state.threadComments[7][0].posted_ts = FRESH_TS - 4000;
  const gone = world522(state);
  gone.twist.getThread = () => { throw http(404); };
  await (await gone.start()).poll();
  assert.deepEqual(gone.logs, ["thread post fetch failed 7: TwistError: twist threads/getone: HTTP 404 (not tried again: Twist won't give it)"]);

  const full = world522(state);
  full.twist.getThread = PASSING["an HTTP 500"];
  const p = await full.start();
  for (let id = 101; id <= 100 + WAITING_AT_MOST; id++) {
    await p.queue.enqueueAll([], NOW_MS, { threadId: id, post: { channelId: 3, freshSinceTs: FRESH_TS, since: NOW_MS, nextAt: NOW_MS + HOUR } });
  }
  await p.poll();
  assert.deepEqual(full.logs, ["thread post fetch failed 7: TwistError: twist threads/getone: HTTP 500 (not tried again: the thread is backlog)"]);

  const late = world522(threadState(7));
  late.twist.getThread = PASSING["an HTTP 500"];
  await (await late.start()).poll();
  late.twist.getThread = () => { throw http(404); };
  late.clock.now += 25 * HOUR;
  await (await late.start()).poll();
  assert.equal(late.logs.at(-1), "thread post fetch failed 7: TwistError: twist threads/getone: HTTP 404 (not tried again: Twist won't give it)", "gone before 24 h of tries");
});

test("522: a webhook hint sweep makes no retry", async () => {
  const state = threadState(7);
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  delete w.twist.getThread;
  w.clock.now += 60_000;
  assert.deepEqual(await p.sweep({ kind: "thread", id: 7 }), { swept: true });
  assert.equal(p.queue.has("thread-post:7"), false);
  assert.equal(p.queue.pendingPostCount(), 1, "the poll keeps the retry");
});

test("522: a retry in the next process queues only the post: what was answered stays answered", async () => {
  const state = threadState(7);
  const w = world522(state);
  const before = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await before.poll();
  await before.queue.transition("thread-comment:8007", { state: "done" }, w.clock.now);
  delete w.twist.getThread;
  w.clock.now += 60_000;
  // Twist still lists the thread, and the next process's fresh window starts after the post was written.
  const p = await w.start({ freshSinceTs: FRESH_TS + 100 });
  await p.poll();
  assert.deepEqual(p.queue.itemsInState("queued").map((i) => i.id), ["thread-post:7"]);
  assert.equal(p.queue.get("thread-post:7").firstSightBacklog, false, "fresh when the thread was first seen, so still answered");
  assert.equal(p.queue.get("thread-comment:8007").state, "done");
  assert.deepEqual(w.acked, ["thread-comment:8007", "thread-post:7"]);
  await p.queue.transition("thread-post:7", { state: "done" }, w.clock.now);
  await w.pollFor(await w.start(), HOUR, 60_000);
  assert.deepEqual(w.posts, [7, 7]);
  assert.deepEqual(w.acked, ["thread-comment:8007", "thread-post:7"]);
});

test("522: a thread that was backlog at first sight stays unanswered when its post is read later", async () => {
  const state = threadState(7);
  state.threadObjs[7].posted_ts = FRESH_TS - 5000;
  const w = world522(state);
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  delete w.twist.getThread;
  w.clock.now += 60_000;
  const p = await w.start();
  await p.poll();
  assert.equal(p.queue.get("thread-post:7").firstSightBacklog, true);
  assert.deepEqual(w.acked, ["thread-comment:8007"]);
  assert.equal(p.queue.pendingPostCount(), 0);
});

test("522: a thread whose comments are already backlog leaves no retry behind", async () => {
  const state = threadState(7);
  state.threadComments[7][0].posted_ts = FRESH_TS - 4000;
  const w = world522(state);
  w.twist.getThread = PASSING["an HTTP 500"];
  const p = await w.start();
  await p.poll();
  await w.pollFor(p, HOUR, 60_000);
  assert.deepEqual(w.posts, [7]);
  assert.equal(p.queue.pendingPostCount(), 0);
  assert.equal(p.queue.get("thread-comment:8007").firstSightBacklog, true);
  assert.deepEqual(w.logs, ["thread post fetch failed 7: TwistError: twist threads/getone: HTTP 500 (not tried again: the thread is backlog)"]);
});

/** The process ends right after the one queue write `n` of its life: what later code would write never lands. */
const endsAfterWrite = (n) => ({ queue, cursors }) => {
  let writes = 0;
  const enqueueAll = async (...args) => {
    if (writes < n) await queue.enqueueAll(...args);
    writes++;
    throw new Error("stopped here");
  };
  return { queue: { ...queue, enqueueAll }, cursors };
};

test("522: the comments and the retry land in one write, before the cursor", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start({ wrap: endsAfterWrite(1) })).poll();
  const p = await w.start();
  assert.equal(p.queue.has("thread-comment:8007"), true);
  assert.equal(p.queue.pendingPostCount(), 1);
  assert.equal(p.cursors.isFirstSight("threads", 7), true, "the cursor comes after");
});

test("522: the post and the end of its retry land in one write, so a stop there answers it once", async () => {
  const state = threadState(7);
  const w = world522(state);
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  state.threads = []; // so the retry's write is the poll's first
  delete w.twist.getThread;
  w.clock.now += 60_000;
  await (await w.start({ wrap: endsAfterWrite(1) })).poll();
  const p = await w.start();
  assert.equal(p.queue.has("thread-post:7"), true);
  assert.equal(p.queue.pendingPostCount(), 0);
  await p.queue.transition("thread-post:7", { state: "done" }, w.clock.now);
  await w.pollFor(p, HOUR, 60_000);
  assert.equal(p.queue.get("thread-post:7").state, "done");
  assert.deepEqual(w.posts, [7, 7]);
});

test("522: a retry left behind for a post that is queued already is dropped without a fetch", async () => {
  const w = world522(threadState(7));
  const p = await w.start();
  await p.poll();
  await p.queue.transition("thread-post:7", { state: "done" }, w.clock.now);
  await p.queue.enqueueAll([], w.clock.now, { threadId: 7, post: { channelId: 3, freshSinceTs: FRESH_TS, since: NOW_MS, nextAt: NOW_MS } });
  await w.pollFor(p, HOUR, 60_000);
  assert.equal(p.queue.pendingPostCount(), 0);
  assert.equal(p.queue.get("thread-post:7").state, "done");
  assert.deepEqual(w.posts, [7]);
  assert.deepEqual(w.acked, ["thread-comment:8007", "thread-post:7"]);
});

test("522: an outage can't burst: a few retries a poll, and a bound on how many posts wait", async () => {
  const ids = Array.from({ length: WAITING_AT_MOST + 2 }, (_, i) => 101 + i);
  const state = threadState(...ids);
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  assert.equal(p.queue.pendingPostCount(), WAITING_AT_MOST);
  assert.equal(w.logs.filter((l) => l.endsWith(`(not tried again: ${WAITING_AT_MOST} others are waiting)`)).length, 2);
  for (const id of ids) assert.equal(p.queue.has(`thread-comment:${8000 + id}`), true, `comment of ${id}`);
  state.threads = [];
  w.clock.now += 5_000;
  await p.poll();
  assert.equal(p.queue.pendingPostCount(), WAITING_AT_MOST, "a post already waiting keeps its place when a retry fails");
  delete w.twist.getThread;
  for (let polls = 0; p.queue.pendingPostCount() > 0; polls++) {
    assert.ok(polls <= Math.ceil(WAITING_AT_MOST / RETRIES_PER_POLL) + 1, "every waiting post gets its turn");
    w.posts.length = 0;
    w.clock.now += 5_000;
    await p.poll();
    assert.ok(w.posts.length <= RETRIES_PER_POLL, `${w.posts.length} retries in one poll`);
  }
  assert.equal(ids.filter((id) => p.queue.has(`thread-post:${id}`)).length, WAITING_AT_MOST);
});

test("522: a post the bot wrote itself is not queued by a retry, nor read again", async () => {
  const state = threadState(7);
  state.threadObjs[7].creator = BOT;
  const w = world522(state);
  const p = await w.start();
  w.twist.getThread = PASSING["an HTTP 500"];
  await p.poll();
  delete w.twist.getThread;
  await w.pollFor(p, HOUR, 60_000);
  assert.equal(p.queue.has("thread-post:7"), false);
  assert.deepEqual(w.posts, [7, 7]);
});

test("522: a stop between the failed fetch and the thread's cursor loses nothing and queues nothing twice", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  // The process ends as the cursor is written: the write never happens.
  const wrap = ({ queue, cursors }) => ({ queue, cursors: { ...cursors, setCursor: async () => { throw new Error("stopped here"); } } });
  await (await w.start({ wrap })).poll();
  delete w.twist.getThread;
  w.clock.now += 60_000;
  const p = await w.start();
  assert.equal(p.cursors.isFirstSight("threads", 7), true, "precondition: the cursor was not written");
  await w.pollFor(p, HOUR, 60_000);
  assert.deepEqual(p.queue.itemsInState("queued").map((i) => i.id).sort(), ["thread-comment:8007", "thread-post:7"]);
  assert.deepEqual(w.acked, ["thread-comment:8007", "thread-post:7"]);
  assert.deepEqual(w.posts, [7, 7]);
});

test("522: the retry is kept until the post is on disk", async () => {
  const w = world522(threadState(7));
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  delete w.twist.getThread;
  w.clock.now += 60_000;
  // The write that carries the post fails; any other lands.
  const wrap = ({ queue, cursors }) => ({
    cursors,
    queue: {
      ...queue,
      enqueueAll: async (items, ...rest) => {
        if (items.length) throw new Error("ENOSPC");
        return queue.enqueueAll(items, ...rest);
      },
    },
  });
  const full = await w.start({ wrap });
  await full.poll();
  assert.match(w.logs.at(-1), /thread sweep 7 failed: Error: ENOSPC/);
  const p = await w.start();
  await p.poll();
  assert.equal(p.queue.has("thread-post:7"), true);
});

test("522: a retry cut off by a shutdown counts as a thread sweep left, and the next process makes it", async () => {
  const state = threadState(7, 8);
  const w = world522(state);
  w.twist.getThread = PASSING["an HTTP 500"];
  await (await w.start()).poll();
  state.threads = [];
  w.logs.length = 0;
  w.clock.now += 60_000;
  const controller = new AbortController();
  w.twist.getThread = (_id, signal) => { controller.abort(); throw signal.reason; };
  await (await w.start({ abortSignal: controller.signal })).poll();
  assert.deepEqual(w.logs, [`${SHUTDOWN}2 thread sweeps left`]);
  delete w.twist.getThread;
  const p = await w.start();
  await p.poll();
  for (const id of [7, 8]) assert.equal(p.queue.has(`thread-post:${id}`), true, `thread ${id}`);
});

test("522: an abort whose reason is neither an AbortError nor a TimeoutError reads as a shutdown", async () => {
  const reason = new Error("host restart");
  const cut = await poll508(convState(1, 2), { reason, abortOn: (c) => c === "getConversationMessages 1" });
  assert.deepEqual(cut.logs, ["poll stopped by shutdown (Error: host restart): 2 conversation sweeps left, unread threads not read"]);
  assert.equal(cut.error, null);
});

test("522: a real failure named AbortError that isn't the signal's own reason is logged singly", async () => {
  const c = "getConversationMessages 1";
  const other = new DOMException("This operation was aborted", "AbortError");
  const r = await poll508(convState(1, 2), { abortOn: (x) => x === c, failOn: [c], failure: other });
  assert.deepEqual(r.logs, [
    "conv sweep 1 failed: AbortError: This operation was aborted",
    `${SHUTDOWN}1 conversation sweep left, unread threads not read`,
  ]);
});
