// test/queue.test.js
import test, { after } from "node:test";
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createQueueStore } from "../src/queue.js";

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

const T0 = 1_785_900_000_000;
function item(id, over = {}) {
  return {
    id, kind: "conv", peerId: "conv:1", conversationId: 1, messageId: id.split(":")[1],
    objIndex: 0, senderId: 42, senderName: "Hugh", content: "hi", postedTs: 1785900000,
    firstSightBacklog: false, state: "queued", attempts: 0, nextAttemptAt: 0,
    enqueuedAt: T0, ...over,
  };
}
function freshStore() {
  const dir = tempDir("twistq-");
  return { path: join(dir, "queue.json"), dir };
}

test("enqueueAll persists new items once and dedups by id", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  assert.equal(await q.enqueueAll([item("conv-msg:1"), item("conv-msg:2")], T0), 2);
  assert.equal(await q.enqueueAll([item("conv-msg:2"), item("conv-msg:3")], T0), 1);
  assert.equal(q.itemsInState("queued").length, 3);
  const reloaded = createQueueStore(path);
  await reloaded.load();
  assert.equal(reloaded.itemsInState("queued").length, 3); // survived restart
});

test("transition merges patch, stamps finishedAt on terminal, persists", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([item("conv-msg:1")], T0);
  const claimed = await q.transition("conv-msg:1", { state: "processing", claimedAt: T0 + 5, attempts: 1 });
  assert.equal(claimed.state, "processing");
  const done = await q.transition("conv-msg:1", { state: "done" }, T0 + 9);
  assert.equal(done.finishedAt, T0 + 9);
  const reloaded = createQueueStore(path);
  await reloaded.load();
  assert.equal(reloaded.get("conv-msg:1").state, "done");
});

test("prune tombstones old terminal items; tombstoned ids still dedup", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([item("conv-msg:1")], T0);
  await q.transition("conv-msg:1", { state: "done" }, T0);
  const THIRTYONE_DAYS = 31 * 24 * 3600 * 1000;
  await q.prune(T0 + THIRTYONE_DAYS);
  assert.equal(q.get("conv-msg:1"), undefined);
  assert.equal(q.has("conv-msg:1"), true); // tombstone
  assert.equal(await q.enqueueAll([item("conv-msg:1")], T0 + THIRTYONE_DAYS), 0);
});

test("crash simulation: a reload at any point sees a consistent store", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([item("conv-msg:1"), item("conv-msg:2")], T0);
  await q.transition("conv-msg:1", { state: "processing", claimedAt: T0, attempts: 1 });
  // "crash": reopen from disk without any shutdown hook
  const q2 = createQueueStore(path);
  await q2.load();
  assert.equal(q2.get("conv-msg:1").state, "processing");
  assert.equal(q2.get("conv-msg:2").state, "queued");
  assert.equal(q2.nonTerminalCount(), 2);
  // file is valid JSON at rest (atomic rename, never partial)
  JSON.parse(readFileSync(path, "utf8"));
});

test("corrupt queue file is quarantined, not fatal: store loads empty and stays usable", async () => {
  const { path } = freshStore();
  writeFileSync(path, '{"items": {"conv-msg:1": {"state": "que'); // half-written before a hard crash
  const logs = [];
  const q = createQueueStore(path, { log: (m) => logs.push(m) });
  await q.load(T0); // must NOT throw — a throw here boot-loops the account forever
  assert.equal(q.nonTerminalCount(), 0);
  assert.equal(q.has("conv-msg:1"), false);
  assert.equal(existsSync(`${path}.corrupt-${T0}`), true);
  assert.equal(existsSync(path), false); // moved aside, not left to poison the next load
  assert.match(logs.join("\n"), /corrupt/i);
  // still writable afterwards
  assert.equal(await q.enqueueAll([item("conv-msg:2")], T0), 1);
  const reloaded = createQueueStore(path);
  await reloaded.load(T0);
  assert.equal(reloaded.get("conv-msg:2").state, "queued");
});

test("valid-JSON-but-wrong-shape queue file is also quarantined", async () => {
  const { path } = freshStore();
  writeFileSync(path, "[1,2,3]");
  const q = createQueueStore(path);
  await q.load(T0);
  assert.equal(q.nonTerminalCount(), 0);
  assert.equal(existsSync(`${path}.corrupt-${T0}`), true);
});

test("nonTerminalCount counts queued+processing only", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([item("conv-msg:1"), item("conv-msg:2"), item("conv-msg:3")], T0);
  await q.transition("conv-msg:1", { state: "skipped", reason: "no-mention" }, T0);
  await q.transition("conv-msg:2", { state: "processing", claimedAt: T0, attempts: 1 });
  assert.equal(q.nonTerminalCount(), 2);
});

test("selectClaimable: oldest first, skips busy peers, honors backoff and slots", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([
    item("conv-msg:1", { peerId: "conv:1", postedTs: 100 }),
    item("conv-msg:2", { peerId: "conv:1", postedTs: 50 }),
    item("conv-msg:3", { peerId: "conv:2", postedTs: 200, nextAttemptAt: T0 + 999_999 }),
    item("conv-msg:4", { peerId: "conv:3", postedTs: 300 }),
  ], T0);
  assert.equal(q.selectClaimable(T0, new Set(), 3).id, "conv-msg:2");       // oldest overall
  assert.equal(q.selectClaimable(T0, new Set(["conv:1"]), 3).id, "conv-msg:4"); // conv:1 busy, 3 backing off
  assert.equal(q.selectClaimable(T0 + 1_000_000, new Set(["conv:1", "conv:3"]), 3).id, "conv-msg:3"); // backoff elapsed
  assert.equal(q.selectClaimable(T0, new Set(), 0), null);                   // no slots
});

test("whenPersisted resolves only once pending writes are durable", async () => {
  const dir = tempDir("twistq-");
  const store = createQueueStore(join(dir, "queue.json"));
  await store.load();

  await store.enqueueAll([{ id: "conv-msg:1", peerId: "conv:9", postedTs: 1, objIndex: 0 }], 0);
  await store.whenPersisted();
  // The file is on disk and complete: a fresh store over the same path sees the row.
  const reopened = createQueueStore(join(dir, "queue.json"));
  await reopened.load();
  assert.equal(reopened.has("conv-msg:1"), true);
});

test("whenPersisted is safe to call before anything has been written", async () => {
  const dir = tempDir("twistq-");
  const store = createQueueStore(join(dir, "queue.json"));
  await store.load();
  await store.whenPersisted(); // resolves; nothing to wait for
});

// An enqueue that adds nothing does no write of its own, but must still report the
// durability state of writes already in flight — that is the whole point of the accessor.
test("whenPersisted reflects an in-flight write even when the caller added nothing", async () => {
  const dir = tempDir("twistq-");
  const store = createQueueStore(join(dir, "queue.json"));
  await store.load();

  const row = { id: "conv-msg:1", peerId: "conv:9", postedTs: 1, objIndex: 0 };
  const first = store.enqueueAll([row], 0); // not awaited: its fsync is in flight
  const second = await store.enqueueAll([row], 0); // dedups to zero, no write of its own
  assert.equal(second, 0);

  let durable = false;
  const gate = store.whenPersisted().then(() => { durable = true; });
  assert.equal(durable, false, "not durable yet — the first write has not landed");
  await Promise.all([first, gate]);
  assert.equal(durable, true);
});

// twist-plugin-522: opening posts still to be read live in the queue file.
const POST = { channelId: 3, freshSinceTs: 1_785_890_000, since: T0, nextAt: T0 + 5_000 };

test("522: a pending opening post survives a restart, is due from its time on, and goes when cleared", async () => {
  const { path } = freshStore();
  const q = createQueueStore(path);
  await q.load();
  await q.enqueueAll([item("conv-msg:1")], T0);
  await q.enqueueAll([], T0, { threadId: 7, post: { ...POST, nextAt: T0 + 6_000 } });
  await q.enqueueAll([], T0, { threadId: 8, post: POST });

  const reloaded = createQueueStore(path);
  await reloaded.load();
  assert.deepEqual(reloaded.getPendingPost(8), POST);
  assert.equal(reloaded.pendingPostCount(), 2);
  assert.deepEqual(reloaded.duePosts(T0 + 4_999), []);
  assert.deepEqual(reloaded.duePosts(T0 + 5_000), [8]);
  assert.deepEqual(reloaded.duePosts(T0 + 6_000), [8, 7], "longest due first");
  assert.equal(await reloaded.enqueueAll([item("thread-post:8")], T0, { threadId: 8, post: null }), 1);

  const last = createQueueStore(path);
  await last.load();
  assert.equal(last.getPendingPost(8), undefined);
  assert.deepEqual(last.duePosts(T0 + 9_000), [7]);
  assert.equal(last.has("conv-msg:1") && last.has("thread-post:8"), true);
});

test("522: a missing or damaged pendingPosts field, or record, reads as none and the queue still loads", async () => {
  const { since, ...noSince } = POST;
  const { freshSinceTs, ...noFresh } = POST;
  const damaged = [undefined, null, "x", 5, [POST], { 7: null }, { 7: "x" }, { 7: noSince }, { 7: { ...POST, nextAt: "soon" } }, { seven: POST }, { "07": POST }, { "7.0": POST }, { 0: POST }, { "-7": POST }, { 7: noFresh }];
  for (const pendingPosts of damaged) {
    const label = JSON.stringify(pendingPosts);
    const { path, dir } = freshStore();
    writeFileSync(path, JSON.stringify({ items: { "conv-msg:1": item("conv-msg:1") }, tombstones: ["conv-msg:0"], pendingPosts }));
    const q = createQueueStore(path);
    await q.load(T0);
    assert.equal(q.pendingPostCount(), 0, label);
    assert.deepEqual(q.duePosts(T0 + 9_000), [], label);
    assert.equal(q.has("conv-msg:1") && q.has("conv-msg:0"), true, label);
    assert.equal(existsSync(join(dir, `queue.json.corrupt-${T0}`)), false, label);
  }
  const { path } = freshStore();
  writeFileSync(path, JSON.stringify({ items: {}, tombstones: [], pendingPosts: { 7: null, 8: POST } }));
  const q = createQueueStore(path);
  await q.load(T0);
  assert.deepEqual(q.duePosts(T0 + 5_000), [8], "a sound record beside a damaged one is kept");
});
