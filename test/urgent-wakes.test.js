import test from "node:test";
import assert from "node:assert/strict";
import * as nodeFs from "node:fs";
import { existsSync, mkdtempSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { appendUrgentWake, MAX_LINE_BYTES, subjectOfPeer, urgentDir, writeBots } from "../src/urgent-wakes.js";
import { createMuteList } from "../src/mutes.js";
import { createBotSenders, MISS_REFRESH_MS, USERS_TTL_MS } from "../src/bot-senders.js";
import { createCriticalNotifier, createLoopBreaker, loopAlertText } from "../src/loop-breaker.js";

// Stacksbot's docs/contracts/urgent.md 1.0 fake, vendored byte for byte from
// scripts/stacksbot-sync/test/fixtures/urgent/wakes-sample.jsonl.
const FIXTURE = new URL("./fixtures/urgent/wakes-sample.jsonl", import.meta.url);
const NOW = Date.parse("2026-11-13T12:00:00Z");

const tmp = () => mkdtempSync(join(tmpdir(), "tw-urgent-"));
const wakesOf = (dir, day = "2026-11-13") => {
  const p = join(dir, "urgent", `wakes-${day}.jsonl`);
  return existsSync(p) ? readFileSync(p, "utf8").trim().split("\n").filter(Boolean).map((l) => JSON.parse(l)) : [];
};
const fixtureRows = () => readFileSync(FIXTURE, "utf8").trim().split("\n").map((l) => JSON.parse(l));

// A test-only port of contract §4's row rules (stacksbot scripts/lib/urgent-state.mjs wakeProblems),
// so every row this plugin writes is held to the same rules as the fixture's.
const SOURCE_SIGNALS = { hook: [1, 2, 3, 4, 5], heartbeat: [6, "heartbeat"], floor: [7, 8], cli: [null] };
const ISO = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})$/;
const isPlainObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const nonEmpty = (v) => typeof v === "string" && v.length > 0;
function isIsoTime(v) {
  const m = typeof v === "string" ? ISO.exec(v) : null;
  if (!m) return false;
  const [y, mo, d, h, mi, s = "0"] = m.slice(1).map((x) => (x === undefined ? undefined : Number(x)));
  const day = new Date(Date.UTC(y, mo - 1, d));
  return day.getUTCMonth() === mo - 1 && day.getUTCDate() === d && h <= 23 && mi <= 59 && Number(s) <= 59;
}
function wakeProblems(row) {
  if (!isPlainObject(row)) return ["row: not an object"];
  const out = [];
  if (!nonEmpty(row.id)) out.push("id");
  if (!isIsoTime(row.at)) out.push("at");
  const allowed = Object.hasOwn(SOURCE_SIGNALS, row.source) ? SOURCE_SIGNALS[row.source] : null;
  if (!allowed) out.push("source");
  else if (!Object.hasOwn(row, "signal") || !allowed.includes(row.signal)) out.push("signal");
  if (!nonEmpty(row.subject)) out.push("subject");
  if (!isPlainObject(row.facts)) out.push("facts");
  if (Object.hasOwn(row, "dm_posted") && typeof row.dm_posted !== "boolean") out.push("dm_posted");
  if (row.dm_posted === true) {
    const ok = nonEmpty(row.message_id) || (Number.isInteger(row.message_id) && row.message_id > 0);
    if (!ok) out.push("message_id: required with dm_posted");
  } else if (row.message_id != null) out.push("message_id: only with dm_posted true");
  return out;
}
const requiredFields = () => {
  const rows = fixtureRows();
  return Object.keys(rows[0]).filter((k) => rows.every((r) => Object.hasOwn(r, k))).sort();
};
/** Every row the plugin wrote has the fixture's required fields and passes the contract rules. */
function assertContractRow(row) {
  for (const k of requiredFields()) assert.ok(Object.hasOwn(row, k), `missing required field ${k}`);
  assert.deepEqual(wakeProblems(row), []);
}

function withTZ(tz, fn) {
  const before = process.env.TZ;
  process.env.TZ = tz;
  try {
    return fn();
  } finally {
    if (before === undefined) delete process.env.TZ;
    else process.env.TZ = before;
  }
}

/** A row whose serialised line (with its newline) is exactly `bytes` long. */
function rowOfLineBytes(bytes) {
  const base = { id: "pad", at: "2026-11-13T12:00:00.000Z", source: "floor", signal: 8, subject: "twist:conv:1", facts: { pad: "" } };
  const len = Buffer.byteLength(`${JSON.stringify(base)}\n`);
  return { ...base, facts: { pad: "x".repeat(bytes - len) } };
}

test("fixture: the contract's required fields are in every row, and the port accepts every row", () => {
  assert.deepEqual(requiredFields(), ["at", "facts", "id", "signal", "source", "subject"]);
  for (const row of fixtureRows()) assert.deepEqual(wakeProblems(row), [], row.id);
  const [anchor] = fixtureRows().filter((r) => r.dm_posted === true);
  assert.notDeepEqual(wakeProblems({ ...anchor, message_id: null }), []);
  assert.notDeepEqual(wakeProblems({ ...anchor, dm_posted: "yes" }), []);
  assert.notDeepEqual(wakeProblems({ ...anchor, signal: 3 }), []);
});

test("urgentDir: $OPENCLAW_STATE_DIR/urgent, or null off the box", () => {
  assert.equal(urgentDir({ OPENCLAW_STATE_DIR: "/state" }), join("/state", "urgent"));
  assert.equal(urgentDir({}), null);
  assert.equal(urgentDir({ OPENCLAW_STATE_DIR: "" }), null);
});

test("appendUrgentWake: one line per call, appended, in the UTC day's file", () => {
  const dir = tmp();
  const env = { OPENCLAW_STATE_DIR: dir };
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env, nowMs: NOW }), true);
  assert.equal(appendUrgentWake({ id: "b", facts: { n: 1 } }, { env, nowMs: NOW }), true);
  assert.equal(appendUrgentWake({ id: "c", facts: {} }, { env, nowMs: Date.parse("2026-11-13T23:59:59.999Z") }), true);
  assert.equal(appendUrgentWake({ id: "d", facts: {} }, { env, nowMs: Date.parse("2026-11-14T00:00:00.000Z") }), true);
  assert.deepEqual(wakesOf(dir).map((w) => w.id), ["a", "b", "c"]);
  assert.deepEqual(wakesOf(dir, "2026-11-14").map((w) => w.id), ["d"]);
  assert.ok(readFileSync(join(dir, "urgent", "wakes-2026-11-13.jsonl"), "utf8").endsWith('{"id":"c","facts":{}}\n'));
  // The day is the UTC day, whatever the process's time zone.
  withTZ("America/New_York", () => assert.equal(appendUrgentWake({ id: "ny", facts: {} }, { env, nowMs: Date.parse("2026-11-14T03:00:00.000Z") }), true));
  withTZ("Asia/Tokyo", () => assert.equal(appendUrgentWake({ id: "tokyo", facts: {} }, { env, nowMs: Date.parse("2026-11-13T23:30:00.000Z") }), true));
  assert.deepEqual(wakesOf(dir, "2026-11-14").map((w) => w.id), ["d", "ny"]);
  assert.equal(wakesOf(dir).at(-1).id, "tokyo");
});

test("appendUrgentWake: 4096 bytes including the newline is the limit", () => {
  assert.equal(MAX_LINE_BYTES, 4096);
  const dir = tmp();
  const env = { OPENCLAW_STATE_DIR: dir };
  const exact = rowOfLineBytes(4096);
  assert.equal(appendUrgentWake(exact, { env, nowMs: NOW }), true);
  assert.equal(appendUrgentWake({ ...rowOfLineBytes(4097), id: "over" }, { env, nowMs: NOW }), true);
  const [a, b] = wakesOf(dir);
  assert.deepEqual(a, exact);
  assert.equal(Buffer.byteLength(`${JSON.stringify(a)}\n`), 4096);
  // Only facts is replaced: every other field of the row is kept as it was.
  assert.deepEqual(b, { ...rowOfLineBytes(4097), id: "over", facts: { truncated: true } });
  assertContractRow(b);
  // Multi-byte text counts in bytes, not characters.
  assert.equal(appendUrgentWake({ id: "é", facts: { s: "é".repeat(2100) } }, { env, nowMs: NOW }), true);
  assert.deepEqual(wakesOf(dir).at(-1).facts, { truncated: true });
  // Too long even without its facts: refused, nothing written.
  const fresh = tmp();
  assert.equal(appendUrgentWake({ id: "x".repeat(5000), facts: {} }, { env: { OPENCLAW_STATE_DIR: fresh }, nowMs: NOW }), false);
  assert.equal(existsSync(join(fresh, "urgent", "wakes-2026-11-13.jsonl")), false);
});

test("appendUrgentWake: opens for append, one write per row; a short write ends the fragment and fails", () => {
  const dir = tmp();
  const env = { OPENCLAW_STATE_DIR: dir };
  const calls = [];
  const spy = {
    ...nodeFs,
    openSync: (p, flag) => { calls.push(["open", flag]); return nodeFs.openSync(p, flag); },
    writeSync: (fd, data) => { calls.push(["write", String(data).length]); return nodeFs.writeSync(fd, data); },
    closeSync: (fd) => { calls.push(["close"]); return nodeFs.closeSync(fd); },
  };
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env, nowMs: NOW, fs: spy }), true);
  assert.deepEqual(calls.map((c) => c[0]), ["open", "write", "close"]);
  assert.equal(calls[0][1], "a");

  const writes = [];
  let closed = 0;
  const short = {
    ...nodeFs,
    closeSync: (fd) => { closed++; return nodeFs.closeSync(fd); },
    writeSync: (fd, data) => {
      writes.push(Buffer.isBuffer(data) ? data.toString() : data);
      if (writes.length === 1) return nodeFs.writeSync(fd, data.subarray(0, 5));
      return nodeFs.writeSync(fd, data);
    },
  };
  assert.equal(appendUrgentWake({ id: "torn", facts: {} }, { env, nowMs: NOW, fs: short }), false);
  assert.equal(writes.length, 2);
  assert.equal(writes[1], "\n");
  assert.equal(closed, 1, "the file is closed on the short-write path too");
  // The fragment is ended, so the next row starts on its own line.
  assert.equal(appendUrgentWake({ id: "next", facts: {} }, { env, nowMs: NOW }), true);
  const lines = readFileSync(join(dir, "urgent", "wakes-2026-11-13.jsonl"), "utf8").split("\n");
  assert.equal(lines.at(-2), '{"id":"next","facts":{}}');
});

test("appendUrgentWake: nothing off the box, and never throws", () => {
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env: {}, nowMs: NOW }), false);
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env: { OPENCLAW_STATE_DIR: "" }, nowMs: NOW }), false);
  const file = join(tmp(), "not-a-dir");
  writeFileSync(file, "x");
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env: { OPENCLAW_STATE_DIR: file }, nowMs: NOW }), false);
  const throwingEnv = { get OPENCLAW_STATE_DIR() { throw new Error("boom"); } };
  assert.equal(appendUrgentWake({ id: "a", facts: {} }, { env: throwingEnv, nowMs: NOW }), false);
  // Only a plain object is a row (readers skip anything else).
  const objDir = tmp();
  for (const notRow of [null, [1], "s", 7, new Date(0), { toJSON: () => [1] }]) assert.equal(appendUrgentWake(notRow, { env: { OPENCLAW_STATE_DIR: objDir }, nowMs: NOW }), false);
  assert.equal(existsSync(join(objDir, "urgent", "wakes-2026-11-13.jsonl")), false);
  const cyclic = { id: "c", facts: {} };
  cyclic.facts.self = cyclic;
  assert.equal(appendUrgentWake(cyclic, { env: { OPENCLAW_STATE_DIR: tmp() }, nowMs: NOW }), false);
});

test("writeBots: an atomic { at, ids } snapshot", () => {
  const dir = tmp();
  const env = { OPENCLAW_STATE_DIR: dir };
  const path = join(dir, "urgent", "bots.json");
  assert.equal(writeBots(new Set(["2601", 77]), { env, nowMs: NOW }), true);
  assert.deepEqual(JSON.parse(readFileSync(path, "utf8")), { at: "2026-11-13T12:00:00.000Z", ids: ["2601", "77"] });
  const ino = statSync(path).ino;
  assert.equal(writeBots(["5"], { env, nowMs: NOW + 1000 }), true);
  assert.deepEqual(JSON.parse(readFileSync(path, "utf8")), { at: "2026-11-13T12:00:01.000Z", ids: ["5"] });
  assert.notEqual(statSync(path).ino, ino, "replaced by rename, not rewritten in place");
  assert.deepEqual(readdirSync(join(dir, "urgent")), ["bots.json"]);

  const calls = [];
  const spy = {
    ...nodeFs,
    writeFileSync: (p, ...rest) => { calls.push(["write", p]); return nodeFs.writeFileSync(p, ...rest); },
    renameSync: (a, b) => { calls.push(["rename", a, b]); return nodeFs.renameSync(a, b); },
  };
  assert.equal(writeBots(["9"], { env, nowMs: NOW, fs: spy }), true);
  assert.equal(calls.length, 2);
  const [[w, tmpPath], [r, from, to]] = calls;
  assert.deepEqual([w, r, from, to], ["write", "rename", tmpPath, path]);
  assert.notEqual(tmpPath, path);
  assert.equal(join(tmpPath, ".."), join(path, ".."), "the temp file is in the same directory");

  const failing = { ...nodeFs, renameSync: () => { throw new Error("EXDEV"); } };
  assert.equal(writeBots(["1"], { env, nowMs: NOW, fs: failing }), false);
  assert.deepEqual(readdirSync(join(dir, "urgent")), ["bots.json"], "no temp file left behind");
  assert.deepEqual(JSON.parse(readFileSync(path, "utf8")).ids, ["9"]);

  assert.equal(writeBots(["1"], { env: {}, nowMs: NOW }), false);
});

test("subjectOfPeer: the queue's peer ids become the contract's Twist subjects", () => {
  assert.equal(subjectOfPeer("conv:1349360"), "twist:conv:1349360");
  assert.equal(subjectOfPeer("thread:9"), "twist:thread:9");
});

// ---- The loop breaker's anchor wake (Task 2) ----

const LB_CONFIG = { enabled: true, maxTurns: 2, windowMinutes: 30, muteHours: 6 };
const HOUR = 3600_000;

function breakerSetup({ notify = async () => ({ messageId: "4242", dm: true }), neverMute, file, mutePath, appendWake, env } = {}) {
  const dir = tmp();
  const path = mutePath === undefined ? join(dir, "twist-muted.json") : mutePath;
  if (file && path) writeFileSync(path, JSON.stringify(file));
  const clock = { t: NOW };
  const logs = [];
  const alerts = [];
  const mutes = createMuteList({ path, neverMute, log: () => {}, now: () => clock.t });
  const breaker = createLoopBreaker({
    mutes,
    notify: async (text) => {
      alerts.push({ text, wakesBefore: wakesOf(dir).length });
      return notify(text);
    },
    config: LB_CONFIG,
    log: (m) => logs.push(m),
    now: () => clock.t,
    env: env ?? { OPENCLAW_STATE_DIR: dir },
    failureSink: () => {},
    ...(appendWake ? { appendWake } : {}),
  });
  /** Three turns 1s apart: the third trips (maxTurns 2). → the third admit's verdict. */
  const trip = async (peerId = "conv:1349360", kind = "dm", senderName = "Ada Bot") => {
    let last;
    for (let i = 0; i < 3; i++) {
      last = await breaker.admit({ id: `x${i}:${clock.t}`, kind: peerId.startsWith("conv:") ? "conv" : "thread", peerId, senderId: 2601, senderName }, { kind });
      clock.t += 1000;
    }
    return last;
  };
  return { dir, path, clock, logs, alerts, breaker, trip };
}

test("loop breaker: a muting trip appends the anchor wake after notify", async () => {
  const s = breakerSetup();
  assert.equal(await s.trip(), false);
  assert.equal(s.alerts.length, 1);
  assert.equal(s.alerts[0].wakesBefore, 0, "the wake is appended after notify resolved");
  const [w, ...rest] = wakesOf(s.dir);
  assert.equal(rest.length, 0);
  assertContractRow(w);
  const tripAt = NOW + 2000;
  assert.deepEqual(w, {
    id: `8:twist:conv:1349360:${tripAt}`,
    at: new Date(tripAt).toISOString(),
    source: "floor",
    signal: 8,
    subject: "twist:conv:1349360",
    dm_posted: true,
    message_id: "4242",
    facts: {
      by: "twist-loop-breaker",
      title: "Loop in my DM with Ada Bot (conversation 1349360)",
      what: "I answered 3 messages there in 1 minutes.",
      lever: "mute-conversation",
      lever_args: { conversation: "1349360" },
      turns: 3,
      minutes: 1,
      outcome: "muted",
    },
  });
  // The alert itself is exactly today's text.
  assert.equal(s.alerts[0].text, loopAlertText({ peerId: "conv:1349360", kind: "dm", senderName: "Ada Bot", turns: 3, minutes: 1, outcome: "muted", untilMs: tripAt + 6 * HOUR }));
});

test("loop breaker: a thread trip names the thread", async () => {
  const s = breakerSetup();
  await s.trip("thread:9", "thread", "Zapier");
  const [w] = wakesOf(s.dir);
  assertContractRow(w);
  assert.equal(w.subject, "twist:thread:9");
  assert.deepEqual([w.facts.title, w.facts.lever, w.facts.lever_args], ["Loop in thread 9", "mute-conversation", { thread: "9" }]);
});

test("loop breaker: no message id, or not a DM, means no DM was posted", async () => {
  for (const result of [null, undefined, { messageId: undefined, dm: true }, { messageId: "", dm: true }, { messageId: "5", dm: false }, { messageId: "5" }]) {
    const s = breakerSetup({ notify: async () => result });
    await s.trip();
    const [w] = wakesOf(s.dir);
    assertContractRow(w);
    assert.deepEqual([w.dm_posted, w.message_id], [false, null], JSON.stringify(result));
  }
});

test("loop breaker: protected and held trips wake once per alert, with nothing to undo", async () => {
  const p = breakerSetup({ neverMute: ["conv:1349360"] });
  assert.equal(await p.trip(), true);
  assert.equal(await p.trip(), true); // re-trips inside muteHours: no DM, so no wake
  assert.equal(p.alerts.length, 1);
  const pw = wakesOf(p.dir);
  assert.equal(pw.length, 1);
  assertContractRow(pw[0]);
  assert.deepEqual([pw[0].facts.outcome, pw[0].facts.lever, pw[0].facts.lever_args, pw[0].dm_posted], ["protected", "propose", {}, true]);
  assert.equal(p.alerts[0].text, loopAlertText({ peerId: "conv:1349360", kind: "dm", senderName: "Ada Bot", turns: 3, minutes: 1, outcome: "protected" }));

  // Held: the breaker's own entry, cut short by hand an hour after it was set.
  const mutedAt = new Date(NOW - 2 * HOUR).toISOString();
  const until = new Date(NOW - HOUR).toISOString();
  const h = breakerSetup({ file: { version: 1, conversations: { 1349360: { kind: "dm", mutedAt, until, by: "twist-loop-breaker", reason: "x" } }, threads: {} } });
  assert.equal(await h.trip(), true);
  assert.equal(await h.trip(), true);
  assert.equal(h.alerts.length, 1);
  const hw = wakesOf(h.dir);
  assert.equal(hw.length, 1);
  assertContractRow(hw[0]);
  assert.deepEqual([hw[0].facts.outcome, hw[0].facts.lever, hw[0].facts.lever_args], ["held", "propose", {}]);
  assert.equal(h.alerts[0].text, loopAlertText({ peerId: "conv:1349360", kind: "dm", senderName: "Ada Bot", turns: 3, minutes: 1, outcome: "held", heldSince: until }));
});

test("loop breaker: a peer already muted by someone else gets no undoable lever", async () => {
  const entry = { kind: "dm", mutedAt: new Date(NOW - HOUR).toISOString(), until: null, by: "spend-guard", reason: "spend" };
  const s = breakerSetup({ file: { version: 1, conversations: { 1349360: entry }, threads: {} } });
  assert.equal(await s.trip(), false);
  const [w] = wakesOf(s.dir);
  assertContractRow(w);
  assert.deepEqual([w.facts.outcome, w.facts.lever, w.facts.lever_args], ["muted", "propose", {}]);
  const tripAt = NOW + 2000;
  assert.equal(s.alerts[0].text, loopAlertText({ peerId: "conv:1349360", kind: "dm", senderName: "Ada Bot", turns: 3, minutes: 1, outcome: "muted", untilMs: tripAt + 6 * HOUR }));
});

test("loop breaker: a memory-only mute gets no undoable lever", async () => {
  const s = breakerSetup({ mutePath: null });
  assert.equal(await s.trip(), false);
  const [w] = wakesOf(s.dir);
  assertContractRow(w);
  assert.deepEqual([w.facts.outcome, w.facts.lever, w.facts.lever_args], ["memory-only", "propose", {}]);
  const tripAt = NOW + 2000;
  assert.equal(
    s.alerts[0].text,
    loopAlertText({ peerId: "conv:1349360", kind: "dm", senderName: "Ada Bot", turns: 3, minutes: 1, outcome: "memory-only", untilMs: tripAt + 6 * HOUR, why: "no mute file (OPENCLAW_STATE_DIR is unset)" }),
  );
});

test("loop breaker: a fault in the wake path changes nothing else", async () => {
  const thrower = breakerSetup({ appendWake: () => { throw new Error("disk on fire"); } });
  assert.equal(await thrower.trip(), false, "the tripping turn is still blocked");
  assert.equal(thrower.alerts.length, 1);
  assert.ok(thrower.logs.some((l) => /urgent wake not written for conv:1349360: Error: disk on fire/.test(l)));
  assert.ok(!thrower.logs.some((l) => /loop breaker failed/.test(l)));

  const badResult = breakerSetup({ notify: async () => ({ messageId: "1", get dm() { throw new Error("getter"); } }) });
  assert.equal(await badResult.trip(), false);
  assert.equal(badResult.alerts.length, 1);
  assert.ok(badResult.logs.some((l) => /urgent wake not written/.test(l)));

  const file = join(tmp(), "not-a-dir");
  writeFileSync(file, "x");
  const unwritable = breakerSetup({ env: { OPENCLAW_STATE_DIR: file } });
  assert.equal(await unwritable.trip(), false);
  assert.equal(unwritable.alerts.length, 1);
  assert.ok(unwritable.logs.some((l) => l === "urgent wake not written for conv:1349360"));
});

test("loop breaker: the wake goes where its env says", async () => {
  const env = { OPENCLAW_STATE_DIR: "/somewhere" };
  const seen = [];
  const s = breakerSetup({ env, appendWake: (row, opts) => { seen.push({ row, opts }); return true; } });
  assert.equal(await s.trip(), false);
  assert.equal(seen.length, 1);
  assert.equal(seen[0].opts.env, env, "the breaker's own env, not process.env");
  const tripAt = NOW + 2000;
  assert.equal(seen[0].opts.nowMs, tripAt);
  assert.deepEqual([seen[0].row.id, seen[0].row.at], [`8:twist:conv:1349360:${tripAt}`, new Date(tripAt).toISOString()]);
  assert.equal(s.logs.filter((l) => /urgent wake not written/.test(l)).length, 0);
});

test("createCriticalNotifier: the post's id, whether it was a DM, or null after the fallback", async () => {
  const fallbacks = [];
  const logs = [];
  const make = (post) => createCriticalNotifier({ post, fallback: async (t) => { fallbacks.push(t); }, log: (l) => logs.push(l), to: "conv:1367817" });
  assert.deepEqual(await make(async () => ({ messageId: "7", kind: "conv" }))("hi"), { messageId: "7", dm: true });
  assert.deepEqual(await make(async () => ({ messageId: "8", kind: "thread" }))("hi"), { messageId: "8", dm: false });
  assert.equal(fallbacks.length, 0);
  assert.equal(await make(async () => { throw new Error("503"); })("rejected"), null);
  assert.equal(await make(() => { throw new Error("bad target"); })("thrown"), null);
  assert.deepEqual(fallbacks, ["rejected", "thrown"]);
  assert.deepEqual(logs, [
    "critical alert to conv:1367817 failed, sending it to the ops thread instead: Error: 503",
    "critical alert to conv:1367817 failed, sending it to the ops thread instead: Error: bad target",
  ]);
});

// ---- The bot filter: bots.json, and no wake for a drop (Task 3; twist-plugin-402) ----

function botSetup({ users = [{ id: 2601, bot: true }, { id: 77, bot: true }, { id: 5 }] } = {}) {
  const dir = tmp();
  const clock = { t: NOW };
  const state = { users, fail: false };
  const client = { getWorkspaceUsers: async () => { if (state.fail) throw new Error("503"); return state.users; } };
  const logs = [];
  const bots = createBotSenders({ client, log: (m) => logs.push(m), now: () => clock.t, env: { OPENCLAW_STATE_DIR: dir } });
  return { dir, clock, state, bots, logs, botsPath: join(dir, "urgent", "bots.json") };
}

test("bot filter: bots.json after a good lookup only", async () => {
  const s = botSetup();
  await s.bots.prime([5]);
  assert.deepEqual(JSON.parse(readFileSync(s.botsPath, "utf8")), { at: new Date(NOW).toISOString(), ids: ["2601", "77"] });
  const firstIno = statSync(s.botsPath).ino;
  const before = readFileSync(s.botsPath);
  s.state.fail = true;
  s.clock.t += USERS_TTL_MS;
  await s.bots.prime([5]);
  assert.ok(s.logs.some((l) => /bot-sender lookup failed/.test(l)), "the lookup did run and fail");
  assert.deepEqual(readFileSync(s.botsPath), before, "a failed lookup leaves the last good file");
  s.state.fail = false;
  s.state.users = [{ id: 9, bot: true }];
  s.clock.t += MISS_REFRESH_MS;
  await s.bots.prime([5]);
  assert.deepEqual(JSON.parse(readFileSync(s.botsPath, "utf8")).ids, ["9"]);
  assert.notEqual(statSync(s.botsPath).ino, firstIno, "replaced by rename, not rewritten in place");
  assert.deepEqual(readdirSync(join(s.dir, "urgent")), ["bots.json"]);
});

test("bot filter: a drop writes no wake, for any sender, peer or time; the drop log keeps its rhythm", () => {
  const s = botSetup();
  const drop = (senderId, senderName, peerId = "conv:1349360") => s.bots.noteDropped({ id: `m${s.clock.t}`, peerId, senderId, senderName });
  drop(2601, "Ada");
  drop(77, "Zap");
  drop(2601, undefined, "thread:5");
  s.clock.t = NOW + 60_000;
  drop(2601, "Ada", "thread:5");
  s.clock.t = NOW + 30 * 60_000 - 1;
  drop(2601, "Ada");
  s.clock.t = NOW + 30 * 60_000;
  drop(2601, "Ada", "thread:9");
  s.clock.t = NOW + 6 * HOUR;
  drop(2601, "Ada");
  // The 0.6.0 filter wrote one signal-8 wake per sender per 30 minutes here (four of them):
  // nothing under urgent/ at all now, since bots.json is only written by a lookup.
  assert.equal(existsSync(join(s.dir, "urgent")), false);
  // One drop line per sender per minute: Ada's at 0, 1:00, 29:59.999 and 6:00:00 are logged,
  // the one at 30:00 (1 ms after a logged line) is counted into the next; Zap's once.
  assert.equal(s.logs.filter((l) => /^dropped .* from bot Ada/.test(l)).length, 4);
  assert.equal(s.logs.filter((l) => /^dropped .* from bot Zap/.test(l)).length, 1);
  assert.ok(s.logs.some((l) => /\(\+1 more since the last line\)$/.test(l)));
});

test("each wake reads the clock once: its id, time and day file agree under a ticking clock", async () => {
  // Every now() call moves the clock 1 ms, so a second read would show in the row.
  const tick = (start) => { let t = start; return () => t++; };
  const seen = [];
  const mutes = createMuteList({ path: null, log: () => {}, now: () => NOW });
  const breaker = createLoopBreaker({
    mutes,
    notify: async () => ({ messageId: "1", dm: true }),
    config: LB_CONFIG,
    log: () => {},
    now: tick(NOW),
    env: { OPENCLAW_STATE_DIR: "/x" },
    failureSink: () => {},
    appendWake: (row, opts) => { seen.push({ row, opts }); return true; },
  });
  for (let i = 0; i < 3; i++) await breaker.admit({ id: `t${i}`, kind: "conv", peerId: "conv:1", senderId: 1, senderName: "A" }, { kind: "dm" });
  assert.equal(seen.length, 1);
  const { row, opts } = seen[0];
  assert.equal(row.id, `8:twist:conv:1:${Date.parse(row.at)}`);
  assert.equal(opts.nowMs, Date.parse(row.at));

});

// ---- twist-plugin-402: a dropped bot message is the filter working, not a loop ----

// The event (2026-11-30 to 2026-12-03): Ada Bot posted team-membership notices into its DM with
// the bot, a conversation Spend Guard had already muted, and the bot never replied. Each notice
// was dropped by the bot filter, and each drop wrote a signal-8 floor wake, so Hugh got an
// Urgent DM per notice. Replayed here through the real producer, mute list and bot filter with
// shape-only content: four notices, each more than 30 minutes after the last.
test("twist-plugin-402: Ada notices in a muted DM with no reply write no wake and queue nothing", async () => {
  const { createProducer } = await import("../src/producer.js");
  const { createQueueStore } = await import("../src/queue.js");
  const { createCursorStore } = await import("../src/state.js");
  const { ADA_BOT_USER_ID } = await import("../src/bot-senders.js");
  const dir = tmp();
  const env = { OPENCLAW_STATE_DIR: dir };
  const CONV = 1349360;
  const SELF = 634870;
  const mutePath = join(dir, "twist-muted.json");
  const entry = { kind: "dm", reason: "spend", mutedAt: "2026-11-10T18:02:00Z", until: null, by: "spend-guard" };
  writeFileSync(mutePath, JSON.stringify({ version: 1, conversations: { [CONV]: entry }, threads: {} }));
  const clock = { t: Date.parse("2026-11-30T15:00:00Z") };
  const logs = [];
  const msgs = [];
  const client = {
    getUnreadConversations: async () => [{ conversation_id: CONV }],
    getUnreadThreads: async () => [],
    getConversationMessages: async (_id, opts = {}) =>
      opts.fromObjIndex == null ? msgs.slice(-(opts.limit ?? 30)) : msgs.filter((m) => m.obj_index >= opts.fromObjIndex).slice(0, opts.limit ?? 30),
    getWorkspaceUsers: async () => [{ id: ADA_BOT_USER_ID, bot: true }, { id: SELF, bot: true }, { id: 427360 }],
  };
  const bots = createBotSenders({ client, log: (m) => logs.push(m), now: () => clock.t, env });
  const mutes = createMuteList({ path: mutePath, log: (m) => logs.push(m), now: () => clock.t });
  const queue = createQueueStore(join(dir, "queue.json"));
  const cursors = createCursorStore(join(dir, "cursors.json"));
  await queue.load();
  await cursors.load();
  // The conversation already has history up to obj_index 9, so every notice below is fresh.
  await cursors.setCursor("conversations", CONV, 9);
  const producer = createProducer({
    client, queue, cursors, botUserId: SELF, freshSinceTs: 0, now: () => clock.t, log: (m) => logs.push(m),
    botSenders: bots, mutes,
  });
  const notices = ["2026-11-30T15:00:00Z", "2026-12-01T14:00:00Z", "2026-12-01T16:00:00Z", "2026-12-03T10:00:00Z"];
  for (const [i, at] of notices.entries()) {
    clock.t = Date.parse(at);
    msgs.push({ id: 9000 + i, obj_index: 10 + i, creator: ADA_BOT_USER_ID, creator_name: "Ada Bot", posted_ts: clock.t / 1000, content: "a member was added to the team" });
    await producer.pollOnce();
  }
  // No wake on any day: only bots.json is in the urgent directory.
  assert.deepEqual(readdirSync(join(dir, "urgent")), ["bots.json"]);
  for (const day of ["2026-11-30", "2026-12-01", "2026-12-03"]) assert.deepEqual(wakesOf(dir, day), []);
  // Still dropped, never queued, and the cursor walks past every notice.
  assert.equal(queue.itemsInState("queued").length, 0);
  assert.equal(cursors.getCursor("conversations", CONV), 13);
  assert.equal(logs.filter((l) => /^dropped conv-msg:900\d from bot Ada Bot \(2601\) in conv:1349360/.test(l)).length, 4);
});
