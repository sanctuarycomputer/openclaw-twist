// twist-plugin-680: what the plugin has read and queued survives a boot. openclaw runs a plugin from a copy it makes
// anew at each boot and deletes the old copy, so each boot here is a new process on a new copy of this plugin, over
// one $OPENCLAW_STATE_DIR, and the last boot ends with SIGKILL. Twist is a fake that outlives the boots.
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import module from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

const skip = typeof module.registerHooks === "function" ? false : "needs node:module registerHooks (Node >=22.15)";
const PLUGIN = fileURLToPath(new URL("..", import.meta.url));
const BOOT = fileURLToPath(new URL("./helpers/boot.mjs", import.meta.url));
const BOT = 22;
const HUMAN = 33;
const HOUR = 3600;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(what, test, ms = 8_000) {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(20)) if (await test()) return;
  assert.fail(`timed out: ${what}`);
}

/** Twist with one DM (conversation 77) and one thread (88), whose posts count as unread past `readTo`. */
async function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), "twist-680-"));
  const state = join(dir, "state");
  mkdirSync(state);
  const dm = [], comments = [], turns = [], writes = [], held = new Set(), silent = new Set();
  let threadRead = -1;
  const push = (rows, id, creator, content, agoS = 0) => rows.push({ id, obj_index: rows.length, creator, creator_name: creator === BOT ? "Bot" : "Ann", content, posted_ts: Math.floor(Date.now() / 1000) - agoS });
  const say = (rows, id, agoS) => push(rows, id, HUMAN, "[Bot](twist-mention://22) hello", agoS);
  const after = (rows, q) => (q.get("order_by") === "asc" ? rows.filter((r) => r.obj_index >= Number(q.get("from_obj_index"))) : [...rows].reverse()).slice(0, Number(q.get("limit")));
  const server = createServer((req, res) => {
    let raw = "";
    req.on("data", (d) => (raw += d));
    req.on("end", () => {
      const u = new URL(req.url, "http://x");
      const q = u.searchParams;
      const body = raw ? JSON.parse(raw) : {};
      const json = (o) => res.end(JSON.stringify(o));
      const turn = /^\/turn\/(.*)/.exec(u.pathname)?.[1];
      if (turn) {
        turns.push(turn);
        if (!held.has(turn)) res.end(silent.has(turn) ? "" : `answer to ${turn}`);
        return; // a held turn is still running when the box stops
      }
      const api = u.pathname.replace("/api/v3/", "");
      if (req.method === "POST" && api !== "threads/mark_read") writes.push(`${api} ${JSON.stringify(body)}`);
      switch (api) {
        case "workspaces/get_users": return json([{ id: BOT, bot: true }, { id: HUMAN, bot: false }]);
        case "conversations/get_unread": return json(dm.length ? [{ conversation_id: 77 }] : []);
        case "threads/get_unread": return json(comments.some((c) => c.obj_index > threadRead) ? [{ thread_id: 88, channel_id: 5, direct_mention: true }] : []);
        case "conversations/getone": return json({ id: 77, user_ids: [BOT, HUMAN] });
        case "threads/getone": return json({ id: 88, channel_id: 5, title: "T", creator: BOT, posted_ts: 1 });
        case "conversation_messages/get": return json(after(dm, q));
        case "comments/get": return json(after(comments, q));
        case "threads/mark_read": threadRead = Math.max(threadRead, body.obj_index); return json({});
        case "conversation_messages/add": push(dm, 9000 + dm.length, BOT, body.content); return json(dm.at(-1));
        case "comments/add": push(comments, 9000 + comments.length, BOT, body.content); return json(comments.at(-1));
        default: return json({});
      }
    });
  });
  await new Promise((r) => server.listen(0, "127.0.0.1", r));

  let child, copy;
  const boots = [];
  const stop = async () => {
    if (child && child.exitCode === null && child.signalCode === null) {
      const gone = new Promise((r) => child.once("exit", r));
      child.kill("SIGKILL");
      await gone;
    }
    if (copy) rmSync(copy, { recursive: true, force: true }); // openclaw or bootstrap deletes the old copy
  };
  const boot = async () => {
    await stop();
    copy = join(state, "tmp/plugin-captures", String(boots.length), "twist");
    mkdirSync(copy, { recursive: true });
    cpSync(join(PLUGIN, "package.json"), join(copy, "package.json"));
    cpSync(join(PLUGIN, "src"), join(copy, "src"), { recursive: true });
    const me = { out: "" };
    boots.push(me);
    child = spawn(process.execPath, [BOOT, copy], {
      env: { PATH: process.env.PATH, OPENCLAW_STATE_DIR: state, FAKE_TWIST: `http://127.0.0.1:${server.address().port}` },
      stdio: ["ignore", "pipe", "pipe"],
    });
    for (const s of [child.stdout, child.stderr]) s.on("data", (d) => (me.out += d));
    const proc = child;
    await until("the plugin polls", () => {
      assert.equal(proc.exitCode, null, `the boot ended: ${me.out}`);
      return me.out.includes("polling workspace");
    });
    return me;
  };
  t.after(async () => {
    await stop();
    server.closeAllConnections();
    server.close();
    rmSync(dir, { recursive: true, force: true });
  });
  const read = (f) => (existsSync(join(state, "twist-inbox", f)) ? JSON.parse(readFileSync(join(state, "twist-inbox", f), "utf8")) : null);
  /** The state of one row, in whichever queue.json there is: the folder or a copy. */
  const rowState = (id) => {
    const files = readdirSync(state, { recursive: true }).filter((f) => f.endsWith("queue.json"));
    return files.map((f) => JSON.parse(readFileSync(join(state, f), "utf8")).items[id]?.state).find(Boolean);
  };
  const botSays = (rows, id, agoS) => push(rows, id, BOT, "a post of the bot's", agoS);
  return { botSays, signal: (name) => child.kill(name), rowState, threadRead: () => threadRead, state, dm, comments, turns, writes, held, silent, say, boot, stop, read };
}

describe("680: a restart", { concurrency: 3, skip }, () => {
test("680: cursors and queue are saved outside the copy while the plugin runs, and change with each message", async (t) => {
  const s = await setup(t);
  await s.boot();
  s.say(s.dm, 501, 0);
  await until("the first DM is saved as done", () => s.read("queue.json")?.items["conv-msg:501"]?.state === "done");
  const cursor = s.read("cursors.json").conversations["77"];
  assert.ok(cursor >= 0, `cursor ${cursor}`);
  s.say(s.dm, 502, 0);
  await until("the second DM is saved as done", () => s.read("queue.json").items["conv-msg:502"]?.state === "done");
  await until("the cursor moves on", () => s.read("cursors.json").conversations["77"] > cursor);
});

test("680: a DM sent during a stop of 3 hours is answered after it, and an older one is not", async (t) => {
  const s = await setup(t);
  s.say(s.dm, 501, 4 * HOUR); // before the bot first saw this DM: backlog
  await s.boot();
  await until("the first boot sets 501 aside", () => s.rowState("conv-msg:501") === "skipped");
  await s.stop();
  s.say(s.dm, 502, 3 * HOUR);
  await s.boot();
  await until("502 gets its turn", () => s.turns.includes("502"));
  await sleep(500);
  assert.deepEqual(s.turns, ["502"]);
});

test("680: a DM sent during a short stop is answered once", async (t) => {
  const s = await setup(t);
  await s.boot();
  await s.stop();
  s.say(s.dm, 501, 5);
  await s.boot();
  await until("501 gets its turn", () => s.turns.includes("501"));
  await sleep(500);
  assert.deepEqual(s.turns, ["501"]);
});

test("680: a mention queued behind a running turn when the box stops gets its turn after the boot", async (t) => {
  const s = await setup(t);
  await s.boot();
  s.held.add("601");
  s.say(s.comments, 601, 0);
  await until("601's turn runs", () => s.turns.includes("601"));
  s.say(s.comments, 602, 0);
  await until("602 is queued, and the thread is marked read past it", () => s.threadRead() >= 1);
  await s.stop();
  s.held.clear();
  s.turns.length = 0;
  await s.boot();
  await until("602 gets its turn", () => s.turns.includes("602"));
  await sleep(500);
  assert.deepEqual(s.turns, ["601", "602"], "each once, in order");
});

// openclaw ends a turn it cuts off at a stop as it ends a turn that chose to say nothing: no error, no reply. If it had
// not claimed the message yet, nothing but this plugin's queue knows that it is still to be answered.
test("680: a DM whose turn ended with nothing posted just before the box stopped is answered once after the boot", async (t) => {
  const s = await setup(t);
  await s.boot();
  s.silent.add("501");
  s.botSays(s.dm, 500, 60); // before 501, so no answer to it
  s.say(s.dm, 501, 0);
  await until("501's turn has ended and is saved", () => {
    const row = s.read("queue.json")?.items["conv-msg:501"];
    return row?.state === "done" || row?.endedSilentAt > 0;
  });
  await s.stop();
  s.silent.clear();
  await s.boot();
  await until("501 is answered after the boot", () => s.writes.some((w) => w.includes("answer to 501")));
  await until("501 is saved as done", () => s.rowState("conv-msg:501") === "done");
  await sleep(500);
  assert.deepEqual(s.turns, ["501", "501"]);
  assert.equal(s.writes.filter((w) => w.includes("answer to 501")).length, 1);
});

test("680: a DM the bot has posted in since its turn began is taken as answered after the boot", async (t) => {
  const s = await setup(t);
  await s.boot();
  s.held.add("501");
  s.say(s.dm, 501, 0);
  await until("501's turn runs", () => s.turns.includes("501"));
  s.botSays(s.dm, 9001, 0); // the answer went out, and the box stopped before the row was saved
  await s.stop();
  s.held.clear();
  await s.boot();
  await until("501 is saved as done", () => s.rowState("conv-msg:501") === "done");
  await sleep(500);
  assert.deepEqual(s.turns, ["501"]);
});

test("680: a message already answered is not given a second turn after a boot", async (t) => {
  const s = await setup(t);
  await s.boot();
  s.say(s.dm, 501, 0);
  await until("501 is answered", () => s.rowState("conv-msg:501") === "done");
  await s.boot();
  s.say(s.dm, 502, 0);
  await until("502 gets its turn", () => s.turns.includes("502"));
  await sleep(500);
  assert.deepEqual(s.turns, ["501", "502"]);
});

test("680: September's files in twist-state are left alone, and nothing is posted for them", async (t) => {
  const s = await setup(t);
  const old = join(s.state, "twist-state");
  mkdirSync(old);
  const ts = Math.floor(Date.now() / 1000) - 86 * 24 * HOUR;
  const row = (id, state, attempts) => ({ id: `thread-comment:${id}`, kind: "thread", peerId: "thread:88", threadId: 88, channelId: 5, messageId: id, objIndex: 0, senderId: HUMAN, senderName: "Ann", content: "[Bot](twist-mention://22) old", postedTs: ts, state, attempts, claimedAt: ts * 1000, enqueuedAt: ts * 1000, nextAttemptAt: 0 });
  const queue = JSON.stringify({ items: { "thread-comment:1": row(1, "processing", 6), "thread-comment:2": row(2, "processing", 1), "thread-comment:3": row(3, "queued", 0) }, tombstones: [] });
  writeFileSync(join(old, "queue.json"), queue);
  writeFileSync(join(old, "cursors.json"), '{"threads":{"88":0},"conversations":{"77":0}}');
  await s.boot();
  await sleep(1000);
  assert.deepEqual(s.writes, []);
  assert.deepEqual(s.turns, []);
  assert.equal(readFileSync(join(old, "queue.json"), "utf8"), queue);
  assert.deepEqual(readdirSync(old).sort(), ["cursors.json", "queue.json"]);
});

test("680: a queue that can't be saved is one error line, however many polls fail", async (t) => {
  const s = await setup(t);
  const inbox = join(s.state, "twist-inbox");
  const me = await s.boot();
  rmSync(inbox, { recursive: true, force: true });
  writeFileSync(inbox, ""); // a file where the folder goes: every write fails, for root too
  s.say(s.dm, 501, 0);
  await until("three polls fail", () => (me.out.match(/conv sweep 77 failed/g) ?? []).length >= 3);
  const errors = me.out.split("\n").filter((l) => l.startsWith("error "));
  assert.equal(errors.length, 1, errors.join("\n"));
  assert.match(errors[0], /cannot save .*twist-inbox\/queue\.json: /);
});

test("680: after a hot reload in the same process, the error line goes to the new start's log", async (t) => {
  const s = await setup(t);
  const inbox = join(s.state, "twist-inbox");
  const me = await s.boot();
  s.signal("SIGUSR2");
  await until("the channel starts again", () => (me.out.match(/polling workspace/g) ?? []).length === 2);
  rmSync(inbox, { recursive: true, force: true });
  writeFileSync(inbox, "");
  s.say(s.dm, 501, 0);
  await until("a poll fails", () => me.out.includes("conv sweep 77 failed"));
  assert.match(me.out, /^error-after-reload .*cannot save .*queue\.json/m);
});
});
