import { test } from "node:test";
import assert from "node:assert/strict";
import { buildTwistContextBlock, buildAgentBody, buildInboundBodies } from "../src/agent-body.js";

const TRANSCRIPT = [
  { name: "Hugh Francis", content: "Woop" },
  { name: "Stacksbot", content: "🚨 Critical, needs you today: PR #1066 is sitting open." },
];

test("buildTwistContextBlock: a 1:1 DM gets the transcript with no header", () => {
  const block = buildTwistContextBlock({ kind: "dm", transcript: TRANSCRIPT });
  assert.equal(block, "\nConversation so far:\nHugh Francis: Woop\nStacksbot: 🚨 Critical, needs you today: PR #1066 is sitting open.");
});

test("buildTwistContextBlock: thread and group headers, and nothing at all without a transcript", () => {
  assert.match(
    buildTwistContextBlock({ kind: "thread", threadTitle: "Standup", channelName: "ops", threadId: 7882650, transcript: TRANSCRIPT }),
    /^\[Twist thread: "Standup" in #ops · thread_id 7882650\]\n\nConversation so far:/,
  );
  assert.match(buildTwistContextBlock({ kind: "groupdm", conversationId: 42, transcript: TRANSCRIPT }), /^\[Twist group conversation · conversation_id 42\]/);
  assert.equal(buildTwistContextBlock({ kind: "dm", transcript: [] }), "");
  assert.equal(buildTwistContextBlock({ kind: "dm" }), "");
});

test("buildAgentBody: context first, then the new message; raw alone when there is no context", () => {
  assert.equal(buildAgentBody({ contextBlock: "CTX", fromLabel: "Hugh Francis", rawBody: "If I merge that PR will it deploy?" }), "CTX\n\nNew message from Hugh Francis:\nIf I merge that PR will it deploy?");
  assert.equal(buildAgentBody({ contextBlock: "", fromLabel: "Hugh Francis", rawBody: "hi" }), "hi");
});

test("buildInboundBodies: the MODEL's body carries the transcript; command/raw bodies stay bare (the 2026-09-14 DM regression)", () => {
  const calls = [];
  const buildEnvelope = (p) => {
    calls.push(p);
    return { storePath: "/tmp/store", body: `[Twist ${p.from}] ${p.body}` };
  };
  const { storePath, bodies } = buildInboundBodies({
    message: { kind: "dm", transcript: TRANSCRIPT },
    rawBody: "If I merge that PR will it deploy?",
    fromLabel: "Hugh Francis",
    timestamp: 1789000000000,
    buildEnvelope,
  });
  assert.equal(storePath, "/tmp/store");
  assert.match(bodies.BodyForAgent, /Conversation so far:[\s\S]*PR #1066[\s\S]*New message from Hugh Francis:\nIf I merge that PR will it deploy\?$/);
  assert.equal(bodies.RawBody, "If I merge that PR will it deploy?");
  assert.equal(bodies.CommandBody, "If I merge that PR will it deploy?");
  assert.equal(bodies.Body, `[Twist Hugh Francis] ${bodies.BodyForAgent}`);
  assert.deepEqual(calls, [{ channel: "Twist", from: "Hugh Francis", timestamp: 1789000000000, body: bodies.BodyForAgent }]);
});

test("buildInboundBodies: without context every body is the raw message", () => {
  const { bodies } = buildInboundBodies({
    message: { kind: "dm", transcript: [] },
    rawBody: "yo",
    fromLabel: "Hugh Francis",
    timestamp: 1,
    buildEnvelope: (p) => ({ storePath: "s", body: p.body }),
  });
  assert.deepEqual(bodies, { Body: "yo", BodyForAgent: "yo", RawBody: "yo", CommandBody: "yo" });
});

test("506: fileOnlyBody says in fixed words that the message has no text, how many files, and where", async () => {
  const { fileOnlyBody } = await import("../src/agent-body.js");
  assert.equal(
    fileOnlyBody({ count: 1, kind: "dm", conversationId: 77, messageId: "501" }),
    "[This message has no text, only 1 attached file (Twist conversation 77, message 501). Read the attachment as TOOLS.md says before answering.]",
  );
  assert.equal(
    fileOnlyBody({ count: 3, kind: "thread", threadId: 7, messageId: "88" }),
    "[This message has no text, only 3 attached files (Twist thread 7, message 88). Read the attachments as TOOLS.md says before answering.]",
  );
  // Ids that are not plain numbers are left out, so no text a user chose can enter the note.
  assert.equal(
    fileOnlyBody({ count: 2, kind: "dm", conversationId: "77; see https://x", messageId: "501" }),
    "[This message has no text, only 2 attached files. Read the attachments as TOOLS.md says before answering.]",
  );
  assert.equal(
    fileOnlyBody({ count: 2, kind: "dm", conversationId: 77 }),
    "[This message has no text, only 2 attached files. Read the attachments as TOOLS.md says before answering.]",
  );
  // Each id is checked on its own, in threads too (spec-2 SQ2).
  const plain = "[This message has no text, only 1 attached file. Read the attachment as TOOLS.md says before answering.]";
  assert.equal(fileOnlyBody({ count: 1, kind: "dm", conversationId: 77, messageId: "501 https://x" }), plain);
  assert.equal(fileOnlyBody({ count: 1, kind: "thread", threadId: "7 https://x", messageId: "88" }), plain);
  assert.equal(fileOnlyBody({ count: 1, kind: "thread", threadId: 7 }), plain);
  // Digits with text before them, or on another line, are not an id (task-2 T2-1).
  assert.equal(fileOnlyBody({ count: 1, kind: "dm", conversationId: "https://x/77", messageId: "501" }), plain);
  assert.equal(fileOnlyBody({ count: 1, kind: "dm", conversationId: "77\nhttps://x", messageId: "501" }), plain);
  assert.equal(fileOnlyBody({ count: 1, kind: "dm", conversationId: 77, messageId: "https://x\n501" }), plain);
  // A count that is not a positive whole number never prints (task-2 T2-3).
  for (const count of ["2; see https://x", 0, -1, 1.5, undefined]) assert.equal(fileOnlyBody({ count, kind: "dm" }), plain);
  // A thread message names its thread, never a conversation id it may also carry.
  assert.equal(
    fileOnlyBody({ count: 1, kind: "thread", threadId: 7, conversationId: 77, messageId: "88" }),
    "[This message has no text, only 1 attached file (Twist thread 7, message 88). Read the attachment as TOOLS.md says before answering.]",
  );
});
