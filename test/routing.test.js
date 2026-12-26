import { test } from "node:test";
import assert from "node:assert/strict";
import {
  isCronMetaRecap,
  parseTarget,
  resolveOutboundTarget,
  cleanTwistMarkup,
  buildTranscript,
  stripPreHeaderNarration,
  isBareCronFailureAlert,
  fastAckDecision,
  isIncompleteTurnFallback,
  stripIncompleteTurnFallback,
  turnDeliveryVerdict,
  classifyConversation,
  shouldRespondToConversation,
  shouldRespondToThread,
  isSelfAuthored,
  contentMentionsBot,
  newInboundItems,
  advanceCursor,
  firstSightCursor,
  routingPeer,
  channelDefaultRecipients,
  replyAudience,
  threadFallbackAudience,
} from "../src/routing.js";

const BOT = 634870; // Stacksbot

test("classifyConversation: 2 participants is a 1:1 DM, more is a group", () => {
  assert.equal(classifyConversation(2), "dm");
  assert.equal(classifyConversation(3), "groupdm");
  assert.equal(classifyConversation(8), "groupdm");
});

test("1:1 DM responds regardless of mention; group DM only on mention", () => {
  assert.equal(shouldRespondToConversation({ kind: "dm", directMention: false }), true);
  assert.equal(shouldRespondToConversation({ kind: "groupdm", directMention: false }), false);
  assert.equal(shouldRespondToConversation({ kind: "groupdm", directMention: true }), true);
});

test("thread responds only when directly mentioned", () => {
  assert.equal(shouldRespondToThread({ directMention: false }), false);
  assert.equal(shouldRespondToThread({ directMention: true }), true);
});

test("self-loop guard: Stacksbot's own posts are ignored", () => {
  assert.equal(isSelfAuthored(634870, BOT), true);
  assert.equal(isSelfAuthored("634870", BOT), true);
  assert.equal(isSelfAuthored(427360, BOT), false);
});

test("parseTarget parses thread/conv targets and aliases, rejects bad ones", () => {
  assert.deepEqual(parseTarget("thread:123"), { kind: "thread", id: "123" });
  assert.deepEqual(parseTarget("conv:456"), { kind: "conv", id: "456" });
  assert.deepEqual(parseTarget("twist:thread:789"), { kind: "thread", id: "789" });
  // aliases for conversations
  assert.deepEqual(parseTarget("conversation:1367817"), { kind: "conv", id: "1367817" });
  assert.deepEqual(parseTarget("twist:conversation:1367817"), { kind: "conv", id: "1367817" });
  assert.deepEqual(parseTarget("dm:42"), { kind: "conv", id: "42" });
  // bare id defaults to conversation
  assert.deepEqual(parseTarget("1367817"), { kind: "conv", id: "1367817" });
  assert.deepEqual(parseTarget("twist:1367817"), { kind: "conv", id: "1367817" });
  assert.throws(() => parseTarget("user:1"));
  assert.throws(() => parseTarget("thread:"));
});

test("buildTranscript excludes the trigger and keeps the other items in order", () => {
  const items = [
    { id: 1, creator_name: "Hugh", content: "https://github.com/org/repo" },
    { id: 2, creator_name: "Hugh", content: "need creds, how?" },
  ];
  // trigger = the latest (id 2) → transcript carries the earlier link message
  assert.deepEqual(buildTranscript(items, 2), [{ name: "Hugh", content: "https://github.com/org/repo" }]);
  // single message (only the trigger) → empty transcript
  assert.deepEqual(buildTranscript([{ id: 2, creator_name: "Hugh", content: "x" }], 2), []);
  // respects the limit (last N excluding trigger)
  const many = Array.from({ length: 20 }, (_, i) => ({ id: i, creator_name: "U", content: String(i) }));
  assert.equal(buildTranscript(many, 19, 5).length, 5);
  assert.deepEqual(buildTranscript(undefined, 1), []);
});

test("stripPreHeaderNarration drops leaked run narration before a report header", () => {
  const header = "# Observations Digest Job via [Stacksbot](https://app.notion.com/p/390131fea2c7811c9557cda134dccd30)";
  const body = `${header}\n\n*last 24h*\n\n- item one`;

  // Leaked preamble before the header is dropped; report survives intact.
  const leaked = `I now have the observations data. Let me compose the digest.\n\nBased on the query results, I have 20 observations.\n\n${body}`;
  assert.equal(stripPreHeaderNarration(leaked), body);

  // Header already first → untouched.
  assert.equal(stripPreHeaderNarration(body), body);

  // No report header at all (ordinary conversational reply) → untouched.
  const chat = "Sounds good — I'll get that vetting run started now.";
  assert.equal(stripPreHeaderNarration(chat), chat);

  // Header inside a fenced code block does not count as a report header.
  const quoted = "Here's what the report format looks like:\n```\n# Recall Skill via [Stacksbot](https://x)\n```\ndone";
  assert.equal(stripPreHeaderNarration(quoted), quoted);

  // Only whitespace before the header → normalized to header-first.
  assert.equal(stripPreHeaderNarration(`\n\n${body}`), body);

  // Empty/nullish input passes through.
  assert.equal(stripPreHeaderNarration(""), "");
});

test("stripPreHeaderNarration fence tracking: mismatched closers and indented pseudo-fences", () => {
  const header = "# Recall Skill via [Stacksbot](https://x)";

  // A ~~~ line inside a backtick fence does NOT close it (CommonMark: closers must
  // match the opening character) — the header stays quoted, nothing is stripped.
  const tildeInside = "look at this format:\n```\n~~~\n" + header + "\n```\ndone";
  assert.equal(stripPreHeaderNarration(tildeInside), tildeInside);

  // An indented (≥4 spaces) ``` line is content, not a fence delimiter — it must
  // not close the surrounding fence and expose the quoted header.
  const indentedInside = "before\n```\n    ```\n" + header + "\n```\nafter";
  assert.equal(stripPreHeaderNarration(indentedInside), indentedInside);

  // A properly closed fence followed by a real header outside it still strips.
  const closedThenHeader = "narration\n```\nquoted stuff\n```\n" + header + "\n\nbody";
  assert.equal(stripPreHeaderNarration(closedThenHeader), `${header}\n\nbody`);
});

// The ack is a promise that a turn is coming, so it must never outrun what we'll answer.
// Without the horizon check, a resumed container after a >24h outage acks hundreds of items
// the consumer then condemns as stale — sequential reaction calls stalling the poll, and a
// ⏳ on every one of them.
test("fastAckDecision acknowledges only what the bot will actually answer", () => {
  const HORIZON = 24 * 3600 * 1000;
  const NOW = 1_785_900_000_000;
  const SEC = NOW / 1000;
  const decide = (over) => fastAckDecision(
    { kind: "thread", content: `[Bot](twist-mention://${BOT}) hi`, postedTs: SEC - 60, firstSightBacklog: false, ...over },
    { botUserId: BOT, nowMs: NOW, replayHorizonMs: HORIZON },
  );
  assert.equal(decide({}), "ack");                                     // fresh thread mention
  assert.equal(decide({ kind: "thread-post" }), "ack");                // a thread's opening post
  assert.equal(decide({ kind: "conv" }), "ack");                       // mention in any conversation
  assert.equal(decide({ postedTs: SEC - 25 * 3600 }), "none");         // past the replay horizon
  assert.equal(decide({ firstSightBacklog: true }), "none");           // never answered
  assert.equal(decide({ content: "just chatter" }), "none");           // threads are mention-only
  assert.equal(decide({ kind: "conv", content: "any news?" }), "peer-kind"); // 1:1 DM? must classify
  // A stale DM message must not even reach the (network) classification.
  assert.equal(decide({ kind: "conv", content: "any news?", postedTs: SEC - 25 * 3600 }), "none");
  assert.equal(decide({ postedTs: undefined }), "none");               // no timestamp reads as ancient
});

// Delivered live as if it were the answer, which recorded the item `done` — a transient
// platform flake ate a user's request with no retry. The three emission sites in openclaw
// 2026.6.11 produce two standalone variants plus one that TRAILS real tool output.
const FALLBACK_SIDE_EFFECTS = "⚠️ Agent couldn't generate a response. Note: some tool actions may have already been executed — please verify before retrying.";
const FALLBACK_RETRY = "⚠️ Agent couldn't generate a response. Please try again.";

test("isIncompleteTurnFallback matches openclaw's placeholder line in every emitted form", () => {
  assert.equal(isIncompleteTurnFallback(FALLBACK_SIDE_EFFECTS), true);
  assert.equal(isIncompleteTurnFallback(FALLBACK_RETRY), true);
  assert.equal(isIncompleteTurnFallback("  ⚠️ Agent couldn't generate a response. Something new here."), true);
  assert.equal(isIncompleteTurnFallback("⚠ Agent couldn't generate a response. Please try again."), true); // no variation selector
  assert.equal(isIncompleteTurnFallback("⚠️ agent COULDN'T generate a response."), true);                  // openclaw's detector is /i
  assert.equal(isIncompleteTurnFallback("⚠️ Agent couldn’t generate a response."), true);                  // typographic apostrophe
});

// 693: recorded from openclaw 2026.12.17 (MISSING_REPLY_NOTICE_TEXT and MISSING_REPLY_SIDE_EFFECT_NOTICE_TEXT).
const NOTICE_1217 = "No answer was returned. Ask again if you still need one.";
const NOTICE_1217_SIDE_EFFECTS = `${NOTICE_1217} Note: some tool actions may have already been executed — please verify before retrying.`;

test("693: openclaw 2026.12.17's no-answer text is a placeholder, with and without its note", () => {
  assert.equal(isIncompleteTurnFallback(NOTICE_1217), true);
  assert.equal(isIncompleteTurnFallback(NOTICE_1217_SIDE_EFFECTS), true);
  assert.equal(isIncompleteTurnFallback(`  ${NOTICE_1217}\r`), true);
});

test("693: an answer that only uses those words is still posted, whole", () => {
  for (const real of [
    "No answer was returned.",
    "No answer was returned. The API timed out twice.",
    `${NOTICE_1217} I can also look it up.`,
    `${NOTICE_1217_SIDE_EFFECTS} I checked: none were.`,
    `openclaw said: ${NOTICE_1217}`,
    `> ${NOTICE_1217}`,
    NOTICE_1217.toLowerCase(),
    NOTICE_1217.slice(0, -1),
    NOTICE_1217.replaceAll(".", "!"),
    NOTICE_1217.replace(". ", ".  "),
    NOTICE_1217_SIDE_EFFECTS.replace(" Note:", " I looked again. Note:"),
    NOTICE_1217_SIDE_EFFECTS.slice(NOTICE_1217.length + 1), // the note alone
    NOTICE_1217_SIDE_EFFECTS.toLowerCase(),
    NOTICE_1217_SIDE_EFFECTS.replace(" Note:", "  Note:"),
    NOTICE_1217_SIDE_EFFECTS.slice(0, -1),
    NOTICE_1217_SIDE_EFFECTS.replace("—", "-"),
    `**${NOTICE_1217}**`,
    `**${NOTICE_1217_SIDE_EFFECTS}**`,
  ]) {
    assert.equal(isIncompleteTurnFallback(real), false, real);
    assert.deepEqual(stripIncompleteTurnFallback(real), { body: real, hadFallback: false });
  }
});

test("693: 2026.12.17's notice after real tool output is dropped and the output kept", () => {
  const output = "Found 3 open tasks:\n\n- Ship the queue\n- Fix the cursor";
  for (const notice of [NOTICE_1217, NOTICE_1217_SIDE_EFFECTS]) {
    assert.deepEqual(stripIncompleteTurnFallback(`${output}\n\n${notice}`), { body: output, hadFallback: true });
    assert.deepEqual(stripIncompleteTurnFallback(notice), { body: "", hadFallback: true });
  }
});

test("isIncompleteTurnFallback leaves real replies alone", () => {
  assert.equal(isIncompleteTurnFallback("Sure — the Q3 number is 41%."), false);
  assert.equal(isIncompleteTurnFallback("⚠️ I couldn't find that thread — can you link it?"), false);
  assert.equal(isIncompleteTurnFallback("The gateway said: ⚠️ Agent couldn't generate a response."), false); // not line-leading
  assert.equal(isIncompleteTurnFallback(""), false);
  assert.equal(isIncompleteTurnFallback(undefined), false);
});

// openclaw's third site is `terminalToolPresentation.concat("\n\n", placeholder)` — real tool
// output with the placeholder bolted on. Suppressing the whole payload there would throw away
// work the human is owed; delivering it verbatim posts the scary warning under a real answer.
test("stripIncompleteTurnFallback keeps real content and drops only the placeholder line", () => {
  const presentation = "Ran `notion.query` and found 3 open tasks:\n\n- Ship the queue\n- Fix the cursor";
  const mixed = presentation.concat("\n\n", FALLBACK_RETRY);
  assert.deepEqual(stripIncompleteTurnFallback(mixed), { body: presentation, hadFallback: true });

  // Placeholder-only payloads leave nothing behind — that's what marks the turn unanswered.
  assert.deepEqual(stripIncompleteTurnFallback(FALLBACK_SIDE_EFFECTS), { body: "", hadFallback: true });
  assert.deepEqual(stripIncompleteTurnFallback(`\n${FALLBACK_RETRY}\n`), { body: "", hadFallback: true });

  // Untouched (and returned byte-identical) when there is no placeholder at all.
  const real = "Here's the Q3 number: 41%.\n\nWant the breakdown?";
  assert.deepEqual(stripIncompleteTurnFallback(real), { body: real, hadFallback: false });
  assert.deepEqual(stripIncompleteTurnFallback(""), { body: "", hadFallback: false });
  assert.deepEqual(stripIncompleteTurnFallback(undefined), { body: "", hadFallback: false });
});

test("turnDeliveryVerdict retries only when the turn delivered NOTHING", () => {
  const fallback = { suppressed: "incomplete-turn" };
  assert.deepEqual(turnDeliveryVerdict([fallback]), { delivered: false, retry: "incomplete-turn" });
  // A post that threw is a LOST real message — the more serious reason, so it wins.
  assert.deepEqual(turnDeliveryVerdict([{ failed: true }]), { delivered: false, retry: "delivery-failed" });
  assert.deepEqual(turnDeliveryVerdict([fallback, { failed: true }]), { delivered: false, retry: "delivery-failed" });
  // Anything actually delivered: no retry, or the human gets the answer twice.
  assert.deepEqual(turnDeliveryVerdict([{ delivered: true }, fallback]), { delivered: true, retry: null });
  assert.deepEqual(turnDeliveryVerdict([{ delivered: true }, { failed: true }]), { delivered: true, retry: null });
  assert.deepEqual(turnDeliveryVerdict([{ delivered: true }]), { delivered: true, retry: null });
  // A deliberately suppressed bare cron alert IS the intended outcome, not a failed turn.
  assert.deepEqual(turnDeliveryVerdict([{ suppressed: "cron-alert" }]), { delivered: true, retry: null });
  // No payloads at all (e.g. an empty reply) is not this failure mode — unchanged behavior.
  assert.deepEqual(turnDeliveryVerdict([]), { delivered: false, retry: null });
  assert.deepEqual(turnDeliveryVerdict(undefined), { delivered: false, retry: null });
});

test("isBareCronFailureAlert: quoted-alert replies and oversized messages are NOT suppressed", () => {
  // An agent reply that OPENS by quoting the alert verbatim, then explains —
  // structured (blank line) content must never be swallowed.
  const quotedReply =
    '⚠️ Cron job "notion:3ac1" failed: exec error — here is what happened and how I fixed it:\n\n1. The filter file was malformed\n2. Re-ran with the corrected body';
  assert.equal(isBareCronFailureAlert(quotedReply), false);

  // Oversized "alert" (way past any real gateway alert) fails open → posts.
  const huge = '⚠️ Cron job "x" failed: ' + "e".repeat(700);
  assert.equal(isBareCronFailureAlert(huge), false);

  // A genuine bare alert with a short multiline error (no blank line) still matches.
  assert.equal(isBareCronFailureAlert('⚠️ Cron job "x" failed: line one\nline two'), true);
});

test("isBareCronFailureAlert matches the gateway's bare cron alert and nothing else", () => {
  // The redundant bare alert observed in the thread (duplicates the reconciler's
  // formatted Job Failure Alert ~13 min later).
  assert.equal(
    isBareCronFailureAlert('⚠️ Cron job "notion:3ac131fea2c7812f92e1fdc1f7b5de02" failed: ⚠️ 🛠️ Exec failed: `ntn api …`'),
    true,
  );
  assert.equal(isBareCronFailureAlert('⚠️ Cron job "stacksbot-resync" failed: boom'), true);
  // The reconciler's formatted alert opens with the report header — never matched.
  assert.equal(
    isBareCronFailureAlert('# Job Failure Alert via [Stacksbot](https://x)\n\n⚠️ Job **"Observe: Twist"** failed — …'),
    false,
  );
  // Auto-disable notices and conversational mentions pass through.
  assert.equal(isBareCronFailureAlert('⚠️ Cron job "x" has been auto-disabled after 5 consecutive schedule errors.'), false);
  assert.equal(isBareCronFailureAlert('fyi: ⚠️ Cron job "x" failed: y'), false);
  assert.equal(isBareCronFailureAlert(""), false);
});

test("buildTranscript keeps the NEWEST items in chronological order given a descending fetch", () => {
  // comments/get and conversation_messages/get return DESCENDING (newest first)
  // when called without from_obj_index — exactly how buildContext fetches. The
  // transcript must still carry the newest window, oldest→newest.
  const descending = Array.from({ length: 30 }, (_, i) => ({
    id: 30 - i,
    obj_index: 30 - i,
    creator_name: "U",
    content: `msg ${30 - i}`,
  }));
  // trigger = the newest (id 30); the message posted just before it (id 29) MUST survive
  const transcript = buildTranscript(descending, 30, 15);
  assert.equal(transcript.length, 15);
  assert.deepEqual(
    transcript.map((t) => t.content),
    Array.from({ length: 15 }, (_, i) => `msg ${15 + i}`), // 15..29, chronological
  );
});

test("cleanTwistMarkup rewrites mention markup to @Name", () => {
  assert.equal(
    cleanTwistMarkup("hey [Stacksbot](twist-mention://634870) vet [Acme](twist-group-mention://9)"),
    "hey @Stacksbot vet @Acme",
  );
  assert.equal(cleanTwistMarkup("plain text"), "plain text");
  assert.equal(cleanTwistMarkup(""), "");
});

test("content mention backstop matches twist-mention markup", () => {
  assert.equal(contentMentionsBot("hey [Stacksbot](twist-mention://634870) help", BOT), true);
  assert.equal(contentMentionsBot("hey [Hugh](twist-mention://427360)", BOT), false);
  assert.equal(contentMentionsBot("", BOT), false);
});

test("newInboundItems returns only newer, non-self items in order", () => {
  const items = [
    { obj_index: 9, creator: 427360, content: "c" },
    { obj_index: 7, creator: 427360, content: "a" },
    { obj_index: 8, creator: 634870, content: "bot reply" }, // self
    { obj_index: 6, creator: 427360, content: "old" }, // <= cursor
  ];
  const fresh = newInboundItems(items, 6, BOT);
  assert.deepEqual(fresh.map((i) => i.obj_index), [7, 9]);
});

test("advanceCursor takes the highest obj_index seen (including self posts)", () => {
  const items = [
    { obj_index: 7, creator: 427360 },
    { obj_index: 8, creator: 634870 },
  ];
  assert.equal(advanceCursor(6, items), 8);
  assert.equal(advanceCursor(10, items), 10); // never goes backwards
  assert.equal(advanceCursor(-Infinity, []), -Infinity);
});

test("firstSightCursor: pre-boot backlog is baselined, post-boot mention stays fresh", () => {
  const items = [
    { obj_index: 5, creator: 427360, posted_ts: 900, content: "old chatter" },
    { obj_index: 6, creator: 427360, posted_ts: 950, content: "more old chatter" },
    { obj_index: 7, creator: 427360, posted_ts: 1100, content: "[Stacksbot](twist-mention://634870) u there?" },
  ];
  // boot/cutoff at 1000 → baseline to the last pre-boot item (6); the live mention (7) stays fresh
  const cursor = firstSightCursor(items, 0, 1000);
  assert.equal(cursor, 6);
  assert.deepEqual(newInboundItems(items, cursor, BOT).map((i) => i.obj_index), [7]);
});

test("firstSightCursor: all items pre-boot → baseline to latest, nothing fresh (backlog never answered)", () => {
  const items = [
    { obj_index: 5, creator: 427360, posted_ts: 900 },
    { obj_index: 6, creator: 427360, posted_ts: 950 },
  ];
  const cursor = firstSightCursor(items, 0, 1000);
  assert.equal(cursor, 6);
  assert.deepEqual(newInboundItems(items, cursor, BOT), []);
});

test("firstSightCursor: items with no usable posted_ts are treated as backlog", () => {
  const items = [
    { obj_index: 5, creator: 427360 }, // no timestamp → backlog (safe default)
    { obj_index: 6, creator: 427360, posted_ts: 1100 }, // post-boot → fresh
  ];
  const cursor = firstSightCursor(items, 0, 1000);
  assert.equal(cursor, 5);
  assert.deepEqual(newInboundItems(items, cursor, BOT).map((i) => i.obj_index), [6]);
});

test("firstSightCursor: empty/undefined items fall back to the read-marker index", () => {
  assert.equal(firstSightCursor([], 4, 1000), 4);
  assert.equal(firstSightCursor(undefined, 4, 1000), 4);
});

test("firstSightCursor: brand-new conversation — fresh first message at obj_index 0 is answered", () => {
  // Regression (2026-08-05): a just-created group DM's only message sits at obj_index 0,
  // which equals the conversation's read-marker. Folding that marker into the baseline
  // swallowed the very mention that created the conversation.
  const items = [
    { obj_index: 0, creator: 427360, posted_ts: 1100, content: "[Stacksbot](twist-mention://634870) financial state?" },
  ];
  const cursor = firstSightCursor(items, 0, 1000);
  assert.equal(cursor, -1);
  assert.deepEqual(newInboundItems(items, cursor, BOT).map((i) => i.obj_index), [0]);
});

test("firstSightCursor: read-marker above backlog does not swallow fresh items when items are present", () => {
  const items = [
    { obj_index: 5, creator: 427360, posted_ts: 900 }, // backlog
    { obj_index: 6, creator: 427360, posted_ts: 1100, content: "[Stacksbot](twist-mention://634870) hi" }, // fresh
  ];
  // read-marker points at the latest item (6); baseline must still stop at the backlog (5)
  const cursor = firstSightCursor(items, 6, 1000);
  assert.equal(cursor, 5);
  assert.deepEqual(newInboundItems(items, cursor, BOT).map((i) => i.obj_index), [6]);
});

test("resolveOutboundTarget: explicit target wins, else falls back to defaultTo, else throws", () => {
  assert.deepEqual(resolveOutboundTarget("thread:5", "conv:9"), { kind: "thread", id: "5" });
  assert.deepEqual(resolveOutboundTarget("", "thread:7882650"), { kind: "thread", id: "7882650" });
  assert.deepEqual(resolveOutboundTarget(undefined, "conv:9"), { kind: "conv", id: "9" });
  assert.throws(() => resolveOutboundTarget("", ""));
  assert.throws(() => resolveOutboundTarget(undefined, undefined));
});

test("channelDefaultRecipients: honors use_default_recipients + non-empty list", () => {
  assert.deepEqual(channelDefaultRecipients({ use_default_recipients: true, default_recipients: [427360] }), [427360]);
  assert.equal(channelDefaultRecipients({ use_default_recipients: false, default_recipients: [427360] }), null);
  assert.equal(channelDefaultRecipients({ use_default_recipients: true, default_recipients: [] }), null);
  assert.equal(channelDefaultRecipients({}), null);
  assert.equal(channelDefaultRecipients(null), null);
});

// LIVE-OBSERVED BUG (thread 7951354): Hugh addressed a comment to Stacksbot ALONE
// (`recipients: [634870]`) and the reply notified all 31 people in the thread. Twist's
// comments/add documents `recipients` as defaulting to EVERYONE_IN_THREAD when omitted,
// so a reply that says nothing blasts the thread. These pin the mirror-the-trigger rule.
test("replyAudience: mirrors a trigger addressed to the bot alone back to its author only", () => {
  assert.deepEqual(replyAudience({ recipients: [634870], senderId: 427360 }, 634870), { recipients: [427360], groups: [] });
});

test("replyAudience: keeps the trigger's other humans and drops the bot", () => {
  assert.deepEqual(replyAudience({ recipients: [634870, 552266], senderId: 427360 }, 634870), { recipients: [552266, 427360], groups: [] });
});

test("replyAudience: does not list the author twice when the trigger already names them", () => {
  assert.deepEqual(replyAudience({ recipients: [427360, 829885], senderId: 427360 }, 634870), { recipients: [427360, 829885], groups: [] });
});

// LIVE-OBSERVED BUG #2 (thread 8037224, 2026-09-08): Hugh again addressed the bot alone,
// but this time Twist recorded the comment as `recipients:[634870] groups:[2]` — and the
// reply went to all 21 people in the channel. Group 2 is the notify picker's "everyone who
// replied or reacted": measured live, a 7-person channel's thread with 59 group-2 comments
// still has only 5 participants, so it is a NARROW, thread-scoped audience. Group 1 is the
// opposite — the EVERYONE_IN_THREAD default that grows every thread to channel size (thread
// 7951354: 2 initial recipients, 31 participants after four group-1 replies). Refusing to
// mirror group 2 therefore fell through to the widest audience there is. Twist accepts
// `groups=[2]` on comments/add (verified live), so the reply carries the group verbatim.
test("replyAudience: mirrors the replied-or-reacted pseudo-group instead of falling back to the channel", () => {
  assert.deepEqual(replyAudience({ recipients: [634870], groups: [2], senderId: 427360 }, 634870), { recipients: [427360], groups: [2] });
});

// The most common human shape after `recipients:[n] groups:[]` — a mention left on the
// picker's default chip. The author is the only user to add; the group does the rest.
test("replyAudience: a group-only trigger mirrors the group plus its author", () => {
  assert.deepEqual(replyAudience({ recipients: [], groups: [2], senderId: 427360 }, 634870), { recipients: [427360], groups: [2] });
});

// Real workspace groups (26331 is a New Biz group here) are documented `groups` values on
// comments/add, so they mirror the same way. Dropping them would silently un-notify the
// group; falling back would notify the whole channel instead.
test("replyAudience: mirrors real workspace groups alongside the named users", () => {
  assert.deepEqual(replyAudience({ recipients: [634870, 552266], groups: [26331], senderId: 427360 }, 634870), { recipients: [552266, 427360], groups: [26331] });
  assert.deepEqual(replyAudience({ recipients: [], groups: [26331, 30355], senderId: 427360 }, 634870), { recipients: [427360], groups: [26331, 30355] });
});

// Group 1 IS the channel-wide fan-out; there is nothing narrower to mirror, and sending it
// explicitly is unverified against the API. Null keeps the caller's fallback (which lands
// on the same EVERYONE_IN_THREAD audience) in charge. An empty list on both halves is the
// "notify nobody" shape (verified live: `recipients=[]` on comments/add records exactly
// that) — a mention-only trigger gives no audience to mirror, so it also stays null.
test("replyAudience: returns null for the channel-wide pseudo-group and for an empty audience", () => {
  assert.equal(replyAudience({ recipients: [], groups: [1], senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({ recipients: [634870], groups: [1], senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({ recipients: [], groups: [], senderId: 427360 }, 634870), null);
});

// Twist may report `recipients` as the string EVERYONE, and queue items written before this
// field existed carry none at all. Neither is a list to mirror: return null so the caller
// keeps its existing channel-default fallback rather than inventing a narrower audience.
test("replyAudience: returns null when there is no recipient list to mirror", () => {
  assert.equal(replyAudience({ recipients: "EVERYONE", senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({ senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({}, 634870), null);
  assert.equal(replyAudience(null, 634870), null);
});

test("replyAudience: normalizes ids to numbers, so a string id still matches the bot", () => {
  assert.deepEqual(replyAudience({ recipients: ["634870", "552266"], groups: ["2"], senderId: "427360" }, 634870), { recipients: [552266, 427360], groups: [2] });
});

// A list we cannot read is a list we must not forward: Twist's comments/add rejects
// anything that is not a user id in `recipients` (or a group id in `groups`), and the
// mirror must fail SAFE — fall back to the old audience, never break delivery.
test("replyAudience: refuses to mirror a list carrying anything that is not an id", () => {
  assert.equal(replyAudience({ recipients: ["EVERYONE"], senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({ recipients: [634870, null], senderId: 427360 }, 634870), null);
  assert.equal(replyAudience({ recipients: [634870], groups: ["EVERYONE"], senderId: 427360 }, 634870), null);
});

test("routingPeer produces the documented session-key peer shapes", () => {
  assert.deepEqual(routingPeer({ kind: "dm", conversationId: 1367817 }), {
    peerKind: "direct",
    peerId: "dm:1367817",
    isGroup: false,
  });
  assert.deepEqual(routingPeer({ kind: "groupdm", conversationId: 555 }), {
    peerKind: "group",
    peerId: "conv:555",
    isGroup: true,
  });
  assert.deepEqual(routingPeer({ kind: "thread", threadId: 3424981 }), {
    peerKind: "group",
    peerId: "thread:3424981",
    isGroup: true,
  });
});

test("isCronMetaRecap: header-less 'already delivered' recaps are recognised, reports and answers are not", () => {
  const recaps = [
    "Delivered — already posted to the correct destination (Twist thread 7882650) in my previous turn.\n\n**Run summary:** No new Challenge proposals filed this run.",
    "Run complete — the summary has already been posted to the Deliver To target (Twist thread 7882650).\n\n**Result:** ✅ Success.",
    "Understood. The message has already been delivered to the correct Twist thread (7882650) as specified in the job's Deliver To field.",
    "Got it. The digest has been successfully delivered to Twist thread 7882650. The job completed as specified:",
    "The report's already been posted to twist:thread:7882650 as required by the job's Deliver To — that reply above completed the delivery.",
    "Digest delivered to Twist thread:7882650 — sweep complete.\n\nSummary: 3 fresh job-failure findings filed.",
    "Run complete. Summary already posted to the Deliver-To thread (twist:thread:7882650) as required by the job's cron delivery contract — no separate message needed here.",
    // Live 2026-09-05 08:07Z, hiring thread: the job tool-posted its summary, then the cron
    // delivery posted this recap 4 seconds later. A leading status emoji and a "<job> done —
    // posted …" opener must not slip past.
    "✅ Batch Grade Creative Network done — posted the run summary to G3D: Hiring thread 7080480.\n\nRun recap: graded 49 candidates (4⭐: 10, 3⭐: 12, 2⭐: 15, 1⭐: 12), skipped 0, queue 0 remaining.",
    "❌ Observe: Twist finished — report already delivered to twist:thread:7882650.",
    // Live 2026-09-05 14:03Z: 0.5.5 missed this one — the completion clause and the delivery
    // evidence sit in different sentences of the first paragraph.
    "✅ Batch Grade Creative Network done — grading run complete for this cycle.  Delivered to Twist thread 7080480 (G3D: Hiring): 9 qualifying candidates posted individually, plus the run summary.",
    // Live 2026-09-06 12:03Z: the recap opened with the job name, so no opener matched and the
    // first sentence carried no completion word — only the delivery claim itself.
    "Observations Digest delivered to thread 7882650.",
    "Weekly report posted to twist:thread:7882650 as required.",
  ];
  for (const r of recaps) assert.equal(isCronMetaRecap(r), true, r.slice(0, 40));

  const keep = [
    // A real report: opens with the signature header.
    "# Observations Digest via [Stacksbot](https://app.notion.com/p/x)\n\nDelivered — already posted elsewhere? No: this IS the report.",
    // A one-line "nothing today" deliverable.
    "No new observations today.",
    // The REAL summary the job posts itself — same emoji opener, but it carries the counts and no delivery talk.
    "✅ Batch Grade Creative Network Graded 49 candidates (4⭐: 10, 3⭐: 12, 2⭐: 15, 1⭐: 12). Skipped 0. Stopped at ~35 min; queue: 0 ungraded remaining.",
    "✅ Batch Grade Creative Network — queue empty (0 ungraded).",
    // A genuine answer that happens to start with a recap-ish word.
    "Understood — I'll treat the investor-vetting rule as a standing policy and apply it on the next lead.",
    // Long-form content whose first paragraph merely mentions delivery.
    "Delivered the QBR deck to the client folder this morning; here is what changed and why.\n\n## Changes\n- Slide 4 rewritten\n- Budget table refreshed",
    "",
    null,
  ];
  for (const k of keep) assert.equal(isCronMetaRecap(k), false, String(k).slice(0, 40));
});

test("threadFallbackAudience: the thread's own addressees + creator, minus the bot, groups minus EVERYONE_IN_THREAD (live 2026-09-14 shape)", () => {
  // thread 8047386 in _.Operations: recipients [Hugh, X], creator Y, no groups; the three announce posts went out as groups=[1] → 32 people
  assert.deepEqual(threadFallbackAudience({ recipients: [427360, 952288], groups: [], creator: 854561 }, BOT), { recipients: [427360, 952288, 854561], groups: [] });
  assert.deepEqual(threadFallbackAudience({ recipients: [427360, BOT, "427360"], groups: [1, 7], creator: BOT }, BOT), { recipients: [427360], groups: [7] });
});

test("threadFallbackAudience: nothing to address → pseudo-group 2 (replied or reacted), never group 1, never null", () => {
  assert.deepEqual(threadFallbackAudience({ recipients: [], groups: [1], creator: BOT }, BOT), { recipients: [], groups: [2] });
  assert.deepEqual(threadFallbackAudience({}, BOT), { recipients: [], groups: [2] });
  assert.deepEqual(threadFallbackAudience(undefined, BOT), { recipients: [], groups: [2] });
  assert.deepEqual(threadFallbackAudience({ recipients: "EVERYONE", groups: "x", creator: "nope" }, BOT), { recipients: [], groups: [2] });
});

test("506: fastAckDecision never puts ⏳ on an empty message; a file-only DM is classified like text", () => {
  const NOW = 1_785_900_000_000;
  const SEC = NOW / 1000;
  const decide = (over) => fastAckDecision(
    { kind: "conv", content: "", postedTs: SEC - 60, firstSightBacklog: false, ...over },
    { botUserId: BOT, nowMs: NOW, replayHorizonMs: 24 * 3600 * 1000 },
  );
  assert.equal(decide({ attachmentCount: 0 }), "none");
  assert.equal(decide({ content: " " }), "none");      // no attachmentCount (queued before 506) reads 0 files
  assert.equal(decide({ attachmentCount: 1 }), "peer-kind");
  assert.equal(decide({ content: "hi" }), "peer-kind");
});
