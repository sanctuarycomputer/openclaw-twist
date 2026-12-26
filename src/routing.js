// Pure routing logic for the Twist channel. No SDK or network coupling so it can
// be unit-tested in isolation. These functions decide WHETHER and HOW Stacksbot
// should respond to a given Twist unread item, and how to advance read cursors.

/** Twist mention markup for a user id, e.g. `[Name](twist-mention://634870)`. */
export function mentionMarker(botUserId) {
  return `twist-mention://${botUserId}`;
}

/**
 * Parse an outbound target string into {kind,id}. Accepts (optionally prefixed
 * with "twist:"):
 *   - "thread:<id>"                          → a channel thread
 *   - "conv:<id>" / "conversation:<id>" / "dm:<id>" → a conversation (DM/group DM)
 *   - bare "<id>" (digits)                   → defaults to a conversation
 */
export function parseTarget(to) {
  const raw = String(to).trim().replace(/^twist:/, "");
  if (/^\d+$/.test(raw)) return { kind: "conv", id: raw }; // bare id → conversation
  const sep = raw.indexOf(":");
  const kindRaw = sep >= 0 ? raw.slice(0, sep) : "";
  const id = sep >= 0 ? raw.slice(sep + 1) : "";
  if (id) {
    if (kindRaw === "thread") return { kind: "thread", id };
    if (kindRaw === "conv" || kindRaw === "conversation" || kindRaw === "dm") return { kind: "conv", id };
  }
  throw new Error(`twist: invalid target "${to}" (expected thread:<id>, conv:<id>, conversation:<id>, dm:<id>, or a bare conversation id)`);
}

/**
 * Resolve the outbound target: an explicit `to` wins; otherwise fall back to the
 * channel's configured `defaultTo`. Throws if neither is present.
 * @returns {{kind:"thread"|"conv", id:string}}
 */
export function resolveOutboundTarget(to, defaultTo) {
  const raw = to == null ? "" : String(to).trim();
  if (raw) return parseTarget(raw);
  const fallback = defaultTo == null ? "" : String(defaultTo).trim();
  if (fallback) return parseTarget(fallback);
  throw new Error("twist: no delivery target and no channels.twist.defaultTo configured");
}

/** Rewrite Twist mention markup `[Name](twist-mention://id)` to readable `@Name`. */
export function cleanTwistMarkup(text) {
  if (!text) return "";
  return text.replace(/\[([^\]]+)\]\(twist-(?:group-)?mention:\/\/\d+\)/g, "@$1");
}

/**
 * A queue item with nothing to answer: its text is empty once trimmed and cleaned, and it has no file
 * (`attachmentCount`, set by the producer, a positive whole number when there are files; missing on items
 * queued before twist-plugin-506, which then read as no file). The consumer skips it as `empty` and
 * fastAckDecision never gives it a ⏳, so nothing shows it as answered.
 */
export function isEmptyMessage(item) {
  return !cleanTwistMarkup((item?.content ?? "").trim()) && !(Number.isInteger(item?.attachmentCount) && item.attachmentCount > 0);
}

/**
 * Classify a conversation (DM) by participant count.
 * Twist conversations carry a `user_ids` array; 2 participants (bot + one human)
 * is a 1:1 DM, more is a group DM.
 * @returns {"dm"|"groupdm"}
 */
export function classifyConversation(participantCount) {
  return participantCount > 2 ? "groupdm" : "dm";
}

/**
 * Backstop mention check against raw content, independent of Twist's
 * `direct_mention` flag. Used to corroborate the flag and to catch mentions in
 * fetched message bodies.
 */
export function contentMentionsBot(content, botUserId) {
  if (!content) return false;
  return content.includes(mentionMarker(botUserId));
}

/**
 * Decide whether to respond to an unread CONVERSATION item.
 * - 1:1 DM  → respond to every new human message with text or a file (option A: persistent session);
 *   one with neither is skipped as `empty` by the consumer (twist-plugin-506).
 * - group DM → respond only when Stacksbot is @mentioned.
 * @param {{ kind: "dm"|"groupdm", directMention: boolean }} p
 */
export function shouldRespondToConversation({ kind, directMention }) {
  if (kind === "dm") return true;
  return Boolean(directMention);
}

/**
 * Decide whether to respond to an unread channel THREAD item.
 * Threads are public; respond only when Stacksbot is @mentioned.
 * @param {{ directMention: boolean }} p
 */
export function shouldRespondToThread({ directMention }) {
  return Boolean(directMention);
}

/**
 * Build a transcript (chronological, excluding the trigger item) of recent items
 * so the agent gets surrounding context, not just the single trigger message.
 * Input order is NOT trusted: the bare comments/get / conversation_messages/get
 * calls return DESCENDING (newest first), so the items are sorted by obj_index
 * before windowing — otherwise `.slice(-limit)` keeps the OLDEST slice of the
 * fetch and the agent loses exactly the most recent context. Items lacking
 * obj_index all tie at 0, so for them the stable sort preserves input order —
 * chronology is only guaranteed when obj_index is present (Twist always sets it).
 * @param {Array<{id:any,obj_index?:number,creator_name?:string,content?:string}>} items
 * @param {string|number} triggerId  id of the item being dispatched (excluded)
 */
export function buildTranscript(items, triggerId, limit = 15) {
  return [...(items ?? [])]
    .sort((a, b) => (a.obj_index ?? 0) - (b.obj_index ?? 0))
    .filter((it) => String(it.id) !== String(triggerId))
    .slice(-limit)
    .map((it) => ({ name: it.creator_name, content: it.content }));
}

/**
 * Enforce the report-delivery contract: generated posts must OPEN with their
 * `# <Producer> … via [Stacksbot](<url>)` header. Models routinely leak run
 * narration ("I now have the data. Let me compose…") before that header, and
 * prompt discipline has not stopped it — so the outbound path drops anything
 * preceding the first report-header line. Messages with no such header (ordinary
 * conversational replies) pass through untouched, as does a header quoted inside
 * a fenced code block (fences close only on a matching ``` / ~~~ character, and
 * lines indented ≥4 spaces are content, not delimiters — per CommonMark).
 *
 * Known, ACCEPTED alteration: a conversational reply that intros a re-posted
 * report ("Here's the digest you asked about:\n\n# … via [Stacksbot](…)") loses
 * the intro line — the header-first contract is enforced even on re-posts. The
 * report body itself always survives, and the strip is logged by the caller.
 */
export function stripPreHeaderNarration(text) {
  if (!text) return text;
  const lines = text.split("\n");
  let fenceChar = null; // "`" or "~" while inside a fence, else null
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const fence = /^ {0,3}(`{3,}|~{3,})/.exec(line);
    if (fence) {
      const ch = fence[1][0];
      if (fenceChar === null) fenceChar = ch; // open
      else if (ch === fenceChar) fenceChar = null; // matching close only
      continue;
    }
    if (fenceChar === null && /^#\s.*via \[Stacksbot\]\(/.test(line)) {
      if (i === 0) return text;
      return lines.slice(i).join("\n");
    }
  }
  return text;
}

// A real gateway alert is one short paragraph. Anything longer or containing a
// blank line is treated as NOT the bare alert — e.g. an agent reply that OPENS by
// quoting the alert verbatim and then explains. Both bounds fail toward posting
// (worst case: a duplicate alert), never toward losing a message.
const BARE_ALERT_MAX_CHARS = 600;

/**
 * The gateway's bare per-occurrence cron failure alert
 * (`⚠️ Cron job "<name>" failed: <error>` — emitted by openclaw's
 * dispatchCronFailureDestinationNotifications). It is fully redundant: the
 * jobs-status reconciler posts a formatted, deduped `# Job Failure Alert` for the
 * same failure (with job name, link, and transition-based dedup), and repeat
 * failures are already surfaced via the Jobs DB status fields, the Logs ledger,
 * and the daily health review. The outbound path drops this shape — bounded to
 * short, single-paragraph messages so a reply merely QUOTING an alert (followed
 * by structured explanation) can never be swallowed.
 */
export function isBareCronFailureAlert(text) {
  const s = text ?? "";
  if (s.length > BARE_ALERT_MAX_CHARS || s.includes("\n\n")) return false;
  return /^⚠️ Cron job "[^"]+" failed: /.test(s);
}

/**
 * The synchronous half of the fast-ack rule: should this freshly-enqueued item get the ⏳
 * that tells a human "seen", and can that be decided without a network lookup?
 *
 * - "ack"       → acknowledge it (the bot is @mentioned, so it will be answered wherever it is)
 * - "none"      → never acknowledge it
 * - "peer-kind" → depends on whether the conversation is a 1:1 DM (open, so acked) or a group
 *                 DM (mention-only, so not) — the caller must await its peer classification.
 *
 * The two "none" cases are both forms of "we are not going to answer this, so do not claim we
 * will": first-sight backlog, and anything past the replay horizon. The horizon matters most:
 * paging forward from a stale cursor after a long outage can enqueue hundreds of items the
 * consumer will immediately condemn as `stale`, and in a 1:1 DM (no mention needed) that would
 * otherwise be one sequential reaction call each, run in front of the consumer's tick.
 */
export function fastAckDecision(item, { botUserId, nowMs, replayHorizonMs }) {
  if (item.firstSightBacklog) return "none";
  if (nowMs - (item.postedTs ?? 0) * 1000 > replayHorizonMs) return "none"; // postedTs is seconds
  if (isEmptyMessage(item)) return "none"; // nothing to answer: no text, no file (twist-plugin-506)
  if (contentMentionsBot(item.content, botUserId)) return "ack";
  return item.kind === "conv" ? "peer-kind" : "none"; // threads are mention-only
}

/** openclaw 2026.12.17's words for a turn with no answer, and the note it adds when a tool may have acted. */
const NO_ANSWER_NOTICE = "No answer was returned. Ask again if you still need one.";
const SIDE_EFFECTS_NOTE = "Note: some tool actions may have already been executed — please verify before retrying.";

/**
 * One LINE of openclaw's `incomplete_turn` fallback — the placeholder it substitutes when an
 * attempt produced no usable assistant turn (empty response, reasoning-only, length-terminal,
 * provider error). Deliberately the same shape openclaw uses to detect its own placeholder
 * (`normalizeSearchQueryText`, `dist/extensions/active-memory/index.js`): anchored per line,
 * case-insensitive, with the emoji's variation selector optional.
 *
 * openclaw 2026.6.11 emits it from three sites, and the third is why this is per-LINE rather
 * than per-payload:
 *
 *   resolveIncompleteTurnPayloadText (dist/selection-*.js) — the whole payload is either
 *     "⚠️ Agent couldn't generate a response. Note: some tool actions may have already been
 *      executed — please verify before retrying."   (side effects possible)
 *     "⚠️ Agent couldn't generate a response. Please try again."
 *   the reasoning-only-retries-exhausted path (dist/embedded-agent-*.js) —
 *     `terminalToolPresentation.concat("\n\n", "⚠️ Agent couldn't generate a response. …")`,
 *     i.e. REAL tool-presentation text with the placeholder TRAILING it. A `^`-anchored
 *     whole-payload test misses this one entirely.
 *
 * The placeholder is diagnostic scaffolding, not an answer. Delivering it consumes the
 * user's request — the queue records the item `done` because a payload WAS produced — so a
 * transient platform flake silently costs a real message. The apostrophe class is a
 * belt-and-braces widening of openclaw's own regex, in case the host's copy is ever
 * typographic.
 *
 * openclaw 2026.12.17 says NO_ANSWER_NOTICE instead, from the same places, with or without the
 * note. It is a plain sentence with no emoji, so only the whole line counts, as in openclaw's own
 * check (`isHostMissingReplyNoticeText`, dist/reply-completion-*.mjs): an answer that starts
 * with "No answer was returned" is a real one.
 */
export function isIncompleteTurnFallback(line) {
  const text = String(line ?? "").trim();
  return /^⚠️?\s*Agent couldn['’]t generate a response/i.test(text) || text === NO_ANSWER_NOTICE || text === `${NO_ANSWER_NOTICE} ${SIDE_EFFECTS_NOTE}`;
}

/**
 * Split a delivery payload into what should actually be posted and whether a placeholder was
 * present. A payload that MIXES real content with a trailing placeholder keeps the real
 * content (the human is owed the tool output that did happen) and loses only the placeholder
 * line; a payload that is placeholder-only leaves an empty body, which the caller treats as
 * "this turn produced no answer".
 *
 * Known, ACCEPTED alteration: a genuine reply that quotes the placeholder on its own line
 * loses that line. The rest of the reply is still delivered and the turn still counts as
 * answered, so the cost is one quoted line — against silently burning a request every time
 * openclaw trails the placeholder onto real output.
 *
 * @returns {{body: string, hadFallback: boolean}}
 */
export function stripIncompleteTurnFallback(text) {
  const src = String(text ?? "");
  const lines = src.split("\n");
  const kept = lines.filter((line) => !isIncompleteTurnFallback(line));
  if (kept.length === lines.length) return { body: src, hadFallback: false };
  return { body: kept.join("\n").trim(), hadFallback: true };
}

/**
 * Fold one turn's per-payload delivery outcomes into a verdict: did the human get anything,
 * and if not, is this worth another attempt?
 *
 * Retry ONLY when nothing at all was delivered. A turn that answered and then trailed a
 * placeholder (or lost one block of several) has already served the human, and retrying it
 * would post the real answer a second time — at-least-once beats at-most-once for delivery,
 * but not at the price of duplicate replies to a message that was answered.
 *
 * `failed` outranks `incomplete-turn` as the retry reason: a post that threw is a lost real
 * message, which is the more serious of the two. A payload suppressed for any OTHER reason
 * (the redundant bare cron alert) counts as delivered — dropping it was the intended outcome.
 *
 * @param {Array<{delivered?: boolean, suppressed?: string, failed?: boolean}>} outcomes
 * @returns {{delivered: boolean, retry: null | "delivery-failed" | "incomplete-turn"}}
 */
export function turnDeliveryVerdict(outcomes) {
  let delivered = false;
  let sawIncompleteTurn = false;
  let sawFailure = false;
  for (const outcome of outcomes ?? []) {
    if (outcome?.failed) sawFailure = true;
    else if (outcome?.suppressed === "incomplete-turn") sawIncompleteTurn = true;
    else delivered = true;
  }
  if (delivered) return { delivered: true, retry: null };
  if (sawFailure) return { delivered: false, retry: "delivery-failed" };
  if (sawIncompleteTurn) return { delivered: false, retry: "incomplete-turn" };
  return { delivered: false, retry: null }; // no payloads at all — not this failure mode
}

/** Twist's pseudo-group for the EVERYONE_IN_THREAD audience on comments (see replyAudience). */
const EVERYONE_IN_THREAD_GROUP = 1;

/** Channel default recipients to notify, or null to use Twist's default. */
export function channelDefaultRecipients(channel) {
  if (channel && channel.use_default_recipients && Array.isArray(channel.default_recipients) && channel.default_recipients.length) {
    return channel.default_recipients;
  }
  return null;
}

/** Twist's pseudo-group for "everyone who replied or reacted" — narrow, thread-scoped. */
const REPLIED_OR_REACTED_GROUP = 2;

/**
 * Who a post that has NO trigger to mirror should notify — an agent-initiated post in a
 * thread: a cron delivery, or an agent-to-agent announce step (a coding session or
 * sub-agent finishing). Until 0.5.11 these omitted `recipients`, and Twist's comments/add
 * default is EVERYONE_IN_THREAD (pseudo-group 1, channel-wide): live 2026-09-14 three
 * announce posts in a 32-member channel's thread each notified all 32 (`groups=[1]`)
 * while the human replies in the same thread correctly notified one person.
 *
 * The thread's own audience is the narrow, obvious choice: `recipients` (the users the
 * thread was addressed to) plus its creator (Twist never lists you among your own
 * recipients), minus the bot, plus the thread's `groups` verbatim — except pseudo-group 1,
 * which is the very fan-out being avoided. When that leaves nothing, fall back to
 * pseudo-group 2 ("everyone who replied or reacted"), which Twist accepts on comments/add
 * (verified live for replyAudience) and stays thread-scoped. Never null: this IS the
 * fallback, so an unexpected shape degrades to group 2 rather than to everyone.
 *
 * @param {{recipients?: unknown, groups?: unknown, creator?: unknown}} thread
 * @param {number|string} botUserId
 * @returns {{recipients: number[], groups: number[]}}
 */
export function threadFallbackAudience(thread, botUserId) {
  const bot = userId(botUserId);
  const recipients = [];
  const seen = new Set();
  const add = (raw) => {
    const id = userId(raw);
    if (id === null || id === bot || seen.has(id)) return;
    seen.add(id);
    recipients.push(id);
  };
  if (Array.isArray(thread?.recipients)) for (const raw of thread.recipients) add(raw);
  add(thread?.creator);
  const groups = [];
  if (Array.isArray(thread?.groups)) {
    for (const raw of thread.groups) {
      const id = userId(raw);
      if (id === null || id === EVERYONE_IN_THREAD_GROUP || groups.includes(id)) continue;
      groups.push(id);
    }
  }
  if (!recipients.length && !groups.length) groups.push(REPLIED_OR_REACTED_GROUP);
  return { recipients, groups };
}

/** A Twist user id as a number, or null if the value is not one. */
function userId(value) {
  if (typeof value === "number") return Number.isInteger(value) ? value : null;
  if (typeof value === "string" && /^\d+$/.test(value.trim())) return Number(value);
  return null;
}

/**
 * Who a reply should notify, mirroring the post that triggered it — or null when that
 * post's audience cannot be mirrored.
 *
 * Twist's `comments/add` defaults `recipients` to EVERYONE_IN_THREAD — everyone ever
 * mentioned anywhere in the thread, which in practice grows every thread to channel size —
 * so a reply that omits the field blasts the whole channel even when the mention that
 * summoned it was addressed to the bot alone. Mirror the trigger instead, BOTH halves:
 *
 * - `recipients`: the users it notified, plus its author (Twist never lists you among your
 *   own recipients, but you are obviously party to the exchange), minus the bot.
 * - `groups`: forwarded verbatim. A comment left on the notify picker's default chip
 *   records its audience here and leaves the user list empty; `groups` is a documented
 *   comments/add field, so the reply can say the same thing. Two ids are Twist's own
 *   pseudo-groups, absent from groups/get:
 *     2 = "everyone who replied or reacted" — NARROW and thread-scoped (measured live: a
 *         7-person channel's thread with 59 group-2 comments has 5 participants). Twist
 *         accepts `groups=[2]` on comments/add, verified live, so it mirrors like any other.
 *     1 = EVERYONE_IN_THREAD — the channel-wide fan-out (threads with a group-1 reply sit at
 *         channel size). There is nothing narrower to mirror and sending it explicitly is
 *         unverified, so it yields null and the caller's fallback (the same audience) rules.
 *
 * Null means "no information", leaving the caller's own fallback in charge; it never means
 * "notify nobody". Anything unexpected in either list also yields null, so a shape we did
 * not anticipate falls back to the previous behavior rather than building a request Twist
 * rejects — a rejected post fails the turn and dead-letters an answer that would otherwise
 * have been delivered. An empty list on both halves is Twist's own "notify nobody" shape;
 * with nothing to mirror it is null too.
 *
 * @param {{recipients?: number[]|string, groups?: number[], senderId?: number|string}} trigger
 * @param {number|string} botUserId
 * @returns {{recipients: number[], groups: number[]}|null}
 */
export function replyAudience(trigger, botUserId) {
  if (!Array.isArray(trigger?.recipients)) return null;
  const rawGroups = trigger.groups ?? [];
  if (!Array.isArray(rawGroups)) return null;
  if (!trigger.recipients.length && !rawGroups.length) return null;
  const bot = userId(botUserId);
  const recipients = [];
  const seen = new Set();
  for (const raw of trigger.recipients) {
    const id = userId(raw);
    if (id === null) return null; // unrecognized member — don't guess, fall back
    if (id === bot || seen.has(id)) continue;
    seen.add(id);
    recipients.push(id);
  }
  const groups = [];
  for (const raw of rawGroups) {
    const id = userId(raw);
    if (id === null) return null;
    if (id === EVERYONE_IN_THREAD_GROUP) return null; // already the widest audience
    if (!groups.includes(id)) groups.push(id);
  }
  const author = userId(trigger.senderId);
  if (author !== null && author !== bot && !seen.has(author)) recipients.push(author);
  return recipients.length || groups.length ? { recipients, groups } : null;
}

/** True when a message/comment was authored by Stacksbot itself (self-loop guard). */
export function isSelfAuthored(creatorId, botUserId) {
  return String(creatorId) === String(botUserId);
}

/**
 * Given fetched items (comments or conversation_messages) and the last-processed
 * cursor, return the new, non-self items in chronological order. Twist orders by
 * monotonically increasing `obj_index` per thread/conversation.
 * @param {Array<{obj_index:number, creator:any}>} items
 * @param {number} cursorObjIndex  last processed obj_index (-Infinity for none)
 * @param {string|number} botUserId
 */
export function newInboundItems(items, cursorObjIndex, botUserId) {
  return items
    .filter((it) => typeof it.obj_index === "number" && it.obj_index > cursorObjIndex)
    .filter((it) => !isSelfAuthored(it.creator, botUserId))
    .sort((a, b) => a.obj_index - b.obj_index);
}

/** Next cursor value after processing items (highest obj_index seen, incl. self). */
export function advanceCursor(prevCursor, items) {
  return items.reduce(
    (max, it) => (typeof it.obj_index === "number" && it.obj_index > max ? it.obj_index : max),
    prevCursor,
  );
}

/**
 * Cursor to seed on the FIRST sight of a thread/conversation. A thread is only polled
 * once it has a direct @mention, so naively baselining to the latest obj_index swallows
 * that very first mention (it gets treated as backlog and is never answered). Instead,
 * baseline only over items that predate the poller coming online — everything posted at
 * or after `freshSinceTs` stays above the returned cursor and is processed normally, so
 * the first mention in a brand-new thread IS answered. Older backlog (and items with no
 * usable posted_ts, treated as backlog for safety) is still baselined away, so a fresh
 * boot never replies to a pile of historical mentions.
 *
 * `fallbackObjIndex` (the conversation's read-marker index) applies ONLY when no items
 * were fetched: it points at the latest item, so folding it into the baseline when items
 * ARE present swallows a fresh message that shares that index — a brand-new conversation's
 * first message sits at obj_index 0 and must beat the cursor, so the baseline over fetched
 * items starts below 0.
 */
export function firstSightCursor(items, fallbackObjIndex, freshSinceTs) {
  if (!items || items.length === 0) return fallbackObjIndex;
  const backlog = items.filter(
    (it) => !(typeof it.posted_ts === "number" && it.posted_ts >= freshSinceTs),
  );
  return advanceCursor(-1, backlog);
}

/**
 * Build the OpenCLAW routing peer for the envelope/session-key builder.
 * Session-key shapes (per channel-routing docs):
 *   dm       → direct  : agent:<id>:twist:dm:<convId>      (persistent, option A)
 *   groupdm  → group   : agent:<id>:twist:group:conv:<id>  (respond on mention)
 *   thread   → group   : agent:<id>:twist:group:thread:<id> (separate per thread)
 * @param {{ kind:"dm"|"groupdm"|"thread", conversationId?:string|number, threadId?:string|number }} p
 * @returns {{ peerKind:"direct"|"group", peerId:string, isGroup:boolean }}
 */
export function routingPeer({ kind, conversationId, threadId }) {
  if (kind === "dm") {
    return { peerKind: "direct", peerId: `dm:${conversationId}`, isGroup: false };
  }
  if (kind === "groupdm") {
    return { peerKind: "group", peerId: `conv:${conversationId}`, isGroup: true };
  }
  return { peerKind: "group", peerId: `thread:${threadId}`, isGroup: true };
}

// A cron-delivered final message is the deliverable itself (AGENTS.md: "whatever
// you end with IS what gets posted"). The recurring leak is the agent tool-posting
// the real report mid-run and then ending with a meta-recap about having done so —
// "Delivered — already posted…", "Run complete — the summary has already been
// posted…", "Understood. The message has already been delivered…" — which the cron
// announce path then posts to the thread as noise (10 in the 9 days to 2026-09-03).
// Bounded the same way as isBareCronFailureAlert: header-less, short, and the FIRST
// paragraph must be about the delivery having already happened. A report (opens with
// the signature header), a one-line "nothing today" deliverable, or an answer that
// merely starts with "Understood —" all fall through and post.
const META_RECAP_MAX_CHARS = 1500;
// The opener tolerates a leading status marker (✅ / ❌ / ⚠️ …) and a short job label
// before a "done|complete|finished — posted|delivered|already" clause: live 2026-09-05
// the cron delivery re-posted "✅ Batch Grade Creative Network done — posted the run
// summary to G3D: Hiring thread 7080480" four seconds after the job's own summary.
const META_RECAP_OPENER = /^(?:[^\p{L}\p{N}\s]+\s*)?(?:(?:Delivered|Run complete|Understood|Got it|Digest delivered|Report delivered|Summary delivered|Already (?:posted|delivered)|The (?:report|digest|summary|message)(?:'s| is| was| has been)? already)\b|[^\n—–-]{0,80}?\b(?:done|complete|completed|finished)\b\s*[—–:-]\s*(?:posted|delivered|already|report (?:already )?(?:posted|delivered)|summary (?:already )?(?:posted|delivered)))/iu;
const META_RECAP_EVIDENCE = /\b(already (been )?(posted|delivered)|delivered to (the )?(correct|designated|deliver[- ]to)|posted to (the )?(correct|designated|deliver[- ]to)|Deliver[- ]To (target|thread|field|destination)|delivered — |delivered to twist|twist:thread:\d+|thread:? ?\d{6,})/i;

/**
 * True for a header-less cron final message whose first paragraph says the real
 * deliverable was ALREADY posted (the double-post recap). Fails toward posting.
 */
export function isCronMetaRecap(text) {
  const s = typeof text === "string" ? text.trim() : "";
  if (!s || s.length > META_RECAP_MAX_CHARS) return false;
  if (/^#\s.*via \[Stacksbot\]\(/m.test(s)) return false; // carries (or contains) a real report header
  const first = s.split(/\n\s*\n/)[0].replace(/\s+/g, " ");
  if (first.length > 400) return false; // real content, not a recap line
  if (!META_RECAP_EVIDENCE.test(first)) return false;
  if (META_RECAP_OPENER.test(first)) return true;
  // Live 2026-09-05 14:03Z: "✅ <job> done — grading run complete for this cycle. Delivered
  // to Twist thread 7080480 …" — the completion clause and the delivery evidence sat in
  // different sentences. A first SENTENCE that declares completion, with delivery evidence
  // anywhere in the (short) first paragraph, is the same recap.
  const firstSentence = first.split(/(?<=[.!])\s+/)[0];
  if (META_RECAP_COMPLETION.test(firstSentence)) return true;
  // Live 2026-09-06 12:03Z: "Observations Digest delivered to thread 7882650." — opens with
  // the job name, no completion word; the first sentence IS the delivery claim. A short first
  // sentence whose verb is delivered/posted/sent, with the evidence already matched, is the
  // recap. (A real report never starts by saying where it was delivered; it carries a header.)
  return firstSentence.length <= 200 && META_RECAP_DELIVERY_VERB.test(firstSentence);
}
const META_RECAP_COMPLETION = /\b(?:done|complete|completed|finished|wrapped up)\b/i;
const META_RECAP_DELIVERY_VERB = /\b(?:delivered|posted|sent)\b/i;
