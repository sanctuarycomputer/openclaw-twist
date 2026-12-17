// Transport-only sweep: everything new gets enqueued by id; no policy here beyond the loop
// guards (self posts, posts by other bots — see bot-senders.js — and muted peers, mutes.js).
// Cursor = refetch bound only. Invariant: cursor advances only after the
// enqueue batch is durably persisted, so nothing below a cursor is un-enqueued.
import { composeCycleSignal } from "./cycle.js";
import { newInboundItems, advanceCursor } from "./routing.js";

const ITEM_FETCH_LIMIT = 30;
// Bound on how much history one poll will walk per container. A truncated poll is NOT
// lossy: the cursor only ever advances over batches we actually fetched and enqueued, so
// the next poll resumes exactly where this one stopped.
export const MAX_PAGES_PER_POLL = 10;

// A thread's opening post whose fetch failed is tried again by later polls: at the next one, then
// after waiting as long again as it has already waited, at most POST_RETRY_MAX_WAIT_MS. The last try
// comes 24 h after the first; the consumer answers nothing older (REPLAY_HORIZON_MS).
const POST_RETRY_FOR_MS = 24 * 3600 * 1000;
const POST_RETRY_MAX_WAIT_MS = 15 * 60 * 1000;
// Bounds after an outage: posts remembered at once, and tries in one poll (the rest wait for the next).
const MAX_PENDING_POSTS = 100;
const MAX_POST_RETRIES_PER_POLL = 3;
// The post's own time limit, well inside the cycle's: a fetch that hangs must not hold back the
// thread's comments. Room for the client's 1 + 2 + 4 s of retries.
const POST_TIMEOUT_MS = 15_000;
// Not readable, not found, gone: trying again can't help.
const POST_GONE = new Set([403, 404, 410]);

/**
 * An opening post still to be read (kept in the queue store).
 * @typedef {object} PendingPost
 * @property {number|string} [channelId]
 * @property {number} freshSinceTs  the fresh-or-backlog line (seconds) when the thread was first seen
 * @property {number} since   first failure, epoch ms
 * @property {number} nextAt  not tried again before this, epoch ms
 */

// Twist puts link previews in `attachments` too, so only files count (entries with
// file_name and file_size); a number only, so queue.json never holds a file name or link.
const fileCount = (attachments) => (Array.isArray(attachments) ? attachments.filter((a) => typeof a?.file_name === "string" && a.file_size != null).length : 0);

/**
 * @param {object} deps
 * @param {(item: object, signal?: AbortSignal) => Promise<void>} [deps.fastAck]
 *   Best-effort "we've seen you" side effect, fired once per NEWLY-enqueued, non-backlog
 *   item right after its batch is durably persisted. The ⏳ a human waits for used to be
 *   added at CLAIM time, so a mention sitting behind N unprocessed items in the same
 *   thread got no visible acknowledgement for N consumer ticks. Acking at ingestion makes
 *   that latency independent of queue depth. WHICH items actually get a reaction is not
 *   decided here (this layer stays transport-only) — the injected implementation applies
 *   the mention/DM rules. Defaults to a no-op.
 * @param {ReturnType<typeof import("./bot-senders.js").createBotSenders>} [deps.botSenders]
 *   Items from a Twist bot account are dropped before they are enqueued, so no turn ever
 *   starts. The cursor still moves over them (advanceCursor reads the raw page), so they are
 *   not refetched. Omitted = nothing is dropped.
 * @param {ReturnType<typeof import("./mutes.js").createMuteList>} [deps.mutes]
 *   Items in a muted conversation or thread are dropped the same way, before they are
 *   enqueued or acked, with the cursor still moving over them. Omitted = nothing is muted.
 */
export function createProducer({ client, queue, cursors, botUserId, freshSinceTs, now, log, abortSignal, fastAck = async () => {}, botSenders, mutes }) {
  // True when `err` is the poll's own signal ending a call (fetch rejects with the signal's
  // reason), not a failure that happened to land after the signal fired.
  const isCutOff = (err) => abortSignal?.aborted === true && err === abortSignal.reason;

  const isBacklog = (firstSight, postedTs, freshSince) => firstSight && !(typeof postedTs === "number" && postedTs >= freshSince);

  /**
   * Persist a batch, THEN ack it. Durability first, always: an ack is cosmetic, but a ⏳ on
   * a message that never made it into the queue is a promise we can't keep.
   *
   * "Newly enqueued" is knowable without changing enqueueAll's `added` count return (other
   * callers, and queue.test.js, rely on it): `queue.has` is exactly enqueueAll's dedup
   * predicate (live items OR tombstones), and nothing awaits between this filter and the
   * enqueue, so the filtered list IS the set enqueueAll adds. A re-seen item is filtered out
   * here and therefore never re-acked.
   *
   * Acks are awaited in order rather than fired off in parallel — a first-sight DM sweep can
   * carry a whole fetch window, and a burst of reaction calls is exactly what a rate limiter
   * punishes. Each one is contained: a rejection is logged and the sweep continues. Because
   * the loop is serial it also checks the abort signal between acks: on shutdown the items
   * are already durable, so the remaining (purely cosmetic) reactions are worth abandoning
   * rather than holding the process open for.
   *
   * `pendingPost` (a thread sweep's opening post, see readOpeningPost) is written with the items.
   */
  async function enqueueAcked(items, pendingPost) {
    // Every sweep path funnels through here (pages, first-sight windows, opening posts), so
    // one filter covers DMs, group DMs and thread comments alike.
    if (botSenders && items.length) {
      await botSenders.prime(items.map((it) => it.senderId), abortSignal);
      items = items.filter((it) => {
        if (!botSenders.isBot(it.senderId)) return true;
        botSenders.noteDropped(it);
        return false;
      });
    }
    if (mutes && items.length) {
      items = items.filter((it) => {
        if (!mutes.isMuted(it.peerId)) return true;
        mutes.noteDropped(it);
        return false;
      });
    }
    const fresh = items.filter((it) => !queue.has(it.id));
    await queue.enqueueAll(fresh, now(), pendingPost);
    // Unconditionally — including when we added nothing. The caller advances the cursor
    // right after this returns, and under CONCURRENT sweeps (webhook fast path racing the
    // poll loop) "we added nothing" can mean "another sweep added them and its fsync is
    // still in flight". Advancing the cursor then would commit a small, fast cursors.json
    // write ahead of the queue.json write it depends on, and a crash in that window drops
    // the messages silently: they are below the cursor, so nothing refetches them.
    // queue.whenPersisted() is the happens-before edge; it also rejects if the write
    // failed, which aborts the sweep before the cursor moves. See queue.js.
    await queue.whenPersisted?.();
    for (const item of fresh) {
      if (abortSignal?.aborted) break;
      if (item.firstSightBacklog) continue; // never answered → never acknowledged
      try {
        // The sweep's own signal goes with it: a reaction is the one Twist call fastAck
        // makes, and without a signal it cannot be cancelled by the per-sweep deadline.
        await fastAck(item, abortSignal);
      } catch (err) {
        // Cut off: the message is queued; pollOnce logs the stop.
        if (!isCutOff(err)) log(`fast-ack failed for ${item.id}: ${String(err)}`);
      }
    }
  }

  function toItem({ raw, kind, peerId, conversationId, threadId, channelId, firstSight, freshSince = freshSinceTs }) {
    return {
      id: kind === "conv" ? `conv-msg:${raw.id}` : kind === "thread" ? `thread-comment:${raw.id}` : `thread-post:${threadId}`,
      kind, peerId, conversationId, threadId, channelId,
      messageId: raw.id, objIndex: raw.obj_index ?? 0,
      senderId: raw.creator, senderName: raw.creator_name ?? String(raw.creator),
      content: raw.content ?? "", postedTs: raw.posted_ts ?? 0,
      // Who Twist notified about THIS post — the audience the reply mirrors (see
      // replyAudience). Carried on the queue item because the turn that replies runs
      // long after the poll that read it, and nothing refetches the comment. Thread
      // objects (the synthesized opening post) carry the same field. Stored verbatim —
      // Twist may report the string EVERYONE — so replyAudience stays the one place
      // that interprets it. null when absent, incl. items queued before this field existed.
      // `groups` is the other half of the audience: a comment left on Twist's default
      // audience records it as a group and leaves `recipients` empty.
      recipients: raw.recipients ?? null,
      groups: raw.groups ?? null,
      attachmentCount: fileCount(raw.attachments),
      firstSightBacklog: isBacklog(firstSight, raw.posted_ts, freshSince),
      state: "queued", attempts: 0, nextAttemptAt: 0, enqueuedAt: now(),
    };
  }

  /**
   * Walk a container FORWARD from its cursor, one ITEM_FETCH_LIMIT-sized ascending page at
   * a time, enqueueing each page before advancing the cursor over it.
   *
   * Why not a single newest-N fetch: Twist's list endpoints default to `order_by=desc`, so
   * `{limit: 30}` returns the NEWEST 30 items. If more than 30 landed between two polls,
   * the older ones were never fetched — yet advanceCursor jumped the cursor past them,
   * silently losing them forever (live-observed: a thread sitting at cursor 810 with latest
   * obj_index 1691). Paging ascending from `cursor + 1` means the cursor can only ever move
   * across items we actually saw.
   *
   * Ordering per page: enqueueAcked(page N) → setCursor(max of page N) → page N+1. A crash
   * anywhere in the walk loses nothing; at worst the next boot refetches one page.
   *
   * @param {(fromObjIndex:number) => Promise<any[]>} fetchPage
   * @param {(raws:any[], cursor:number) => any[]} toItems
   * @returns {Promise<number>} the cursor after the walk
   */
  async function pageForward({ label, cursor, fetchPage, toItems }) {
    let cur = cursor;
    for (let page = 0; page < MAX_PAGES_PER_POLL; page++) {
      const batch = (await fetchPage(cur + 1)) ?? [];
      await enqueueAcked(toItems(batch, cur));
      const next = advanceCursor(cur, batch);
      // advanceCursor never goes backwards, so `stalled` means the page carried nothing
      // above the cursor — a full page like that would otherwise loop forever.
      const stalled = next <= cur;
      if (!stalled) {
        await cursors.setCursor(...label, next);
        cur = next;
      }
      if (stalled && batch.length === ITEM_FETCH_LIMIT) {
        // A FULL page carrying nothing above the cursor is the signature of the API having
        // ignored order_by=asc (we asked to page forward and got the newest window back).
        // Breaking here is the safe move — but it silently stops draining a real backlog,
        // so it must never be quiet.
        log(`sweep ${label.join(":")} pagination STALLED at cursor ${cur}: a full page of ${ITEM_FETCH_LIMIT} carried nothing above the cursor — ordering regression (order_by=asc ignored)?`);
      }
      if (batch.length < ITEM_FETCH_LIMIT || stalled) break; // short page = caught up
      if (page === MAX_PAGES_PER_POLL - 1) {
        log(`sweep ${label.join(":")} hit the ${MAX_PAGES_PER_POLL}-page cap at cursor ${cur} — resuming next poll`);
      }
    }
    return cur;
  }

  async function sweepConversation(c) {
    const convId = c.conversation_id;
    const firstSight = cursors.isFirstSight("conversations", convId);
    const toItems = (raws, cursor) =>
      newInboundItems(raws, cursor, botUserId)
        .filter((m) => !queue.has(`conv-msg:${m.id}`))
        .map((raw) => toItem({ raw, kind: "conv", peerId: `conv:${convId}`, conversationId: convId, firstSight }));

    if (firstSight) {
      // First sight IS the backlog baseline: take the newest window (desc) and start there.
      const messages = (await client.getConversationMessages(convId, { limit: ITEM_FETCH_LIMIT, signal: abortSignal })) ?? [];
      await enqueueAcked(toItems(messages, -1));
      await cursors.setCursor("conversations", convId, advanceCursor(-1, messages));
      return;
    }
    await pageForward({
      label: ["conversations", convId],
      cursor: cursors.getCursor("conversations", convId),
      fetchPage: (from) => client.getConversationMessages(convId, { limit: ITEM_FETCH_LIMIT, fromObjIndex: from, signal: abortSignal }),
      toItems,
    });
  }

  /** When to try a failed opening-post fetch again; null (with the reason logged) when never. */
  function nextTry(threadId, channelId, err, pending, backlog) {
    const at = now();
    const post = pending ?? { channelId, freshSinceTs, since: at };
    let never = null;
    if (POST_GONE.has(err?.status)) never = "Twist won't give it";
    // With a record, the fresh line of the first sight holds, not this process's.
    else if (!pending && backlog) never = "the thread is backlog";
    else if (!pending && queue.pendingPostCount() >= MAX_PENDING_POSTS) never = `${MAX_PENDING_POSTS} others are waiting`;
    else if (at >= post.since + POST_RETRY_FOR_MS) never = "24 h of tries";
    // One line at the first failure and one if it is given up; the tries between are quiet.
    if (never || !pending) log(`thread post fetch failed ${threadId}: ${String(err)}${never ? ` (not tried again: ${never})` : ""}`);
    return never ? null : { ...post, nextAt: at + Math.min(at - post.since, POST_RETRY_MAX_WAIT_MS) };
  }

  /**
   * Read a thread's opening post: what to queue, and the PendingPost to keep (null = none) in the same
   * write. A failed fetch doesn't throw, so the comments don't wait for the post; a cut-off one does.
   */
  async function readOpeningPost(threadId, channelId, backlog = false) {
    const pending = queue.getPendingPost(threadId);
    const read = (items, post) => ({ items, pendingPost: { threadId, post } });
    if (queue.has(`thread-post:${threadId}`)) return read([], null);
    let post;
    try {
      const { signal } = composeCycleSignal(abortSignal, { deadlineMs: POST_TIMEOUT_MS });
      post = await client.getThread(threadId, signal);
    } catch (err) {
      // Nothing is written: a new thread stays new, a pending post stays pending.
      if (isCutOff(err)) throw err;
      return read([], nextTry(threadId, channelId, err, pending, backlog));
    }
    if (!post || String(post.creator) === String(botUserId)) return read([], null);
    const raw = { ...post, id: post.id, obj_index: 0 };
    return read([toItem({ raw, kind: "thread-post", peerId: `thread:${threadId}`, threadId, channelId, firstSight: true, freshSince: pending?.freshSinceTs })], null);
  }

  /** Try a pending opening post again; only the post is queued. */
  async function retryPost(threadId) {
    // This poll's sweep of the same thread, new again after a lost cursor write, may have dealt with it.
    const pending = queue.getPendingPost(threadId);
    if (!pending || pending.nextAt > now()) return;
    const { items, pendingPost } = await readOpeningPost(threadId, pending.channelId);
    await enqueueAcked(items, pendingPost);
  }

  async function sweepThread(t) {
    const threadId = t.thread_id;
    const firstSight = cursors.isFirstSight("threads", threadId);
    const toItems = (raws, cursor) =>
      newInboundItems(raws, cursor, botUserId)
        .filter((cm) => !queue.has(`thread-comment:${cm.id}`))
        .map((raw) => toItem({ raw, kind: "thread", peerId: `thread:${threadId}`, threadId, channelId: t.channel_id, firstSight }));

    let nextCursor;
    if (firstSight) {
      const comments = (await client.getThreadComments(threadId, { limit: ITEM_FETCH_LIMIT, signal: abortSignal })) ?? [];
      // The post is older than its comments: one behind the fresh line makes it backlog, never answered.
      const backlog = comments.some((cm) => cm.posted_ts < freshSinceTs);
      const { items, pendingPost } = await readOpeningPost(threadId, t.channel_id, backlog);
      // One write for both, before the cursor: a thread with a cursor gets its post from the pending list only.
      await enqueueAcked([...toItems(comments, -1), ...items], pendingPost);
      nextCursor = advanceCursor(-1, comments);
      await cursors.setCursor("threads", threadId, nextCursor);
    } else {
      nextCursor = await pageForward({
        label: ["threads", threadId],
        cursor: cursors.getCursor("threads", threadId),
        fetchPage: (from) => client.getThreadComments(threadId, { limit: ITEM_FETCH_LIMIT, fromObjIndex: from, signal: abortSignal }),
        toItems,
      });
    }
    if (Number.isFinite(nextCursor) && nextCursor >= 0) {
      try { await client.markThreadRead(threadId, nextCursor, abortSignal); } catch (err) {
        // Cut off: the messages are queued and the next poll marks it read; pollOnce logs the stop.
        if (!isCutOff(err)) log(`markThreadRead ${threadId} failed: ${String(err)}`);
      }
    }
  }

  /**
   * Build the thread descriptor sweepThread expects from nothing but an id.
   *
   * `channel_id` matters: it becomes the queued item's channelId and therefore the
   * message's groupId, which is what `resolveRequireMention` keys per-channel policy off.
   * The poll path gets it from `threads/get_unread`; here it comes from an authenticated
   * `threads/getone`. It deliberately does NOT come from the webhook payload — that body is
   * unsigned, and letting a forged `channel_id` through would let an attacker pick which
   * channel's mention policy applies. A failed lookup degrades to the wildcard policy
   * (requireMention defaults to true), never to a more permissive one.
   */
  async function threadContainer(threadId) {
    try {
      const thread = await client.getThread(threadId, abortSignal);
      return { thread_id: threadId, channel_id: thread?.channel_id };
    } catch (err) {
      log(`sweepContainer: thread ${threadId} metadata fetch failed: ${String(err)}`);
      return { thread_id: threadId };
    }
  }

  const NOTHING_READ = "unread conversations and threads not read";
  const sweepsLeft = (n, kind) => `${n} ${kind} sweep${n === 1 ? "" : "s"} left`;

  /** Sweep `list` in order until the signal fires; a sweep that fails is logged and the rest go on.
   *  @returns {Promise<number>} how many sweeps were cut off or never started */
  async function sweepEach(list, sweep, logFailure) {
    for (const [i, container] of list.entries()) {
      if (abortSignal?.aborted) return list.length - i;
      try {
        await sweep(container);
      } catch (err) {
        if (isCutOff(err)) return list.length - i;
        logFailure(container, err);
      }
    }
    return 0;
  }

  /** The one line of a poll its signal ended. */
  function stopPoll(left) {
    const { reason } = abortSignal;
    const outOfTime = reason?.name === "TimeoutError";
    log(`poll stopped${outOfTime ? ", it timed out" : " by shutdown"} (${String(reason)}): ${left}`);
    if (outOfTime) throw reason;
  }

  return {
    /**
     * Sweep ONE container, using exactly the same machinery pollOnce uses for it — same
     * cursor, same dedup, same fast-ack, same mark-read. This is the targeted entry point
     * webhook hints funnel into: the hint says *where* to look, this re-fetches *what* is
     * actually there from the Twist API with our own token.
     *
     * It is not a shortcut around the queue: a container swept here is indistinguishable
     * afterwards from one swept by the poll loop, so a webhook that never arrives costs
     * nothing but latency.
     *
     * THE UNTRACKED-THREAD GATE. A targeted sweep must only ever ACCELERATE work the poll
     * would do anyway — it must never widen what gets ingested. For threads the two paths
     * are not symmetric: pollOnce filters unread threads to `direct_mention` before
     * sweeping, so a thread the bot was never mentioned in is never first-sighted. A hint,
     * by contrast, names whatever container the upstream integration is installed on. So a
     * hint for a thread with NO cursor (never tracked) would first-sight it and pull its
     * newest fetch window into the durable queue — items the poll path would never have
     * touched. The consumer would skip them terminally and correctly, but they are durable
     * rows with 30-day tombstones, so a workspace-wide integration would turn all channel
     * chatter into permanent queue growth.
     *
     * Untracked containers therefore do NOT get a targeted sweep. The hint degrades to
     * "run a full poll", which applies the `direct_mention` filter exactly as today: a
     * brand-new thread that DOES mention the bot is still picked up promptly (the hint
     * triggered the poll), and chatter-only threads cost nothing durable. The enhancement
     * stays purely accelerative.
     *
     * CONVERSATIONS ARE GATED THE SAME WAY, for a different reason. pollOnce sweeps
     * conversations off the UNREAD list, so it only ever touches conversations Twist says
     * have traffic for us. An ungated hint would instead let a caller name any
     * conversation id at all and have the bot fetch it — an authenticated enumeration
     * primitive (probe which ids exist, and warm them into our queue) handed to whoever
     * holds the URL token. Gating on "we already track it" removes that entirely. A
     * genuinely new conversation is not lost: the hint still schedules a full poll, and
     * the poll picks it up from the unread set exactly as it does today.
     *
     * @param {{kind: "thread"|"conversation", id: string|number}} hint
     * @returns {Promise<{swept: boolean, reason?: "untracked-thread"|"untracked-conversation"}>}
     *   `swept:false` means the caller should schedule a full poll instead; not an error.
     */
    async sweepContainer({ kind, id } = {}) {
      if (id === undefined || id === null || id === "") throw new Error("sweepContainer: id is required");
      // Twist ids are integers everywhere else in this pipeline (the poll path reads them
      // off API responses as numbers, and markThreadRead POSTs them as numbers). A hint
      // arrives as a string, so it is coerced HERE, at the boundary, rather than leaving a
      // string to travel into request bodies and cursor keys.
      const numericId = Number(id);
      if (!Number.isSafeInteger(numericId) || numericId <= 0) {
        throw new Error(`sweepContainer: id must be a positive integer id, got ${JSON.stringify(id)}`);
      }
      if (kind === "conversation") {
        if (cursors.isFirstSight("conversations", numericId)) {
          return { swept: false, reason: "untracked-conversation" };
        }
        await sweepConversation({ conversation_id: numericId });
        return { swept: true };
      }
      if (kind === "thread") {
        if (cursors.isFirstSight("threads", numericId)) return { swept: false, reason: "untracked-thread" };
        await sweepThread(await threadContainer(numericId));
        return { swept: true };
      }
      throw new Error(`sweepContainer: unknown container kind ${JSON.stringify(kind)}`);
    },

    /**
     * Sweep everything Twist reports unread. Once the signal fires, no further sweep or list starts and
     * the poll logs ONE line with the sweeps it left (the cut-off one included), not one per
     * container. No cursor has moved past an unqueued message, so the next poll or process
     * picks the rest up.
     * Out of time (the cycle deadline) also rejects, so an abandoned cycle does not go on to
     * claim work; a shutdown resolves, and the monitor is already stopped.
     */
    async pollOnce() {
      if (abortSignal?.aborted) return stopPoll(NOTHING_READ);
      let convs;
      try {
        convs = await client.getUnreadConversations(abortSignal);
      } catch (err) {
        if (isCutOff(err)) return stopPoll(NOTHING_READ);
        throw err;
      }
      const convsLeft = await sweepEach(convs, sweepConversation, (c, err) => log(`conv sweep ${c.conversation_id} failed: ${String(err)}`));
      const threadsUnread = `${sweepsLeft(convsLeft, "conversation")}, unread threads not read`;
      if (abortSignal?.aborted) return stopPoll(threadsUnread);
      let unread;
      try {
        unread = await client.getUnreadThreads(abortSignal);
      } catch (err) {
        if (isCutOff(err)) return stopPoll(threadsUnread);
        throw err;
      }
      // Listed before the sweeps, so a post that fails in this poll waits for a later one.
      const retries = queue.duePosts(now()).slice(0, MAX_POST_RETRIES_PER_POLL).map((id) => ({ thread_id: id, postOnly: true }));
      const threads = [...unread.filter((t) => t.direct_mention), ...retries];
      const threadsLeft = await sweepEach(threads, (t) => (t.postOnly ? retryPost(t.thread_id) : sweepThread(t)), (t, err) => log(`thread sweep ${t.thread_id} failed: ${String(err)}`));
      if (abortSignal?.aborted) stopPoll(sweepsLeft(threadsLeft, "thread"));
    },
  };
}
