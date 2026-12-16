// twist-plugin-515: runStoppableMonitor is the plugin's own copy of the adapter OpenClaw
// 2026.9.6 exported as runStoppablePassiveMonitor (gone from the SDK after it): await
// start(), stay pending until the abort signal fires, then call the monitor's stop() once.
import test from "node:test";
import assert from "node:assert/strict";
import { runStoppableMonitor } from "../src/stoppable-monitor.js";

const tick = () => new Promise((r) => setImmediate(r));

/** A monitor whose start() resolves when `release()` is called, counting stop() calls. */
function fakeMonitor() {
  const calls = { start: 0, stop: 0 };
  let release;
  const started = new Promise((r) => {
    release = r;
  });
  const start = async () => {
    calls.start++;
    await started;
    return { stop: () => calls.stop++ };
  };
  return { calls, start, release: () => release() };
}

/** Tracks whether a promise has settled. */
function watch(p) {
  const s = { settled: false, error: undefined };
  p.then(
    () => {
      s.settled = true;
    },
    (e) => {
      s.settled = true;
      s.error = e;
    },
  );
  return s;
}

test("515: runStoppableMonitor starts the monitor, stays pending until abort, then stops it once", async () => {
  const ac = new AbortController();
  const m = fakeMonitor();
  const run = watch(runStoppableMonitor({ abortSignal: ac.signal, start: m.start }));
  m.release();
  await tick();
  assert.equal(m.calls.start, 1);
  assert.equal(m.calls.stop, 0, "no stop before abort");
  assert.equal(run.settled, false, "pending while the monitor runs");
  ac.abort();
  await tick();
  assert.equal(m.calls.stop, 1);
  assert.equal(run.settled, true);
  assert.equal(run.error, undefined);
});

test("515: an abort before start resolves stops the monitor once, after it has started", async () => {
  const ac = new AbortController();
  const m = fakeMonitor();
  const run = watch(runStoppableMonitor({ abortSignal: ac.signal, start: m.start }));
  ac.abort();
  await tick();
  assert.equal(m.calls.stop, 0, "nothing to stop yet");
  assert.equal(run.settled, false);
  m.release();
  await tick();
  assert.equal(m.calls.stop, 1);
  assert.equal(run.settled, true);
});

test("515: a signal already aborted at the call still starts, then stops once", async () => {
  const ac = new AbortController();
  ac.abort();
  const m = fakeMonitor();
  m.release();
  await runStoppableMonitor({ abortSignal: ac.signal, start: m.start });
  assert.deepEqual(m.calls, { start: 1, stop: 1 });
});

test("515: a second abort does not stop the monitor again", async () => {
  const ac = new AbortController();
  const m = fakeMonitor();
  m.release();
  const run = runStoppableMonitor({ abortSignal: ac.signal, start: m.start });
  await tick();
  ac.abort();
  ac.abort();
  ac.signal.dispatchEvent(new Event("abort"));
  await run;
  await tick();
  assert.equal(m.calls.stop, 1);
});

test("515: a start that fails rejects with its error, without waiting for an abort", async () => {
  const ac = new AbortController();
  const err = new Error("no token");
  await assert.rejects(
    runStoppableMonitor({
      abortSignal: ac.signal,
      start: async () => {
        throw err;
      },
    }),
    (e) => e === err,
  );
  assert.equal(ac.signal.aborted, false, "rejected before any abort");
});
