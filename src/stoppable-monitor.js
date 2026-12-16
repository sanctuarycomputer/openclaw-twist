// The plugin's own stoppable-monitor adapter, a copy of the one OpenClaw 2026.9.6 exported from
// plugin-sdk/extension-shared (gone from the SDK after it, so the plugin keeps its own).
/**
 * Awaits start(), stays pending until abortSignal fires (at once if it already has), then calls
 * the monitor's stop() once, without waiting on what stop() returns. A failed start() rejects
 * and stops nothing; a stop() that throws rejects the run. With no signal it waits forever, as
 * 2026.9.6 did; the gateway always passes one.
 * @param {{ abortSignal?: AbortSignal, start: () => Promise<{ stop: () => unknown }> }} params
 */
export async function runStoppableMonitor({ abortSignal, start }) {
  const monitor = await start();
  try {
    await new Promise((resolve) => {
      if (!abortSignal) return;
      if (abortSignal.aborted) return resolve();
      abortSignal.addEventListener("abort", () => resolve(), { once: true });
    });
  } finally {
    monitor.stop();
  }
}

