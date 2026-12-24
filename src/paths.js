// The plugin's own state files, in one folder so they survive, or are lost, together. The queue is the delivery
// record; the cursors are only a refetch bound; the webhook trace is diagnostics (never read back, safe to delete).
import { dirname, isAbsolute, join } from "node:path";
import { fileURLToPath } from "node:url";

/**
 * `$OPENCLAW_STATE_DIR/twist-inbox`. Never beside this module when that is set: openclaw runs the plugin from a copy
 * it makes anew at each boot, so a file kept beside the code is gone at the next one. Not `twist-state`: that folder
 * holds cursors and a queue from September 2026, which must not be resumed (twist-plugin-680).
 * With the env var unset or empty (CI, a laptop) it is `.state` in the plugin's own folder. Any other value must be an
 * absolute path: a relative or blank one would put the state in whatever folder the process was started from.
 */
export function stateDir(env) {
  const dir = env.OPENCLAW_STATE_DIR;
  if (!dir) return join(dirname(fileURLToPath(import.meta.url)), "..", ".state");
  if (!isAbsolute(dir)) {
    throw new Error(`twist: OPENCLAW_STATE_DIR is ${JSON.stringify(dir)}, which is not an absolute path: set it to one, since the queue and the plugin's other state files are kept there`);
  }
  return join(dir, "twist-inbox");
}

/** The state files. Asked for at each start, so a folder that is refused is that start's error. */
export function statePaths(env = process.env) {
  const dir = stateDir(env);
  return { cursors: join(dir, "cursors.json"), queue: join(dir, "queue.json"), trace: join(dir, "webhook-trace.jsonl") };
}
