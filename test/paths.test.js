import test from "node:test";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { stateDir, statePaths } from "../src/paths.js";

test("680: the state folder is $OPENCLAW_STATE_DIR/twist-inbox, or .state in the plugin without it", () => {
  assert.equal(stateDir({ OPENCLAW_STATE_DIR: "/state" }), join("/state", "twist-inbox"));
  const beside = join(fileURLToPath(new URL("..", import.meta.url)), ".state");
  assert.equal(stateDir({}), beside);
  assert.equal(stateDir({ OPENCLAW_STATE_DIR: "" }), beside);
  const file = (name) => join("/state", "twist-inbox", name);
  assert.deepEqual(statePaths({ OPENCLAW_STATE_DIR: "/state" }), { cursors: file("cursors.json"), queue: file("queue.json"), trace: file("webhook-trace.jsonl") });
});

test("680: a relative or blank OPENCLAW_STATE_DIR is refused", () => {
  for (const dir of ["state", "./state", "~/state", " "]) assert.throws(() => stateDir({ OPENCLAW_STATE_DIR: dir }), /not an absolute path/, JSON.stringify(dir));
});
