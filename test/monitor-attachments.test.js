// twist-plugin-506: the attachment count must travel from the queue item to the message
// handleTwistInbound reads. toNormalizedMessage is a closure inside monitorTwistProvider,
// which needs a live gateway to run, so this reads its source: the one line that carries
// the count must be in that function's returned message.
import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const src = readFileSync(new URL("../src/monitor.js", import.meta.url), "utf8");

test("506: toNormalizedMessage passes the item's attachment count to the message", () => {
  const start = src.indexOf("async function toNormalizedMessage(");
  assert.ok(start >= 0, "toNormalizedMessage exists");
  const end = src.indexOf("\n  }\n", start);
  const body = src.slice(start, end);
  assert.match(body, /^\s+attachmentCount: item\.attachmentCount,$/m);
});
