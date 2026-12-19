// twist-plugin-557: the channel's on/off switch, channels.twist.enabled. The rule itself is
// SDK-free; channel.test.js holds the account and config.isEnabled that follow it.
import test from "node:test";
import assert from "node:assert/strict";
import { channelEnabled } from "../src/flag.js";
import { FLAG_CASES } from "./helpers/flag-cases.js";

test("557: only enabled: false turns the channel off", () => {
  for (const [section, on] of FLAG_CASES) assert.equal(channelEnabled(section), on, JSON.stringify(section));
});
