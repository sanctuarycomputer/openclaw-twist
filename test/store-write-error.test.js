// twist-plugin-680: a store that can't write says so at error level once, and again only after a write has worked.
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createQueueStore } from "../src/queue.js";
import { createCursorStore } from "../src/state.js";

const STORES = {
  queue: { create: createQueueStore, write: (s, n) => s.enqueueAll([{ id: `conv-msg:${n}` }], n) },
  cursor: { create: createCursorStore, write: (s, n) => s.setCursor("threads", 1, n) },
};
for (const [name, { create, write }] of Object.entries(STORES)) {
  test(`680: a failing ${name} store is one error line per run of failures, and still rejects`, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "twist-680-"));
    t.after(() => rmSync(dir, { recursive: true, force: true }));
    const folder = join(dir, "inbox");
    const file = join(folder, `${name}.json`);
    const errors = [];
    const store = create(file, { logError: (m) => errors.push(m) });
    await store.load();
    // Made only after the load: a file where the folder goes, so every write fails, for root too.
    writeFileSync(folder, "");
    await assert.rejects(write(store, 1));
    await assert.rejects(write(store, 2));
    assert.equal(errors.length, 1, "one line for two failures");
    assert.ok(errors[0].includes(`cannot save ${file}: Error: E`), errors[0]);
    rmSync(folder);
    await write(store, 3);
    assert.equal(errors.length, 1, "none for a write that works");
    rmSync(folder, { recursive: true });
    writeFileSync(folder, "");
    await assert.rejects(write(store, 4));
    assert.equal(errors.length, 2, "one more once a write had worked");
  });

  test(`680: a logger that throws is called once by a failing ${name} store, and is no unhandled rejection`, async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "twist-680-"));
    const unhandled = [];
    const onUnhandled = (err) => unhandled.push(String(err));
    process.on("unhandledRejection", onUnhandled);
    t.after(() => {
      process.off("unhandledRejection", onUnhandled);
      rmSync(dir, { recursive: true, force: true });
    });
    let calls = 0;
    const store = create(join(dir, "inbox", `${name}.json`), { logError: () => { calls++; throw new Error("logger"); } });
    await store.load();
    writeFileSync(join(dir, "inbox"), "");
    await assert.rejects(write(store, 1), /EEXIST|ENOTDIR/);
    await assert.rejects(write(store, 2), /EEXIST|ENOTDIR/);
    await new Promise((r) => setTimeout(r, 20));
    assert.deepEqual({ calls, unhandled }, { calls: 1, unhandled: [] });
  });
}
