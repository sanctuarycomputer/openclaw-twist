// [channels.twist section, whether the channel is on]. Off is written one way, so a missing or
// mistyped key can't turn the channel off unseen.
export const FLAG_CASES = [
  [undefined, true],
  [null, true],
  [{}, true],
  [{ enabled: true }, true],
  [{ enabled: undefined }, true],
  [{ enabled: null }, true],
  [{ enabled: "false" }, true],
  [{ enabled: 0 }, true],
  [{ enabled: false }, false],
];
