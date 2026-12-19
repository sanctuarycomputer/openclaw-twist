/** Whether the channel is on: everything but `enabled: false` is, so a missing or mistyped key can't turn it off unseen. */
export const channelEnabled = (section) => section?.enabled !== false;
