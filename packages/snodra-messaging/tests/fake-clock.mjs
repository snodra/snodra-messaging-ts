/**
 * A deterministic clock for tests: `advance(ms)` runs every callback due by then, in due order,
 * and stops at that time. `jump(ms)` moves time forward without running anything, so a later
 * `advance(0)` is one blocked/late tick at the new time. It has no real timers. `pendingTimers()`
 * is how a test proves the heartbeat loop left none behind.
 */
export function fakeClock(start = 0) {
  let now = start;
  let nextId = 1;
  const timers = new Map();

  function setTimeout(callback, delayMs) {
    if (!Number.isFinite(delayMs) || delayMs < 0) {
      throw new RangeError(`invalid delay: ${delayMs}`);
    }
    const id = nextId;
    nextId += 1;
    timers.set(id, { id, at: now + delayMs, callback });
    return id;
  }

  function clearTimeout(id) {
    timers.delete(id);
  }

  function advance(milliseconds) {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) {
      throw new RangeError(`invalid advance: ${milliseconds}`);
    }
    const target = now + milliseconds;
    for (;;) {
      let due;
      for (const timer of timers.values()) {
        if (timer.at > target) {
          continue;
        }
        if (due === undefined || timer.at < due.at || (timer.at === due.at && timer.id < due.id)) {
          due = timer;
        }
      }
      if (due === undefined) {
        break;
      }
      timers.delete(due.id);
      now = Math.max(now, due.at);
      due.callback();
    }
    now = target;
  }

  function jump(milliseconds) {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) {
      throw new RangeError(`invalid jump: ${milliseconds}`);
    }
    now += milliseconds;
  }

  return {
    now: () => now,
    setTimeout,
    clearTimeout,
    advance,
    jump,
    pendingTimers: () => timers.size,
  };
}
