/**
 * The replay ranges of a reset, from what the event store plans (`EventStoreAdmin.plan`); positions
 * are ordered by the event store's `compare` only.
 *
 * `library-authors/writing-a-library.md`, the library-authors' reset contract.
 */

import { type ReplayRange, type ResetTarget, segmentOrder } from '../eventstore.js';

/** The order of two positions of one segment, as the event store gives it. */
export type PositionOrder = (left: string, right: string) => number;

/**
 * The replay ranges of a reset whose plan is `moves` (one per segment it moves) over `open` (the
 * ranges still open): only the moves that replay, `[start, until)` with `until` set and `start`
 * before it, never for `latest`; a segment that still has an open range gets
 * `[start, max(until, open until))` (that range's records past `until` were not replayed yet and
 * their markers are gone). In segment order.
 */
export function replaying(
  moves: readonly ReplayRange[],
  target: ResetTarget,
  open: readonly ReplayRange[],
  compare: PositionOrder,
): ReplayRange[] {
  if (target.kind === 'latest') {
    return [];
  }
  return moves
    .filter((move) => {
      if (move.until === '') return false;
      const order = tryOrder(compare, move.start, move.until);
      return order !== undefined && order < 0;
    })
    .map((move) => {
      let until = move.until;
      for (const range of open) {
        if (range.source === move.source && range.segment === move.segment) {
          const order = tryOrder(compare, until, range.until);
          if (order !== undefined && order < 0) {
            until = range.until;
          }
        }
      }
      return { ...move, until };
    })
    .sort((left, right) => segmentOrder(left.segment, right.segment));
}

/**
 * The replay ranges after the reset: `open` without the ranges of the segments that got a new one,
 * then the `added` ones; sorted by source, segment (in segment order) and `start`.
 */
export function merged(
  open: readonly ReplayRange[],
  added: readonly ReplayRange[],
  compare: PositionOrder,
): ReplayRange[] {
  const kept = open.filter(
    (range) => !added.some((gain) => gain.source === range.source && gain.segment === range.segment),
  );
  return [...kept, ...added].sort((left, right) => {
    if (left.source !== right.source) {
      return left.source < right.source ? -1 : 1;
    }
    const bySegment = segmentOrder(left.segment, right.segment);
    if (bySegment !== 0) {
      return bySegment;
    }
    const order = tryOrder(compare, left.start, right.start);
    if (order !== undefined) {
      return order;
    }
    return left.start < right.start ? -1 : left.start > right.start ? 1 : 0;
  });
}

/** `compare(a, b)`, or undefined when the store cannot order the positions (order unknown). */
function tryOrder(compare: PositionOrder, a: string, b: string): number | undefined {
  try {
    return compare(a, b);
  } catch {
    return undefined;
  }
}
