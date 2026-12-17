/**
 * The in-memory event store: the whole event-store contract inside one process, for tests, local
 * runs and single-process demos, with no infrastructure.
 *
 * - **One log per source**, split into a fixed number of segments (four by default) named `0` to
 *   `n - 1`; an event's key goes to segment `FNV-1a 64(UTF-8 bytes) mod n` (events without a key go
 *   round the segments from `0`), so events of one key keep their publish order. Positions are the
 *   decimal indexes of a segment's events, from `0`. Member ids are `memory-<n>`.
 * - **A subscription per name**, shared by every `subscribe` of that name in the process
 *   (competing instances): its segments are spread over its members, and a segment moves to another
 *   member only after the one holding it saw it revoked or closed. There is no drop notification: an
 *   instance that stops calling `next` keeps its segments until it closes. The committed positions
 *   are kept per name in memory.
 * - **Capabilities** `replay`, `browse` and `lag`: `segments()` reports a lag, `admin` moves the
 *   committed positions, and `browse` is declared as the Kotlin capability set does (the library
 *   has no event browser interface); no `native-dead-letter` (the dead letters stay in the message
 *   store).
 * - **Not durable**: it keeps every event it is given until the process ends, and loses them all
 *   then. Bounding what it holds is the caller's concern (a test, a demo); the constructor warns
 *   that it is not durable.
 *
 * One instance serves every service instance of a test: hand the same store to each subscription to
 * make them compete.
 */

import {
  type Assigned,
  type Capability,
  type Delivery,
  type EventStore,
  type EventStoreAdmin,
  EventStoreInvalidError,
  EventStoreRejectedError,
  EventStoreSubscribersActiveError,
  type EventStoreSubscription,
  type OutgoingEvent,
  type ReplayRange,
  type ResetTarget,
  type Revoked,
  type SegmentStatus,
  type SubscriptionEvent,
  type SubscriptionSpec,
  segmentOrder,
} from './eventstore.js';
import { LogSegments, segmentOf } from './internal/log-segments.js';
import { notAnOffset, parseDecimalPosition } from './internal/positions.js';

/** Segments per source unless configured otherwise. */
export const DEFAULT_SEGMENTS = 4;

/** The most segments per source. */
export const MAX_SEGMENTS = 1024;

/** The store's name, reported to the hub as the processors' event store. */
const NAME = 'memory';

/** What the store offers: replay, browse (as the Kotlin capability set does) and lag. */
const CAPABILITIES: ReadonlySet<Capability> = new Set(['replay', 'browse', 'lag']);

/** One subscription name's committed positions, its members (in joining order) and which member holds each segment. */
class Group {
  readonly committed = new Map<number, number>();
  members: number[] = [];
  readonly holders = new Map<number, number>();

  /** The member a segment goes to: the members share the segments round robin. */
  target(segment: number): number | undefined {
    if (this.members.length === 0) {
      return undefined;
    }
    return this.members[segment % this.members.length];
  }

  /** `member` leaves: its segments are free for the others. */
  leave(member: number): void {
    this.members = this.members.filter((other) => other !== member);
    for (const [segment, holder] of this.holders) {
      if (holder === member) {
        this.holders.delete(segment);
      }
    }
  }
}

/** What every subscription of one store shares. */
interface Shared {
  readonly segments: number;
  readonly logs: LogSegments;
  /** The groups of one subscription name, by source. */
  readonly groups: Map<string, Map<string, Group>>;
  nextMember: number;
  /** Where the next event without a key goes (round robin from segment 0, shared by every source). */
  spread: number;
  /** Bumped on every change a subscription may wait for. */
  version: number;
  readonly waiters: Set<() => void>;
}

function groupOf(shared: Shared, spec: SubscriptionSpec): Group | undefined {
  return shared.groups.get(spec.name)?.get(spec.source);
}

function groupFor(shared: Shared, spec: SubscriptionSpec): Group {
  let bySource = shared.groups.get(spec.name);
  if (bySource === undefined) {
    bySource = new Map();
    shared.groups.set(spec.name, bySource);
  }
  let group = bySource.get(spec.source);
  if (group === undefined) {
    group = new Group();
    bySource.set(spec.source, group);
  }
  return group;
}

/** Wakes every subscription waiting for a change of the store. */
function wake(shared: Shared): void {
  shared.version += 1;
  const waiters = [...shared.waiters];
  shared.waiters.clear();
  for (const resume of waiters) {
    resume();
  }
}

/** Waits until `wake` ran after `version` was read; cancel-safe. */
async function waitForChange(shared: Shared, version: number): Promise<void> {
  while (shared.version === version) {
    await new Promise<void>((resolve) => {
      shared.waiters.add(resolve);
    });
  }
}

/** A decimal index written canonically (no sign, no leading zero, no overflow), else undefined. */
function canonicalIndex(text: string): number | undefined {
  if (!/^(?:0|[1-9][0-9]*)$/.test(text)) {
    return undefined;
  }
  const value = Number(text);
  return Number.isSafeInteger(value) ? value : undefined;
}

/** The in-memory event store: see the module comment. */
export class MemoryEventStore implements EventStore {
  readonly name = NAME;
  readonly capabilities: ReadonlySet<Capability> = CAPABILITIES;
  readonly #shared: Shared;

  /**
   * `segments` is the number of segments every source has, 1 to `MAX_SEGMENTS`
   * (`DEFAULT_SEGMENTS` by default): how many instances of one service can share a processor's
   * events. The constructor warns once that the store is not durable.
   */
  constructor(options: { readonly segments?: number } = {}) {
    const segments = options.segments ?? DEFAULT_SEGMENTS;
    if (!Number.isInteger(segments) || segments < 1 || segments > MAX_SEGMENTS) {
      throw new EventStoreInvalidError(
        `the in-memory event store takes 1 to ${MAX_SEGMENTS} segments, not ${segments}`,
      );
    }
    this.#shared = {
      segments,
      logs: new LogSegments(segments),
      groups: new Map(),
      nextMember: 0,
      spread: 0,
      version: 0,
      waiters: new Set(),
    };
    process.emitWarning('the in-memory event store is not durable: every event is lost when the process ends', {
      code: 'SNODRA_MEMORY_EVENT_STORE',
    });
  }

  supports(capability: Capability): boolean {
    return this.capabilities.has(capability);
  }

  /**
   * Appends at once: a keyed event to its key's segment, an unkeyed one to the next segment in
   * turn. An event without a source is refused with `EventStoreRejectedError`.
   */
  async publish(event: OutgoingEvent): Promise<void> {
    if (event.source === '') {
      throw new EventStoreInvalidError('the event has no source');
    }
    const shared = this.#shared;
    const segment = event.key === undefined ? this.#nextSpreadSegment() : segmentOf(event.key, shared.segments);
    const log = shared.logs.source(event.source);
    const now = Date.now();
    const last = log.last(segment);
    // A segment's append times never go back, so a time-targeted reset has one meaning even if the
    // clock does not.
    const timestampMs = last === undefined ? now : Math.max(last.timestampMs, now);
    log.append(segment, {
      key: event.key,
      headers: { ...event.headers },
      payload: event.payload.slice(),
      timestampMs,
    });
    wake(shared);
  }

  /** Joins at once as one more instance of `spec.name`. */
  async subscribe(spec: SubscriptionSpec): Promise<EventStoreSubscription> {
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    const shared = this.#shared;
    shared.logs.source(spec.source);
    shared.nextMember += 1;
    const member = shared.nextMember;
    groupFor(shared, spec).members.push(member);
    wake(shared);
    return new MemorySubscription(shared, spec, member);
  }

  /**
   * The reset side of `spec`: the group's live members, the plan of every target in segment order,
   * and the apply that moves the committed positions once no member reads.
   */
  admin(spec: SubscriptionSpec): EventStoreAdmin {
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    return new MemoryAdmin(this.#shared, { name: spec.name, source: spec.source });
  }

  /**
   * Positions as canonical decimal indexes, ordered by value; a position that is not one is
   * invalid.
   */
  compare(a: string, b: string): number {
    const first = parseDecimalPosition(a);
    const second = parseDecimalPosition(b);
    if (first === undefined) throw new EventStoreInvalidError(notAnOffset(a));
    if (second === undefined) throw new EventStoreInvalidError(notAnOffset(b));
    return first === second ? 0 : first < second ? -1 : 1;
  }

  #nextSpreadSegment(): number {
    const segment = this.#shared.spread;
    this.#shared.spread = (segment + 1) % this.#shared.segments;
    return segment;
  }
}

/** One instance's subscription of the in-memory event store. */
class MemorySubscription implements EventStoreSubscription {
  readonly #shared: Shared;
  readonly #spec: SubscriptionSpec;
  readonly #member: number;
  /** The segments this subscription holds, with the next position it delivers of each. */
  readonly #cursors = new Map<number, number>();
  #paused = false;
  /** Where the next delivery is looked for first, so a busy segment cannot starve the others. */
  #turn = 0;
  #closed = false;
  /** A `Revoked` was given and no `Assigned` since: the next step closes the change. */
  #changing = false;
  /** An `Assigned` was given: a new subscription's first event is one, empty when it holds nothing. */
  #announced = false;

  constructor(shared: Shared, spec: SubscriptionSpec, member: number) {
    this.#shared = shared;
    this.#spec = spec;
    this.#member = member;
  }

  async next(): Promise<SubscriptionEvent> {
    const shared = this.#shared;
    for (;;) {
      if (this.#closed) {
        throw new EventStoreInvalidError('the subscription is closed');
      }
      const version = shared.version;
      const event = this.#step();
      if (event !== undefined) {
        return event;
      }
      await waitForChange(shared, version);
    }
  }

  /** Commits at once. An acknowledgement of a segment this subscription no longer holds is dropped. */
  async ack(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const index = this.#segment(segment);
    const at = this.#position(position);
    const head = this.#shared.logs.head(this.#spec.source, index);
    if (at >= BigInt(head)) {
      throw new EventStoreInvalidError(`segment ${index} holds no event at ${at} (head ${head})`);
    }
    if (!this.#cursors.has(index)) {
      return;
    }
    const group = groupOf(this.#shared, this.#spec);
    if (group === undefined) {
      return;
    }
    const committed = at + 1n;
    if (committed > BigInt(group.committed.get(index) ?? 0)) {
      group.committed.set(index, Number(committed));
    }
  }

  /** Hands the record and the segment's later events out again; a redelivery only moves back. */
  async redeliver(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const index = this.#segment(segment);
    const at = this.#position(position);
    const head = this.#shared.logs.head(this.#spec.source, index);
    if (at >= BigInt(head)) {
      throw new EventStoreInvalidError(`segment ${index} holds no event at ${at} (head ${head})`);
    }
    const cursor = this.#cursors.get(index);
    if (cursor === undefined) {
      return;
    }
    if (at > BigInt(cursor)) {
      throw new EventStoreInvalidError(
        `position ${at} is ahead of the next position ${cursor} of segment ${index}: a redelivery only moves back`,
      );
    }
    if (at === BigInt(cursor)) {
      return;
    }
    this.#cursors.set(index, Number(at));
    wake(this.#shared);
  }

  pause(): void {
    this.#paused = true;
  }

  resume(): void {
    this.#paused = false;
    wake(this.#shared);
  }

  segments(): readonly SegmentStatus[] {
    const shared = this.#shared;
    const group = groupOf(shared, this.#spec);
    const statuses: SegmentStatus[] = [];
    for (const segment of this.#held()) {
      const head = shared.logs.head(this.#spec.source, segment);
      const position = this.#cursors.get(segment) ?? 0;
      const committed = group?.committed.get(segment);
      statuses.push({
        segment: String(segment),
        position: String(position),
        committed: committed === undefined ? undefined : String(committed),
        head: String(head),
        lag: Math.max(0, head - (committed ?? position)),
      });
    }
    statuses.sort((a, b) => segmentOrder(a.segment, b.segment));
    return statuses;
  }

  takeError(): string | undefined {
    return undefined;
  }

  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    const group = groupOf(this.#shared, this.#spec);
    if (group !== undefined) {
      group.leave(this.#member);
    }
    this.#cursors.clear();
    wake(this.#shared);
  }

  /** What `next` gives now, if anything; never waits. */
  #step(): SubscriptionEvent | undefined {
    const shared = this.#shared;
    const group = groupOf(shared, this.#spec);
    if (group === undefined) {
      return undefined;
    }
    const revoked = this.#held().filter((segment) => group.target(segment) !== this.#member);
    if (revoked.length > 0) {
      for (const segment of revoked) {
        this.#cursors.delete(segment);
        if (group.holders.get(segment) === this.#member) {
          group.holders.delete(segment);
        }
      }
      this.#changing = true;
      wake(shared); // the next holder may take them now
      const event: Revoked = { kind: 'revoked', segments: revoked.map(String) };
      return event;
    }
    const gained: number[] = [];
    for (let segment = 0; segment < shared.segments; segment += 1) {
      if (group.target(segment) !== this.#member || this.#cursors.has(segment)) {
        continue;
      }
      const holder = group.holders.get(segment);
      if (holder !== undefined && holder !== this.#member) {
        continue;
      }
      gained.push(segment);
    }
    if (gained.length > 0) {
      for (const segment of gained) {
        group.holders.set(segment, this.#member);
        this.#cursors.set(segment, group.committed.get(segment) ?? 0);
      }
      this.#changing = false;
      this.#announced = true;
      const event: Assigned = { kind: 'assigned', segments: gained.map(String) };
      return event;
    }
    // Every revocation is closed by an assignment, an empty one when nothing new came; and a new
    // subscription that holds nothing says so (a member, idle).
    if (this.#changing || !this.#announced) {
      this.#changing = false;
      this.#announced = true;
      return { kind: 'assigned', segments: [] };
    }
    if (this.#paused) {
      return undefined;
    }
    const held = this.#held();
    if (held.length === 0) {
      return undefined;
    }
    const log = shared.logs.existing(this.#spec.source);
    if (log === undefined) {
      return undefined;
    }
    for (let index = 0; index < held.length; index += 1) {
      const segment = held[(this.#turn + index) % held.length];
      if (segment === undefined) {
        continue;
      }
      const at = this.#cursors.get(segment) ?? 0;
      const record = log.at(segment, at);
      if (record === undefined) {
        continue;
      }
      this.#cursors.set(segment, at + 1);
      this.#turn = (this.#turn + index + 1) % held.length;
      const delivery: Delivery = {
        kind: 'delivery',
        segment: String(segment),
        position: String(at),
        key: record.key,
        headers: { ...record.headers },
        payload: record.payload.slice(),
        timestampMs: record.timestampMs,
      };
      return delivery;
    }
    return undefined;
  }

  /** The segments this subscription holds, in segment order. */
  #held(): number[] {
    return [...this.#cursors.keys()].sort((a, b) => a - b);
  }

  /** The index of the segment named `name`, which must be one of the store's names. */
  #segment(name: string): number {
    const index = canonicalIndex(name);
    if (index === undefined || index >= this.#shared.segments) {
      throw new EventStoreInvalidError(
        `no segment ${JSON.stringify(name)} (segments 0 to ${this.#shared.segments - 1})`,
      );
    }
    return index;
  }

  /** A position as the store reads it: a canonical decimal event index from 0 to 2^63-1. */
  #position(text: string): bigint {
    const at = parseDecimalPosition(text);
    if (at === undefined) {
      throw new EventStoreInvalidError(notAnOffset(text));
    }
    return at;
  }
}

/**
 * The reset side of one subscription of the in-memory event store: every call answers at once, on
 * the store's own state. A segment's committed position is the next event it delivers after the
 * last acknowledgement, so a reset that moves it replays from there.
 */
class MemoryAdmin implements EventStoreAdmin {
  readonly #shared: Shared;
  readonly #spec: SubscriptionSpec;

  constructor(shared: Shared, spec: SubscriptionSpec) {
    this.#shared = shared;
    this.#spec = spec;
  }

  /** The group's live members (its joining order), empty when none joined. */
  async members(): Promise<readonly string[]> {
    return (groupOf(this.#shared, this.#spec)?.members ?? []).map((member) => `memory-${member}`);
  }

  /**
   * Where `target` moves each segment of the source, from the committed positions now: every
   * segment for the three whole-log targets, the listed ones for `positions`, `until` the committed
   * position (empty when the group never committed), in segment order.
   */
  async plan(target: ResetTarget): Promise<readonly ReplayRange[]> {
    const shared = this.#shared;
    const source = this.#spec.source;
    const log = shared.logs.existing(source); // a target only maps what the source's log holds
    const group = groupOf(shared, this.#spec);
    const rangeOf = (segment: number, start: number): ReplayRange => {
      const committed = group?.committed.get(segment);
      return {
        source,
        segment: String(segment),
        start: String(start),
        until: committed === undefined ? '' : String(committed),
      };
    };
    let ranges: ReplayRange[];
    switch (target.kind) {
      case 'earliest':
        ranges = [];
        for (let segment = 0; segment < shared.segments; segment += 1) {
          ranges.push(rangeOf(segment, 0));
        }
        break;
      case 'latest':
        ranges = [];
        for (let segment = 0; segment < shared.segments; segment += 1) {
          ranges.push(rangeOf(segment, log?.head(segment) ?? 0));
        }
        break;
      case 'timestamp': {
        ranges = [];
        for (let segment = 0; segment < shared.segments; segment += 1) {
          // The first position whose record is at or after the time, the head when none is.
          let at = log?.head(segment) ?? 0;
          if (log !== undefined) {
            for (let position = 0; position < log.head(segment); position += 1) {
              const record = log.at(segment, position);
              if (record !== undefined && record.timestampMs >= target.timestampMs) {
                at = position;
                break;
              }
            }
          }
          ranges.push(rangeOf(segment, at));
        }
        break;
      }
      case 'positions': {
        const seen = new Set<number>();
        ranges = [];
        for (const listed of target.positions) {
          const segment = segmentIndex(shared, listed.segment);
          // TODO(spec-gap): SG-35: a positions target naming a segment twice is refused.
          if (seen.has(segment)) {
            throw new EventStoreInvalidError(
              `segment ${listed.segment} is listed ${seen.size + 1} times (once at most)`,
            );
          }
          seen.add(segment);
          const at = parseDecimalPosition(listed.position);
          if (at === undefined) {
            throw new EventStoreInvalidError(notAnOffset(listed.position));
          }
          const head = log?.head(segment) ?? 0;
          if (at > BigInt(head)) {
            throw new EventStoreInvalidError(`segment ${segment} holds no event at ${listed.position} (head ${head})`);
          }
          ranges.push(rangeOf(segment, Number(at)));
        }
        break;
      }
    }
    ranges.sort((a, b) => segmentOrder(a.segment, b.segment));
    return ranges;
  }

  /**
   * Moves the committed position of each range's segment to its `start`, all or nothing, refused
   * with the members while one of them reads; a live reader sees the change at once.
   */
  async apply(ranges: readonly ReplayRange[]): Promise<void> {
    const shared = this.#shared;
    const group = groupOf(shared, this.#spec);
    if (group !== undefined && group.members.length > 0) {
      throw new EventStoreSubscribersActiveError(group.members.map((member) => `memory-${member}`));
    }
    const moves = new Map<number, number>();
    for (const replay of ranges) {
      if (replay.source !== this.#spec.source) {
        throw new EventStoreInvalidError(
          `a range of source ${JSON.stringify(replay.source)}, not of ${JSON.stringify(this.#spec.source)}`,
        );
      }
      const segment = segmentIndex(shared, replay.segment);
      const at = parseDecimalPosition(replay.start);
      if (at === undefined) {
        throw new EventStoreInvalidError(notAnOffset(replay.start));
      }
      const head = shared.logs.head(this.#spec.source, segment);
      if (at > BigInt(head)) {
        throw new EventStoreInvalidError(`segment ${segment} holds no event at ${replay.start} (head ${head})`);
      }
      moves.set(segment, Number(at));
    }
    const own = group ?? groupFor(shared, this.#spec);
    for (const [segment, at] of moves) {
      own.committed.set(segment, at);
    }
    wake(shared); // a live reader (none, by the refusal above) would see the change at once
  }
}

/** The index of the segment named `name`, which must be one of the store's names. */
function segmentIndex(shared: Shared, name: string): number {
  const index = canonicalIndex(name);
  if (index === undefined || index >= shared.segments) {
    throw new EventStoreInvalidError(`no segment ${JSON.stringify(name)} (segments 0 to ${shared.segments - 1})`);
  }
  return index;
}
