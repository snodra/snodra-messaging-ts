/**
 * The reset side of one Kafka subscription: the group's live members, the plan of a reset target
 * and the apply that moves the committed offsets.
 *
 * The client's admin can read a group's committed offsets but cannot write them (no `setOffsets`;
 * the level-2 spike recorded the lack), so `apply` commits through a short-lived member of the
 * group (the level-3 plan's D-32c): with `members()` empty it joins the group as a one-off
 * consumer, waits for its assignment, commits the targets as the next offsets to read, leaves, and
 * reads the offsets back. The read-back catches an instance that joined and stored a position
 * while the reset ran; a commit the coordinator refused because the group is live again is
 * `EventStoreSubscribersActiveError`, anything else `EventStoreFailedError`.
 *
 * A group the broker has never known is read through `listGroups` first: on a fresh broker the
 * client's `describeGroups` of a name that never existed crashes the native module (a null
 * partition assignor) and its `fetchOffsets` times out, where a group the coordinator has known —
 * live, empty or dead — answers both (SG-36).
 *
 * Built by `KafkaEventStore.admin`, which has already validated the subscription; never exported
 * from the package, whose public reset surface is the core's `EventStoreAdmin`.
 */

import * as kafkaClient from '@confluentinc/kafka-javascript';
import {
  durationText,
  type EventStoreAdmin,
  EventStoreFailedError,
  EventStoreInvalidError,
  EventStoreSubscribersActiveError,
  type ReplayRange,
  type ResetTarget,
  type SubscriptionSpec,
  segmentOrder,
} from 'snodra-messaging';
import { bounded, messageOf, retriableCommit } from './kafka.js';
import { parsePosition, parseSegment, positionOf, segmentOf } from './offsets.js';

/** How often the one-off consumer's assignment is polled while the group joins. */
const ASSIGNMENT_POLL_MS = 50;

/** The most bytes of a client id Kafka accepts. */
const MAX_CLIENT_ID_BYTES = 255;

/** The collective errors a coordinator answers a commit with while the group is live again. */
const SUBSCRIBERS_ACTIVE_CODES = new Set<number>([
  kafkaClient.KafkaJS.ErrorCodes.ERR_UNKNOWN_MEMBER_ID,
  kafkaClient.KafkaJS.ErrorCodes.ERR_ILLEGAL_GENERATION,
  kafkaClient.KafkaJS.ErrorCodes.ERR_REBALANCE_IN_PROGRESS,
  kafkaClient.KafkaJS.ErrorCodes.ERR_NON_EMPTY_GROUP,
]);

const SUBSCRIBERS_ACTIVE_TYPES = new Set<string>([
  'UNKNOWN_MEMBER_ID',
  'ILLEGAL_GENERATION',
  'REBALANCE_IN_PROGRESS',
  'NON_EMPTY_GROUP',
]);

/** What the store hands the admin: its shared client and the bounds of one call. */
export interface KafkaAdminOptions {
  /** How long one admin read, the join and the commit may take. */
  readonly adminTimeoutMs: number;
  /** The group session timeout the one-off consumer joins with. */
  readonly sessionTimeoutMs: number;
  /** The client id base the one-off consumer's own id starts from. */
  readonly clientId: string;
}

/** One partition's earliest offset and head, as the topic's offsets report them. */
interface PartitionEnds {
  readonly low: bigint;
  readonly high: bigint;
}

/** One partition and the offset a reset moves it to. */
interface PartitionTarget {
  readonly partition: number;
  readonly offset: bigint;
}

/** The reset side of `spec`: `members`, `plan` and `apply` on the store's admin client. */
export class KafkaAdmin implements EventStoreAdmin {
  readonly #client: kafkaClient.KafkaJS.Kafka;
  readonly #spec: SubscriptionSpec;
  readonly #admin: () => Promise<kafkaClient.KafkaJS.Admin>;
  readonly #options: KafkaAdminOptions;

  constructor(
    client: kafkaClient.KafkaJS.Kafka,
    spec: SubscriptionSpec,
    admin: () => Promise<kafkaClient.KafkaJS.Admin>,
    options: KafkaAdminOptions,
  ) {
    this.#client = client;
    this.#spec = spec;
    this.#admin = admin;
    this.#options = options;
  }

  /** The group's members by client id; empty for a group that never existed. */
  async members(): Promise<readonly string[]> {
    const admin = await this.#admin();
    // The group is described only when the broker lists it: on a fresh broker whose coordinator
    // has known no group, the client's describeGroups of a name that never existed crashes the
    // native module (a null partition assignor; TODO(spec-gap): SG-36), where a listed one —
    // live, empty or dead — answers. listGroups never does.
    if (!(await this.#listed(admin))) {
      return [];
    }
    let described: kafkaClient.KafkaJS.GroupDescriptions;
    try {
      described = await bounded(
        admin.describeGroups([this.#spec.name]),
        this.#options.adminTimeoutMs,
        'the group members',
      );
    } catch (error) {
      if (isGroupNotFound(error)) {
        return [];
      }
      throw new EventStoreFailedError(
        `kafka: describing group ${JSON.stringify(this.#spec.name)}: ${messageOf(error)}`,
        { cause: error },
      );
    }
    const group = (described.groups ?? []).find((entry) => entry.groupId === this.#spec.name);
    if (group === undefined) {
      return [];
    }
    if (group.error) {
      if (isGroupNotFound(group.error)) {
        return [];
      }
      throw new EventStoreFailedError(
        `kafka: describing group ${JSON.stringify(this.#spec.name)}: ${messageOf(group.error)}`,
        { cause: group.error },
      );
    }
    const members: string[] = [];
    for (const member of group.members ?? []) {
      const id = member.clientId || member.groupInstanceId || member.memberId;
      if (id !== '') {
        members.push(id);
      }
    }
    return members.sort();
  }

  /** Whether the broker lists the group (a live, empty or dead one; never a crash). */
  async #listed(admin: kafkaClient.KafkaJS.Admin): Promise<boolean> {
    let listing: { groups: Array<{ groupId: string }>; errors: unknown[] };
    try {
      listing = await bounded(admin.listGroups(), this.#options.adminTimeoutMs, 'the group listing');
    } catch (error) {
      throw new EventStoreFailedError(`kafka: listing the groups: ${messageOf(error)}`, { cause: error });
    }
    return (listing.groups ?? []).some((group) => group.groupId === this.#spec.name);
  }

  /**
   * Where `target` moves each partition: every partition for `earliest`, `latest` and `timestamp`,
   * the listed ones for `positions`, `until` the group's committed offset (empty for a partition
   * the group never committed), in segment order.
   */
  async plan(target: ResetTarget): Promise<readonly ReplayRange[]> {
    const admin = await this.#admin();
    const partitions = await this.#partitions(admin);
    const ends = await this.#ends(admin);
    const targets = await this.#targets(admin, partitions, ends, target);
    const committed = await this.#committed(admin);
    return targets
      .map(({ partition, offset }) => {
        const before = committed.get(partition);
        return {
          source: this.#spec.source,
          segment: segmentOf(partition),
          start: positionOf(offset),
          until: before === undefined ? '' : positionOf(before),
        };
      })
      .sort((left, right) => segmentOrder(left.segment, right.segment));
  }

  /**
   * Moves each range's segment to its `start`, all or nothing: refuses while an instance reads the
   * subscription, joins the group as a one-off consumer, commits the targets as the next offsets
   * to read, leaves, then reads them back and refuses when a committed offset is not the move.
   */
  async apply(ranges: readonly ReplayRange[]): Promise<void> {
    if (ranges.length === 0) {
      return;
    }
    const admin = await this.#admin();
    const partitions = await this.#partitions(admin);
    const ends = await this.#ends(admin);
    const known = new Set(partitions);
    const moves = new Map<number, bigint>();
    for (const range of ranges) {
      if (range.source !== this.#spec.source) {
        throw new EventStoreInvalidError(
          `segment ${JSON.stringify(range.segment)} is of ${JSON.stringify(range.source)}, not of ` +
            JSON.stringify(this.#spec.source),
        );
      }
      let partition: number;
      try {
        partition = parseSegment(range.segment);
      } catch {
        throw new EventStoreInvalidError(`${this.#spec.source} has no segment ${JSON.stringify(range.segment)}`);
      }
      if (!known.has(partition)) {
        throw new EventStoreInvalidError(`${this.#spec.source} has no segment ${JSON.stringify(range.segment)}`);
      }
      const offset = parsePosition(range.start);
      const head = ends.get(partition)?.high;
      if (head !== undefined && offset > head) {
        throw new EventStoreInvalidError(
          `position ${range.start} is past the head of segment ${range.segment} (${head})`,
        );
      }
      if (moves.has(partition)) {
        throw new EventStoreInvalidError(`segment ${JSON.stringify(range.segment)} is moved twice`);
      }
      moves.set(partition, offset);
    }

    const members = await this.members();
    if (members.length > 0) {
      throw new EventStoreSubscribersActiveError(members);
    }

    const topic = this.#spec.source;
    const group = this.#spec.name;
    const timeout = this.#options.adminTimeoutMs;
    const clientId = resetClientId(this.#options.clientId, group);
    const consumer = this.#client.consumer({
      'client.id': clientId,
      kafkaJS: {
        groupId: group,
        fromBeginning: true,
        autoCommit: false,
        sessionTimeout: this.#options.sessionTimeoutMs,
        // The classic protocol and `range`, the assignor every official add-on's clients offer.
        partitionAssignors: [kafkaClient.KafkaJS.PartitionAssignors.range],
      },
    });
    try {
      await this.#join(consumer, [...moves.keys()]);
      const offsets = [...moves].map(([partition, offset]) => ({
        topic,
        partition,
        offset: positionOf(offset),
      }));
      try {
        await this.#commitOnce(consumer, offsets, timeout);
      } catch (error) {
        if (isSubscribersActive(error)) {
          const active = (await this.members().catch(() => [])).filter((member) => member !== clientId);
          throw new EventStoreSubscribersActiveError(active);
        }
        throw new EventStoreFailedError(
          `kafka: the group ${JSON.stringify(group)} refused the reset offsets: ${messageOf(error)}`,
          { cause: error },
        );
      }
    } finally {
      await consumer.disconnect().catch(() => undefined);
    }

    // The read-back: an instance that joined and stored a position while the reset ran leaves a
    // committed offset that is not the move, and the reset must not claim it moved.
    const committed = await this.#committed(admin);
    for (const [partition, offset] of moves) {
      const stored = committed.get(partition);
      if (stored !== offset) {
        throw new EventStoreFailedError(
          `kafka: the group ${JSON.stringify(group)} kept ${stored ?? 'no'} offset for partition ` +
            `${partition} of ${JSON.stringify(topic)}, not ${offset} (an instance stored one meanwhile)`,
        );
      }
    }
  }

  /**
   * Commits the reset offsets, retrying the same failures a subscription's acknowledgement
   * retries (a rebalance the join's own group protocol goes through, a coordinator move), and
   * re-reading the assignment so the retry still owns what it commits.
   */
  async #commitOnce(
    consumer: kafkaClient.KafkaJS.Consumer,
    offsets: Array<{ topic: string; partition: number; offset: string }>,
    timeout: number,
  ): Promise<void> {
    const deadline = Date.now() + timeout;
    for (;;) {
      try {
        await bounded(consumer.commitOffsets(offsets), Math.max(deadline - Date.now(), 1), 'the reset offsets');
        return;
      } catch (error) {
        if (isSubscribersActive(error)) {
          throw error; // the group is live again: the caller's own refusal
        }
        if (!retriableCommit(error) || Date.now() >= deadline) {
          throw error;
        }
      }
      // A rebalance may have handed the partitions back; the group was empty, so they return.
      await delay(ASSIGNMENT_POLL_MS * 2);
    }
  }

  /** The topic's partition numbers, sorted; a topic that does not exist is invalid. */
  async #partitions(admin: kafkaClient.KafkaJS.Admin): Promise<number[]> {
    const topic = this.#spec.source;
    let metadata: kafkaClient.KafkaJS.ITopicMetadata[];
    try {
      metadata = await bounded(
        admin.fetchTopicMetadata({ topics: [topic] }),
        this.#options.adminTimeoutMs,
        'the topic metadata',
      );
    } catch (error) {
      if (errorCode(error) === kafkaClient.KafkaJS.ErrorCodes.ERR_UNKNOWN_TOPIC_OR_PART) {
        throw new EventStoreInvalidError(`${topic} does not exist`);
      }
      throw new EventStoreFailedError(`kafka: describing ${JSON.stringify(topic)}: ${messageOf(error)}`, {
        cause: error,
      });
    }
    const described = metadata.find((entry) => entry.name === topic);
    if (described === undefined) {
      throw new EventStoreInvalidError(`${topic} does not exist`);
    }
    if (described.partitions.length === 0) {
      throw new EventStoreInvalidError(`${topic} has no partitions`);
    }
    return described.partitions.map((partition) => partition.partitionId).sort((left, right) => left - right);
  }

  /** Each partition's earliest offset and head. */
  async #ends(admin: kafkaClient.KafkaJS.Admin): Promise<Map<number, PartitionEnds>> {
    const topic = this.#spec.source;
    let listed: Array<kafkaClient.KafkaJS.SeekEntry & { high: string; low: string }>;
    try {
      listed = await bounded(admin.fetchTopicOffsets(topic), this.#options.adminTimeoutMs, 'the topic offsets');
    } catch (error) {
      throw new EventStoreFailedError(`kafka: the offsets of ${JSON.stringify(topic)}: ${messageOf(error)}`, {
        cause: error,
      });
    }
    const ends = new Map<number, PartitionEnds>();
    for (const entry of listed) {
      // The client answers -1 for a partition with no record yet: its bounds are 0 to 0.
      const low = BigInt(entry.low);
      const high = BigInt(entry.high);
      ends.set(entry.partition, { low: low < 0n ? 0n : low, high: high < 0n ? 0n : high });
    }
    return ends;
  }

  /** Where `target` moves each partition, validated against the topic's heads. */
  async #targets(
    admin: kafkaClient.KafkaJS.Admin,
    partitions: readonly number[],
    ends: ReadonlyMap<number, PartitionEnds>,
    target: ResetTarget,
  ): Promise<PartitionTarget[]> {
    const topic = this.#spec.source;
    const targets: PartitionTarget[] = [];
    switch (target.kind) {
      case 'earliest':
        for (const partition of partitions) {
          const low = ends.get(partition)?.low;
          if (low === undefined) {
            throw new EventStoreInvalidError(`${topic}/${partition} has no start offset`);
          }
          // The client answers -1 for a partition with no record yet: its earliest offset is 0.
          targets.push({ partition, offset: low < 0n ? 0n : low });
        }
        break;
      case 'latest':
        for (const partition of partitions) {
          const high = ends.get(partition)?.high;
          if (high === undefined) {
            throw new EventStoreInvalidError(`${topic}/${partition} has no end offset`);
          }
          targets.push({ partition, offset: high });
        }
        break;
      case 'timestamp': {
        const found = await this.#offsetsAfter(admin, target.timestampMs);
        for (const partition of partitions) {
          const offset = found.get(partition);
          const at = offset !== undefined && offset >= 0n ? offset : ends.get(partition)?.high;
          if (at === undefined) {
            throw new EventStoreInvalidError(`${topic}/${partition} has no offset`);
          }
          targets.push({ partition, offset: at });
        }
        break;
      }
      case 'positions': {
        if (target.positions.length === 0) {
          throw new EventStoreInvalidError('the target lists no segment');
        }
        const known = new Set(partitions);
        const wanted = new Set<number>();
        for (const listed of target.positions) {
          let partition: number;
          try {
            partition = parseSegment(listed.segment);
          } catch {
            throw new EventStoreInvalidError(`${topic} has no segment ${JSON.stringify(listed.segment)}`);
          }
          if (!known.has(partition)) {
            throw new EventStoreInvalidError(`${topic} has no segment ${JSON.stringify(listed.segment)}`);
          }
          const offset = parsePosition(listed.position);
          const head = ends.get(partition)?.high;
          if (head !== undefined && offset > head) {
            throw new EventStoreInvalidError(
              `position ${listed.position} is past the head of segment ${listed.segment} (${head})`,
            );
          }
          if (wanted.has(partition)) {
            throw new EventStoreInvalidError(`segment ${JSON.stringify(listed.segment)} is given twice`);
          }
          wanted.add(partition);
          targets.push({ partition, offset });
        }
        break;
      }
      default: {
        const unknown: never = target;
        throw new EventStoreInvalidError(`unknown reset target ${String(unknown)}`);
      }
    }
    return targets.sort((left, right) => segmentOrder(segmentOf(left.partition), segmentOf(right.partition)));
  }

  /** The first offset at or after `timestampMs` per partition; a partition without one is absent. */
  async #offsetsAfter(admin: kafkaClient.KafkaJS.Admin, timestampMs: number): Promise<Map<number, bigint>> {
    const topic = this.#spec.source;
    let listed: kafkaClient.KafkaJS.SeekEntry[];
    try {
      listed = await bounded(
        admin.fetchTopicOffsetsByTimestamp(topic, timestampMs),
        this.#options.adminTimeoutMs,
        'the offsets after a timestamp',
      );
    } catch (error) {
      throw new EventStoreFailedError(
        `kafka: the offsets of ${JSON.stringify(topic)} after ${timestampMs}: ${messageOf(error)}`,
        { cause: error },
      );
    }
    const offsets = new Map<number, bigint>();
    for (const entry of listed) {
      offsets.set(entry.partition, BigInt(entry.offset));
    }
    return offsets;
  }

  /** The group's committed offsets; a group the broker lists never times out its answer. */
  async #committed(admin: kafkaClient.KafkaJS.Admin): Promise<Map<number, bigint>> {
    const group = this.#spec.name;
    const topic = this.#spec.source;
    // On a fresh broker whose coordinator has known no group, the client's fetchOffsets of a name
    // that never existed times out rather than answering empty; a listed group — live, empty or
    // dead — answers (TODO(spec-gap): SG-36). The listing is cheap and always safe.
    if (!(await this.#listed(admin))) {
      return new Map();
    }
    let listed: Array<{ topic: string; partitions: kafkaClient.KafkaJS.FetchOffsetsPartition[] }>;
    try {
      listed = await bounded(
        admin.fetchOffsets({ groupId: group, topics: [topic] }),
        this.#options.adminTimeoutMs,
        'the committed offsets',
      );
    } catch (error) {
      if (isGroupNotFound(error)) {
        return new Map();
      }
      throw new EventStoreFailedError(`kafka: the committed offsets of ${JSON.stringify(group)}: ${messageOf(error)}`, {
        cause: error,
      });
    }
    const committed = new Map<number, bigint>();
    for (const entry of listed) {
      for (const partition of entry.partitions) {
        const offset = BigInt(partition.offset);
        if (offset >= 0n) {
          committed.set(partition.partition, offset);
        }
      }
    }
    return committed;
  }

  /** Connects the one-off consumer, subscribes it and waits until it holds every moved partition. */
  async #join(consumer: kafkaClient.KafkaJS.Consumer, partitions: readonly number[]): Promise<void> {
    const group = this.#spec.name;
    const timeout = this.#options.adminTimeoutMs;
    try {
      await bounded(consumer.connect(), timeout, 'the reset consumer');
      await bounded(consumer.subscribe({ topics: [this.#spec.source] }), timeout, 'the reset subscription');
      await bounded(consumer.run({ eachMessage: async () => undefined }), timeout, 'the reset consumer');
    } catch (error) {
      throw new EventStoreFailedError(
        `kafka: the reset consumer of ${JSON.stringify(group)} could not join: ${messageOf(error)}`,
        { cause: error },
      );
    }
    const deadline = Date.now() + timeout;
    for (;;) {
      let held: Set<number>;
      try {
        held = new Set(
          consumer
            .assignment()
            .filter((entry) => entry.topic === this.#spec.source)
            .map((entry) => entry.partition),
        );
      } catch (error) {
        throw new EventStoreFailedError(
          `kafka: the reset consumer's assignment of ${JSON.stringify(group)}: ${messageOf(error)}`,
          { cause: error },
        );
      }
      if (partitions.every((partition) => held.has(partition))) {
        return;
      }
      if (Date.now() >= deadline) {
        throw new EventStoreFailedError(
          `kafka: the reset consumer of ${JSON.stringify(group)} did not get ` +
            `${partitions.map(segmentOf).join(', ')} within ${durationText(timeout)}`,
        );
      }
      await delay(ASSIGNMENT_POLL_MS);
    }
  }
}

/** The one-off reset consumer's client id, cut to the bytes Kafka accepts. */
function resetClientId(base: string, group: string): string {
  const full = `${base}-${group}-reset`;
  const bytes = Buffer.from(full, 'utf8');
  if (bytes.length <= MAX_CLIENT_ID_BYTES) {
    return full;
  }
  return bytes.subarray(0, MAX_CLIENT_ID_BYTES).toString('utf8');
}

/** An error's Kafka code, when it carries one. */
function errorCode(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | undefined)?.code;
  return typeof code === 'number' ? code : undefined;
}

/** An error's Kafka protocol type, when it carries one. */
function errorType(error: unknown): string | undefined {
  const type = (error as { type?: unknown } | undefined)?.type;
  return typeof type === 'string' ? type : undefined;
}

/** Whether the error says the group does not exist. */
function isGroupNotFound(error: unknown): boolean {
  return (
    errorCode(error) === kafkaClient.KafkaJS.ErrorCodes.ERR_GROUP_ID_NOT_FOUND ||
    errorType(error) === 'GROUP_ID_NOT_FOUND'
  );
}

/** Whether the error says the group is live again (a rebalance, a generation the member lacks). */
function isSubscribersActive(error: unknown): boolean {
  const code = errorCode(error);
  if (code !== undefined && SUBSCRIBERS_ACTIVE_CODES.has(code)) {
    return true;
  }
  const type = errorType(error);
  return type !== undefined && SUBSCRIBERS_ACTIVE_TYPES.has(type);
}

/** Resolves after `ms`. */
function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}
