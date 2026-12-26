import { lookup } from 'node:dns/promises';
import { ClientMessage, InstanceStatus, type Notice, type ProcessorStatus, type ServerMessage } from '../hubpb/hub.js';
import type { Clock, ClockTimer } from './clock.js';
import type { RegisteredConnection, RegisterInput, RegisterRejection } from './connection.js';
import type { CredentialProvider } from './credentials.js';
import { type AttemptCertificate, type ReconnectingConnection, reconnectHub } from './reconnect.js';
import { rank } from './rendezvous.js';
import type { ClientCertificateInfo } from './tls.js';
import type { HubStream } from './transport.js';

/** How often a `dns:///name:port` target is resolved again (`protocol.md`, Several hubs, Addresses). */
export const DNS_REFRESH_MS = 30_000;

/** The longest a certificate rollover waits, per hub, for work in flight on its old stream (10 s). */
export const ROLLOVER_DRAIN_MS = 10_000;

/** The longest a certificate rollover waits for the hub's new stream to acknowledge (30 s). */
export const ROLLOVER_RECONNECT_MS = 30_000;

/** The longest random delay before a rollover starts, once per adopted pair (30 s). */
export const ROLLOVER_MAX_DELAY_MS = 30_000;

/** How many times a request lost before it was written may move to another hub (`L1-HUB-FAILOVER`). */
export const MAX_UNWRITTEN_MOVES = 8;

/** The share of the local capacity one stream offers: `ceil(max / n)`, at least one. */
export function shareOf(max: number, n: number): number {
  return Math.max(1, Math.ceil(max / Math.max(1, n)));
}

/** One hub refusal, with the hub it came from. */
export interface PoolRejection {
  /** The hub to name in the public rejection: the configured address for one hub, else its target. */
  readonly hub: string;
  /** `RegisterAck.hub_id` of the attempt, when it reached an ack. */
  readonly hubId: string | undefined;
  readonly rejection: RegisterRejection;
}

/** The seams and policy of the hub pool. Everything is internal. */
export interface PoolOptions {
  /** The configured address, named in a single-hub refusal as the released libraries name it. */
  readonly address: string;
  /** The fixed targets, as `host:port`, in configuration order. */
  readonly targets: readonly string[];
  /** One `dns:///name:port` target, resolved again every 30 s; exclusive with `targets`. */
  readonly dnsTarget?: string;
  /** Opens one stream to a target; a test supplies the in-memory pair's client. */
  readonly dial: (target: string) => HubStream;
  readonly clock: Clock;
  readonly credentials?: CredentialProvider;
  readonly presentsCertificate: boolean;
  readonly random?: () => number;
  readonly backoffMinMs: number;
  readonly backoffMaxMs: number;
  readonly statusIntervalMs: number;
  readonly maxConcurrentHandlers: number;
  /** The `Register` fields of an attempt, with the initial permits this stream offers. */
  readonly register: (initialPermits: number) => RegisterInput;
  readonly onMessage: (message: ServerMessage, connection: RegisteredConnection) => void;
  /**
   * Every `Notice` of every stream, before its ack as after it: `hubId` is the ack's `hub_id`, or
   * the target before the ack (or when the ack names none), and `logged` is the stream's set of
   * the notice keys already warned about.
   */
  readonly onNotice?: (notice: Notice, hubId: string, logged: Set<string>) => void;
  readonly onConnect: (connection: RegisteredConnection, target: string) => void;
  readonly onEnd: (connection: RegisteredConnection) => void;
  readonly onTick: () => void;
  /** Handlers running now, over all hubs (`InstanceStatus.handlers_in_flight`). */
  readonly handlersInFlight: () => number;
  /**
   * One `ProcessorStatus` per started event processor, the whole list each report
   * (`InstanceStatus.processors`); undefined sends an empty list, as an app without a processor does.
   */
  readonly processors?: () => readonly ProcessorStatus[];
  /** How a `dns:///` name is resolved: `host:port` targets; a test supplies its own. */
  readonly resolve?: (name: string, port: number) => Promise<readonly string[]>;
  /**
   * True while anything of the instance is in flight on `connection` (a request pending, a gather,
   * a stream or subscription, a handler running): a drained DNS address waits for idle before it
   * closes its stream, at most one DNS refresh interval.
   */
  readonly inFlight?: (connection: RegisteredConnection) => boolean;
  /** What a certificate rollover waits for on the old stream (bounded requests and handlers). */
  readonly rollInFlight?: (connection: RegisteredConnection) => boolean;
  /** Reads the client certificate files before every connection attempt. */
  readonly certificate?: () => AttemptCertificate | undefined;
}

/** The hub a request goes to first, and the ones after it when it did not take the request. */
export type HubOrder = readonly RegisteredConnection[];

type Role = 'active' | 'duplicate' | 'draining';

interface Entry {
  readonly target: string;
  loop: ReconnectingConnection;
  role: Role;
  /** The hub id this target acknowledged and keeps while it is live or reconnecting. */
  hubId: string | undefined;
  /** The id a parked duplicate answered: it is connected again once no active entry owns it. */
  parkedId: string | undefined;
  /** The acknowledged stream now, or undefined between attempts. */
  connection: RegisteredConnection | undefined;
  /** True once this target's first connect attempt ended, however it ended. */
  firstAttemptOver: boolean;
  /** The refusal of the attempts since the last ack; cleared by an ack. */
  refusal: RegisterRejection | undefined;
  /** Messages read before the ack; served once the hub has an acknowledged stream. */
  readonly pending: ServerMessage[];
  /** Being rolled over to a renewed client certificate: out of routing while another hub is live. */
  rolling: boolean;
}

/**
 * The connections of an app, one stream per hub, all sending the identical `Register`
 * (`protocol.md`, "Several hubs"; `L1-HUBS`):
 *
 * - **Identity.** A hub is its `RegisterAck.hub_id`, or its target as `host:port` for an empty id.
 *   The first target to acknowledge an id owns it while it is kept, live or reconnecting; a later
 *   target answering the same id is closed and parked, out of the routing, the permit split and
 *   the status, and connected again once no active target owns that id.
 * - **Routing.** An unkeyed request goes round-robin over the hubs whose stream is acknowledged
 *   (reconnecting hubs are skipped); a keyed one goes to the live hub with the highest rendezvous
 *   score for `(hub_id, routing key)` (`rendezvous.ts`).
 * - **Permits.** N counts the active hubs that are live or still on their first connect attempt
 *   (a first attempt that fails counts as gone). A new stream offers `ceil(max / N)`; when N
 *   shrinks every live stream is topped up to `ceil(max / N)` with one `Permits{count, grant}`.
 *   Nothing is ever revoked and the local bound stays `max`.
 * - **Status.** An `InstanceStatus` goes to every live stream every `statusIntervalMs`, and at once
 *   whenever the set of live hubs changes (`L1-STATUS`).
 * - **DNS.** A `dns:///name:port` target is resolved at start and every 30 s: a new address gets a
 *   connection, a vanished one leaves the routing at once, gets the empty `Register` and is closed.
 *   A failed or empty answer keeps the hubs.
 */
export class HubPool {
  private readonly options: PoolOptions;
  private readonly entries: Entry[] = [];
  private readonly liveWaiters: (() => void)[] = [];
  private readonly rejectionWaiters: ((rejection: PoolRejection) => void)[] = [];
  private turn = 0;
  private statusTimer: ClockTimer | undefined;
  private dnsTimer: ClockTimer | undefined;
  private readonly drainWaiters = new Map<Entry, () => void>();
  private readonly rollWaiters = new Set<() => void>();
  private rollStopped = false;
  private readonly closeWaiters: (() => void)[] = [];
  /** The latest `dns:///` answer applied; undefined for a fixed list. */
  private resolved: string[] | undefined;
  private stopped = false;
  private closed = false;
  private readySettled = false;
  private lastRejectionValue: PoolRejection | undefined;
  private resolveReady!: (connection: RegisteredConnection | undefined) => void;
  private resolveDone!: () => void;
  private readonly donePromise: Promise<void>;
  readonly ready: Promise<RegisteredConnection | undefined>;

  constructor(options: PoolOptions) {
    this.options = options;
    this.ready = new Promise((resolve) => {
      this.resolveReady = resolve;
    });
    this.donePromise = new Promise((resolve) => {
      this.resolveDone = resolve;
    });
  }

  /** Opens every fixed target's connection and starts the status and DNS loops. */
  start(): void {
    // Every fixed target exists before any stream opens, so the first Register already offers its
    // share of the whole configuration (`protocol.md`, Several hubs, L1-HUB-PERMITS).
    const entries = this.options.targets.map((target) => this.addEntry(target));
    for (const entry of entries) {
      this.startLoop(entry);
    }
    this.startStatus();
    this.startDns();
  }

  get lastRejection(): PoolRejection | undefined {
    return this.lastRejectionValue;
  }

  get currentRejection(): PoolRejection | undefined {
    for (const entry of this.entries) {
      if (entry.refusal !== undefined) {
        return this.view(entry, entry.refusal);
      }
    }
    return undefined;
  }

  /** Resolves with the next refusal recorded by any hub; `cancel()` removes the waiter. */
  waitForRejection(): { readonly promise: Promise<PoolRejection>; cancel(): void } {
    let resolve!: (rejection: PoolRejection) => void;
    const promise = new Promise<PoolRejection>((done) => {
      resolve = done;
    });
    this.rejectionWaiters.push(resolve);
    return {
      promise,
      cancel: () => {
        const index = this.rejectionWaiters.indexOf(resolve);
        if (index >= 0) {
          this.rejectionWaiters.splice(index, 1);
        }
      },
    };
  }

  /** Resolves once the pool shut down or aborted and every connection loop ended. */
  get done(): Promise<void> {
    return this.donePromise;
  }

  /** True once shutdown began (no new send starts after it). */
  get closing(): boolean {
    return this.closed;
  }

  /** Resolves when shutdown begins; `cancel()` removes the waiter. */
  waitForClose(): { readonly promise: Promise<void>; cancel(): void } {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    if (this.closed) {
      resolve();
      return { promise, cancel: () => {} };
    }
    this.closeWaiters.push(resolve);
    return {
      promise,
      cancel: () => {
        const index = this.closeWaiters.indexOf(resolve);
        if (index >= 0) {
          this.closeWaiters.splice(index, 1);
        }
      },
    };
  }

  private settleClose(): void {
    for (const waiter of this.closeWaiters.splice(0)) {
      waiter();
    }
  }

  /** The hubs a request with `key` may go to, in order; empty while none is acknowledged. */
  order(key: string): HubOrder {
    const live = this.entries.filter((entry) => entry.role === 'active' && entry.connection !== undefined);
    if (live.length === 0) {
      return [];
    }
    if (key === '') {
      const first = this.turn % live.length;
      this.turn += 1;
      return live
        .slice(first)
        .concat(live.slice(0, first))
        .map((entry) => entry.connection as RegisteredConnection);
    }
    const byId = new Map(live.map((entry) => [hubIdOf(entry), entry]));
    const ranked: RegisteredConnection[] = [];
    for (const id of rank([...byId.keys()], key)) {
      const entry = byId.get(id);
      if (entry?.connection !== undefined) {
        ranked.push(entry.connection);
      }
    }
    return ranked;
  }

  /**
   * The hub a request goes to now among the live ones not in `tried` (one try per hub): the
   * highest rendezvous score for a routing key, else `candidates[turn % len(candidates)]` over the
   * untried live hubs in target order, advancing the shared round-robin counter at every pick.
   * Undefined when no live untried hub exists; a hub that reconnects is a new connection to try.
   */
  pick(routingKey: string, tried: ReadonlySet<RegisteredConnection>): RegisteredConnection | undefined {
    const live = this.live();
    const steady = live.filter((entry) => !entry.rolling);
    const routable = steady.length > 0 ? steady : live;
    const candidates: { readonly hubId: string; readonly entry: Entry; readonly connection: RegisteredConnection }[] =
      [];
    for (const entry of routable) {
      const connection = entry.connection as RegisteredConnection;
      if (!tried.has(connection)) {
        candidates.push({ hubId: hubIdOf(entry), entry, connection });
      }
    }
    if (candidates.length === 0) {
      return undefined;
    }
    if (routingKey !== '') {
      const byId = new Map<string, RegisteredConnection>();
      for (const candidate of candidates) {
        byId.set(candidate.hubId, candidate.connection);
      }
      const winner = rank([...byId.keys()], routingKey)[0];
      return winner === undefined ? undefined : byId.get(winner);
    }
    const chosen = candidates[this.turn % candidates.length] as (typeof candidates)[number];
    this.turn += 1;
    return chosen.connection;
  }

  /**
   * True when every kept (active) hub has an acknowledged stream: parked duplicates and drained
   * targets are not kept, so `ready()` does not wait for them.
   */
  allRegistered(): boolean {
    const active = this.entries.filter((entry) => entry.role === 'active');
    return active.length > 0 && active.every((entry) => entry.connection !== undefined);
  }

  /** Every acknowledged stream, in target order, without taking a round-robin turn. */
  connections(): readonly RegisteredConnection[] {
    return this.live().map((entry) => entry.connection as RegisteredConnection);
  }

  /** The hub ids this instance holds an acknowledged stream to, in target order, without repeats. */
  liveIds(): string[] {
    const ids: string[] = [];
    for (const entry of this.live()) {
      if (entry.rolling) {
        continue;
      }
      const id = hubIdOf(entry);
      if (!ids.includes(id)) {
        ids.push(id);
      }
    }
    return ids;
  }

  /** The certificate each live acknowledged stream presents, in target order. */
  certificatePresentations(): readonly {
    readonly connection: RegisteredConnection;
    readonly generation: number;
    readonly info: ClientCertificateInfo;
  }[] {
    const out: {
      readonly connection: RegisteredConnection;
      readonly generation: number;
      readonly info: ClientCertificateInfo;
    }[] = [];
    for (const entry of this.live()) {
      const connection = entry.connection;
      const presented = entry.loop.presentedCertificate;
      if (connection !== undefined && presented !== undefined) {
        out.push({ connection, generation: presented.generation, info: presented.info });
      }
    }
    return out;
  }

  /**
   * Rolls one hub's registered stream over to the adopted client certificate: it leaves the
   * routing (when another hub is live), gets the empty `Register`, drains its work in flight (at
   * most 10 s), is closed and opens its next stream at once, waiting at most 30 s for the ack.
   * False when the new stream did not register in time (the caller stops rolling this pair).
   */
  async rollOver(connection: RegisteredConnection): Promise<boolean> {
    const entry = this.entries.find((one) => one.role === 'active' && one.connection === connection);
    if (entry === undefined) {
      return true; // already left: its next connection presents the current pair
    }
    if (this.stopped || this.closed || this.rollStopped) {
      return false;
    }
    const hadOther = this.live().some((other) => other !== entry);
    const markRolling = (): void => {
      if (!entry.rolling) {
        entry.rolling = true;
        this.changed();
      }
    };
    if (hadOther) {
      markRolling();
    }
    const started = this.options.clock.now();
    // The hub stops routing to this session: the empty Register and its Heartbeat (at most 1 s ack).
    try {
      await connection.deregister();
    } catch {
      // The stream ended or the ack timed out; the wait below and the close still go on.
    }
    if (this.stopped || this.closed || this.rollStopped) {
      return false;
    }
    const drainDeadline = started + ROLLOVER_DRAIN_MS;
    while (!this.rollStopped && !this.stopped && !this.closed) {
      if (entry.connection !== connection) {
        break;
      }
      const busy = (this.options.rollInFlight ?? this.options.inFlight)?.(connection) ?? false;
      if (!busy) {
        break;
      }
      const remaining = drainDeadline - this.options.clock.now();
      if (remaining <= 0) {
        break;
      }
      await this.waitRoll(Math.min(remaining, 50));
    }
    if (this.stopped || this.closed || this.rollStopped) {
      return false;
    }
    markRolling();
    if (entry.connection === connection) {
      // Half-close the old stream; the reconnect loop opens the next one at once with the new pair.
      await entry.loop.rollClose().catch(() => undefined);
    }
    const deadline = this.options.clock.now() + ROLLOVER_RECONNECT_MS;
    for (;;) {
      if (this.stopped || this.closed || this.rollStopped) {
        return false;
      }
      if (entry.connection !== undefined && entry.connection !== connection && entry.role === 'active') {
        return true;
      }
      const remaining = deadline - this.options.clock.now();
      if (remaining <= 0) {
        if (entry.role === 'active' && entry.connection === connection) {
          entry.rolling = false;
          this.changed();
        }
        return false;
      }
      await this.waitRoll(Math.min(remaining, 50));
    }
  }

  /** Resolves the next time a hub may have become live (a connect, a loss or a park). */
  waitForLive(): { readonly promise: Promise<void>; cancel(): void } {
    let resolve!: () => void;
    const promise = new Promise<void>((done) => {
      resolve = done;
    });
    this.liveWaiters.push(resolve);
    return {
      promise,
      cancel: () => {
        const index = this.liveWaiters.indexOf(resolve);
        if (index >= 0) {
          this.liveWaiters.splice(index, 1);
        }
      },
    };
  }

  /** The ordered shutdown's first half: every kept hub gets the empty `Register`. */
  async deregister(): Promise<void> {
    this.closed = true;
    this.settleClose();
    const results = await Promise.allSettled(
      this.entries.filter((entry) => entry.role === 'active').map((entry) => entry.loop.deregister()),
    );
    throwFirstFailure(results);
  }

  /** The ordered shutdown's second half: every stream is half-closed and no timer is left. */
  async shutdown(): Promise<void> {
    this.closed = true;
    this.stopped = true;
    this.settleClose();
    this.stopTimers();
    this.stopRolls();
    this.wakeDrains();
    this.settleReady(undefined);
    const results = await Promise.allSettled(this.entries.map((entry) => entry.loop.shutdown()));
    this.settleLive();
    this.resolveDone();
    throwFirstFailure(results);
  }

  /** Abrupt local stop: every stream is cancelled, with no empty `Register` or half-close. */
  abort(): void {
    this.closed = true;
    this.stopped = true;
    this.settleClose();
    this.stopTimers();
    this.stopRolls();
    this.wakeDrains();
    for (const entry of this.entries) {
      entry.loop.abort();
    }
    this.settleReady(undefined);
    this.settleLive();
    this.resolveDone();
  }

  private live(): Entry[] {
    return this.entries.filter((entry) => entry.role === 'active' && entry.connection !== undefined);
  }

  private startEntry(target: string): Entry {
    const entry = this.addEntry(target);
    this.startLoop(entry);
    return entry;
  }

  /** One target's record, with no connection loop yet (the share needs every target to exist). */
  private addEntry(target: string): Entry {
    const entry: Entry = {
      target,
      loop: undefined as unknown as ReconnectingConnection,
      role: 'active',
      hubId: undefined,
      parkedId: undefined,
      connection: undefined,
      firstAttemptOver: false,
      refusal: undefined,
      pending: [],
      rolling: false,
    };
    this.entries.push(entry);
    return entry;
  }

  /**
   * Starts one target's reconnect loop with the initial permits its share of N allows. The share is
   * captured when the loop starts: a stream that reconnects after N shrank offers the old share
   * again and is topped up right after its ack (one extra `Permits`). Go recomputes the share at
   * every connection (`connection.go`); the difference is self-correcting.
   */
  private startLoop(entry: Entry): void {
    const initialPermits = shareOf(this.options.maxConcurrentHandlers, this.hubCount(entry));
    entry.loop = reconnectHub({
      dial: () => this.options.dial(entry.target),
      clock: this.options.clock,
      ...(this.options.credentials === undefined ? {} : { credentials: this.options.credentials }),
      presentsCertificate: this.options.presentsCertificate,
      ...(this.options.certificate === undefined ? {} : { certificate: this.options.certificate }),
      input: this.options.register(initialPermits),
      onMessage: (message) => {
        const connection = entry.connection;
        if (connection !== undefined) {
          this.options.onMessage(message, connection);
          return;
        }
        // A message the handshake kept for after the ack (a Heartbeat echo, say): hold it until
        // the ack names the stream it arrived on.
        entry.pending.push(message);
      },
      // A request the hub routed before the ack is served at once on the stream it arrived on
      // (L1-EARLY-REQUESTS), through the provisional connection the handshake made.
      onPreAck: (message, connection) => this.options.onMessage(message, connection),
      onNotice: (notice, ackHubId, logged) =>
        this.options.onNotice?.(notice, ackHubId === undefined || ackHubId === '' ? entry.target : ackHubId, logged),
      onConnect: (connection) => this.connected(entry, connection),
      onEnd: () => this.ended(entry),
      onTick: this.options.onTick,
      onBackoff: (_delay, failures) => {
        if (failures > 0 && !entry.firstAttemptOver) {
          entry.firstAttemptOver = true;
          this.changed();
        }
      },
      ...(this.options.random === undefined ? {} : { random: this.options.random }),
      backoffMinMs: this.options.backoffMinMs,
      backoffMaxMs: this.options.backoffMaxMs,
    });
    this.watchRejections(entry);
  }

  /** Keeps the latest refusal of one target and forwards it to the waiters, until the pool stops. */
  private watchRejections(entry: Entry): void {
    const wait = entry.loop.waitForRejection();
    void wait.promise.then((rejection) => {
      if (this.stopped || entry.role !== 'active') {
        return;
      }
      this.noteRejection(entry, rejection);
      this.watchRejections(entry);
    });
  }

  private connected(entry: Entry, connection: RegisteredConnection): void {
    const id = hubIdOf(entry, connection.ack.hubId);
    const owner = this.entries.find((other) => other !== entry && other.role === 'active' && other.hubId === id);
    if (owner !== undefined) {
      // The hub this address reaches is kept by another target: close this stream and park the
      // address. Its `Register` already replaced the owner's session, so the owner reconnects once.
      // The id this target owned before is free now; an address parked behind it is connected again
      // (`protocol.md`, Several hubs: "also when that makes the owner a parked duplicate itself").
      entry.role = 'duplicate';
      entry.parkedId = id;
      entry.hubId = undefined;
      entry.connection = undefined;
      entry.refusal = undefined;
      entry.pending.length = 0;
      entry.loop.abort();
      this.reviveParked();
      this.changed();
      return;
    }
    entry.hubId = id;
    entry.connection = connection;
    entry.rolling = false;
    entry.firstAttemptOver = false;
    entry.refusal = undefined;
    this.settleReady(connection);
    this.reviveParked();
    this.options.onConnect(connection, entry.target);
    // Serve what the hub routed before its ack, in arrival order, on the stream it named.
    for (const message of entry.pending.splice(0)) {
      this.options.onMessage(message, connection);
    }
    this.changed();
    this.wakeRolls();
  }

  private ended(entry: Entry): void {
    const connection = entry.connection;
    entry.connection = undefined;
    if (connection === undefined) {
      return;
    }
    entry.firstAttemptOver = true;
    this.options.onEnd(connection);
    if (entry.role === 'active') {
      this.changed();
    } else if (entry.role === 'draining') {
      this.wakeDrains();
    }
    this.wakeRolls();
  }

  /** Reconnects a parked address whose hub id no active target owns any more. */
  private reviveParked(): void {
    if (this.closed) {
      return;
    }
    for (const entry of [...this.entries]) {
      if (entry.role !== 'duplicate' || entry.parkedId === undefined) {
        continue;
      }
      // A parked address that itself left the DNS answer is dropped, not connected again
      // (`protocol.md`, Several hubs, Addresses; Go `pool.go` `reviveLocked`).
      if (this.resolved !== undefined && !this.resolved.includes(entry.target)) {
        this.entries.splice(this.entries.indexOf(entry), 1);
        continue;
      }
      const owned = this.entries.some(
        (other) => other !== entry && other.role === 'active' && other.hubId === entry.parkedId,
      );
      if (owned) {
        continue;
      }
      const target = entry.target;
      this.entries.splice(this.entries.indexOf(entry), 1);
      this.startEntry(target);
    }
  }

  /** N of the permit split: active hubs live, or still on their first connect attempt. */
  private hubCount(including: Entry | undefined): number {
    let count = 0;
    for (const entry of this.entries) {
      if (entry.role !== 'active') {
        continue;
      }
      if (entry !== including && entry.rolling) {
        continue; // a rolling hub leaves the permit split; its new stream counts itself again
      }
      if (entry === including || entry.connection !== undefined || !entry.firstAttemptOver) {
        count += 1;
      }
    }
    return Math.max(1, count);
  }

  /** Tops every live stream up to the new share, reports the status and wakes the waiting calls. */
  private changed(): void {
    if (this.stopped) {
      return;
    }
    const share = shareOf(this.options.maxConcurrentHandlers, this.hubCount(undefined));
    for (const entry of this.live()) {
      if (!entry.rolling) {
        entry.connection?.permits.topUp(share);
      }
    }
    this.reportStatus();
    this.settleLive();
  }

  private reportStatus(): void {
    const live = this.live();
    if (live.length === 0) {
      return;
    }
    const ids = this.liveIds();
    const handlersInFlight = this.options.handlersInFlight();
    const processors = this.options.processors?.() ?? [];
    for (const entry of live) {
      const status = InstanceStatus.create({
        connectedHubIds: [...ids],
        handlersInFlight,
        processors: [...processors],
      });
      try {
        entry.connection?.send(ClientMessage.create({ message: { $case: 'status', status } }));
      } catch {
        // The stream ended between the check and the write; the next report goes to its successor.
      }
    }
  }

  private startStatus(): void {
    const interval = Math.max(1, this.options.statusIntervalMs);
    const tick = (): void => {
      if (this.stopped) {
        return;
      }
      this.reportStatus();
      this.statusTimer = this.options.clock.setTimeout(tick, interval);
    };
    this.statusTimer = this.options.clock.setTimeout(tick, interval);
  }

  private startDns(): void {
    const target = this.options.dnsTarget;
    if (target === undefined) {
      return;
    }
    const parsed = parseDnsTarget(target);
    const resolve = this.options.resolve ?? resolveHost;
    const run = async (): Promise<void> => {
      try {
        const addresses = await resolve(parsed.name, parsed.port);
        if (!this.stopped && addresses.length > 0) {
          this.apply([...new Set(addresses)]);
        }
      } catch {
        // A failed answer keeps the hubs this instance already holds.
      }
      if (this.stopped) {
        return;
      }
      this.dnsTimer = this.options.clock.setTimeout(() => void run(), DNS_REFRESH_MS);
    };
    void run();
  }

  /** Applies one DNS answer: a new address connects, a vanished one drains. */
  private apply(addresses: readonly string[]): void {
    if (this.closed) {
      return;
    }
    this.resolved = [...addresses];
    for (const address of addresses) {
      if (!this.entries.some((entry) => entry.target === address)) {
        this.startEntry(address);
      }
    }
    for (const entry of [...this.entries]) {
      if (entry.role === 'active' && !addresses.includes(entry.target)) {
        this.drain(entry);
      }
    }
  }

  /**
   * Takes a vanished address out of the routing, announces it and closes it once nothing of the
   * instance is in flight on its stream, or after one DNS refresh interval (30 s), whichever
   * comes first (`protocol.md`, Several hubs, Addresses).
   */
  private drain(entry: Entry): void {
    entry.role = 'draining';
    this.changed();
    const finish = (): void => {
      const index = this.entries.indexOf(entry);
      if (index >= 0) {
        this.entries.splice(index, 1);
      }
      // The hub id the drained address kept is free now: a parked address behind it connects again
      // at once (`protocol.md`, Several hubs, L1-HUBS; Go `pool.go` `remove` → `reviveLocked`).
      this.reviveParked();
    };
    const run = async (): Promise<void> => {
      const first = entry.connection;
      if (first === undefined) {
        await entry.loop.shutdown().catch(() => undefined);
        finish();
        return;
      }
      await first.deregister().catch(() => undefined);
      if (this.stopped) {
        return;
      }
      const deadline = this.options.clock.now() + DNS_REFRESH_MS;
      for (;;) {
        if (this.stopped) {
          return;
        }
        const connection = entry.connection;
        if (connection === undefined || !(this.options.inFlight?.(connection) ?? false)) {
          break;
        }
        const remaining = deadline - this.options.clock.now();
        if (remaining <= 0) {
          break;
        }
        // The app wakes a drain as its work settles; the short poll bounds a missed signal while
        // the clock runs, and the timeout is the specification's 30 s bound.
        await this.drainWait(entry, Math.min(remaining, 50));
      }
      if (this.stopped) {
        return;
      }
      await entry.loop.shutdown().catch(() => undefined);
      if (this.stopped) {
        return;
      }
      finish();
    };
    void run();
  }

  private stopTimers(): void {
    if (this.statusTimer !== undefined) {
      this.options.clock.clearTimeout(this.statusTimer);
      this.statusTimer = undefined;
    }
    if (this.dnsTimer !== undefined) {
      this.options.clock.clearTimeout(this.dnsTimer);
      this.dnsTimer = undefined;
    }
  }

  /** App work settled: a draining address may have nothing in flight on its stream any more. */
  inFlightChanged(): void {
    if (!this.stopped) {
      this.wakeDrains();
      this.wakeRolls();
    }
  }

  /** Stops every rollover wait now (the app is shutting down). */
  stopRolls(): void {
    this.rollStopped = true;
    this.wakeRolls();
  }

  private wakeRolls(): void {
    for (const wake of [...this.rollWaiters]) {
      wake();
    }
  }

  /** Waits for a change, work settling or the poll timer while a rollover drains or reconnects. */
  private waitRoll(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false;
      let timer: ClockTimer | undefined;
      const finish = (): void => {
        if (done) {
          return;
        }
        done = true;
        if (timer !== undefined) {
          this.options.clock.clearTimeout(timer);
        }
        this.rollWaiters.delete(finish);
        resolve();
      };
      this.rollWaiters.add(finish);
      timer = this.options.clock.setTimeout(finish, Math.max(1, ms));
    });
  }

  private wakeDrains(): void {
    for (const wake of [...this.drainWaiters.values()]) {
      wake();
    }
  }

  /** Waits for an app change, the poll bound or the clock deadline; returns when woken. */
  private drainWait(entry: Entry, ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      let done = false;
      let timer: ClockTimer | undefined;
      const finish = (): void => {
        if (done) {
          return;
        }
        done = true;
        if (timer !== undefined) {
          this.options.clock.clearTimeout(timer);
        }
        this.drainWaiters.delete(entry);
        resolve();
      };
      this.drainWaiters.set(entry, finish);
      timer = this.options.clock.setTimeout(finish, Math.max(1, ms));
    });
  }

  private view(entry: Entry, rejection: RegisterRejection): PoolRejection {
    const hub =
      this.options.targets.length === 1 && this.options.dnsTarget === undefined ? this.options.address : entry.target;
    return { hub, hubId: entry.hubId, rejection };
  }

  private settleReady(connection: RegisteredConnection | undefined): void {
    if (this.readySettled) {
      return;
    }
    this.readySettled = true;
    this.resolveReady(connection);
  }

  private settleLive(): void {
    for (const waiter of this.liveWaiters.splice(0)) {
      waiter();
    }
  }

  private noteRejection(entry: Entry, rejection: RegisterRejection): void {
    entry.refusal = rejection;
    const view = this.view(entry, rejection);
    this.lastRejectionValue = view;
    for (const waiter of this.rejectionWaiters.splice(0)) {
      waiter(view);
    }
  }
}

/** The id of a hub: its `RegisterAck.hub_id`, or its target as `host:port` for an empty one. */
function hubIdOf(entry: Entry, ackId?: string): string {
  const id = ackId ?? entry.hubId;
  return id === undefined || id === '' ? entry.target : id;
}

/** Rethrows the first failure of a settled batch once every member had its chance to finish. */
function throwFirstFailure(results: readonly PromiseSettledResult<unknown>[]): void {
  for (const result of results) {
    if (result.status === 'rejected') {
      throw result.reason;
    }
  }
}

/** The `dns:///name:port` target split into its name and port. */
function parseDnsTarget(target: string): { readonly name: string; readonly port: number } {
  const rest = target.slice('dns:///'.length);
  const separator = rest.lastIndexOf(':');
  return { name: rest.slice(0, separator), port: Number(rest.slice(separator + 1)) };
}

/**
 * The production resolver: every address of the name, reduced to its IPv4 addresses when it has
 * any, else its IPv6 ones, without repeats (`protocol.md`, Several hubs, Addresses: a dual-stack
 * name lists every hub under both families, and two streams of one instance to one hub replace
 * each other).
 */
async function resolveHost(name: string, port: number): Promise<string[]> {
  const answers = await lookup(name, { all: true, verbatim: true });
  const v4 = answers.filter((answer) => answer.family === 4);
  const chosen = v4.length > 0 ? v4 : answers.filter((answer) => answer.family === 6);
  const targets: string[] = [];
  for (const answer of chosen) {
    const address = answer.address.replace(/%.*$/, '');
    const target = answer.family === 6 ? `[${address}]:${port}` : `${address}:${port}`;
    if (!targets.includes(target)) {
      targets.push(target);
    }
  }
  return targets;
}
