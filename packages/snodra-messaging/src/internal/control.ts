/**
 * The control of this instance's event processors: the hub's `ControlRequest`s (`handle`), the
 * local `pause`/`resume`, and the convergence of every processor on its `processor_control`
 * document (`ProcessorControlStore`).
 *
 * Requests run off the hub's read loop, one at a time per processor (a promise chain each), except
 * the renewal of the operation this instance holds, which is answered at once, and the dead-letter
 * list while a reset of the processor executes here; a retry, retry-all or discard beside an
 * execute is refused `LOCKED` at once. A prepare or renewal with a lease under `MIN_RESET_LEASE_MS`
 * is `INVALID`. A reset needs the event store's `replay` capability: without it a prepare or an
 * execute is refused `UNSUPPORTED` before anything changes (the processor keeps its subscription).
 *
 * A reset executes here only for an operation this instance holds, through the event store's
 * `EventStoreAdmin`: the target is planned, nobody may read the subscription, the ranges that
 * replay are extended by the still-open ones, the processor's reset handlers run (any range only),
 * then the markers of the ranges are deleted, the ranges written and the positions moved. While it
 * runs a timer extends the lease; right before the markers and again before the apply that renewal
 * must succeed (and the execute be within `RESET_EXECUTE_LIMIT_MS`), otherwise it stops with
 * `FAILED` "lease lost". A refusal after the reset handlers ran says what changed.
 *
 * `EventConsumer.stop()` is terminal: a stopped consumer never reads again. The plane therefore
 * owns a consumer slot and builds a fresh consumer with `buildConsumer` whenever the processor must
 * consume again after a prepare, an expired lease or a finish (see `ensureRunning`).
 *
 * Every `CONTROL_POLL_MS` the documents are read again and applied: a pause or resume made through
 * another instance, a lock taken (the consumer leaves its subscription) or cleared (it subscribes
 * again), a lease that passed (the instance clears the operation it held and resumes), and the
 * replay ranges this instance consumed past (removed). A document read before a local change is
 * never applied (the local change counter).
 *
 * `library-authors/writing-a-library.md`, the library-authors' reset contract; Kotlin's
 * `control/ProcessorControl.kt`.
 */

import type { EventStore, EventStoreAdmin, ReplayRange, ResetTarget } from '../eventstore.js';
import { EventStoreInvalidError, EventStoreSubscribersActiveError, EventStoreUnsupportedError } from '../eventstore.js';
import {
  ClientMessage,
  ControlRefusal,
  ControlReply,
  type ControlRequest,
  type ProcessorStatus,
} from '../hubpb/hub.js';
import type { MessageDefinition } from '../message.js';
import type { DeadLetterMode } from '../settings.js';
import type { MessageStore, ProcessorControlState } from '../store.js';
import type { Clock, ClockTimer } from './clock.js';
import type { EventConsumer } from './consumer.js';
import { durationText } from './duration.js';
import { InvalidRequestError } from './errors.js';
import type { EventRegistry } from './event-registry.js';
import { DeadLetterAdmin } from './letters.js';
import { merged, type PositionOrder, replaying } from './reset-ranges.js';
import type { ResetHandler, ResetRegistry } from './reset-registry.js';
import { trackStorePortCall } from './transaction.js';

/** How often the `processor_control` documents are read. */
export const CONTROL_POLL_MS = 5_000;

/** The shortest lease a `ResetPrepare` may ask for (the hub asks for 30 s). */
export const MIN_RESET_LEASE_MS = 1_000;

/**
 * How long a reset prepare waits, from its arrival, for the processor's consumer to stop (and how
 * long a poll's stop waits): 8 s, leaving 2 s of the hub's 10 s control timeout.
 */
export const RESET_PREPARE_BOUND_MS = 8_000;

/** The executor of a reset extends its lease at least this often (at most a third of the lease). */
export const LEASE_EXTENSION_MS = 10_000;

/** An execute that runs longer than this loses its lease: the other instances resume. */
export const RESET_EXECUTE_LIMIT_MS = 120_000;

/** For how long at least an operation that ended here is remembered (twice its lease when longer). */
export const FINISHED_KEPT_MS = 60_000;

/** ... and at most this long (a lease of years would overflow the clock). */
export const FINISHED_KEPT_MAX_MS = 86_400_000;

/** Refusal messages are cut to this many UTF-8 bytes, never a payload. */
export const MAX_CONTROL_TEXT_BYTES = 512;

/** How often the processors' dead-letter counts are sampled (the references' fixed timing). */
export const DEAD_LETTER_SAMPLE_MS = 30_000;

/** The most letters a `DeadLetterList` may ask for (the hub clamps the same). */
export const MAX_DEAD_LETTER_LIST = 100;

/** A control reply's type names end here, as the protocol bounds an event type. */
const MAX_CONTROL_TYPE_BYTES = 256;

/** The refusal of a prepare without an operation id or with a lease under `MIN_RESET_LEASE_MS`. */
const BAD_PREPARE = 'a prepare needs an operation id and a lease of at least 1s';

/** The refusal of a dead-letter list with a limit outside 1..100. */
const BAD_LIMIT = `the limit must be 1 to ${MAX_DEAD_LETTER_LIST}`;

/** The refusal of a queued action once the plane detached. */
const STOPPING = 'the event processors are stopping';

/** The most bytes of the cause in a refusal that also says what the execute changed. */
const MAX_CAUSE_BYTES = 300;

/** What a `handle` answer is sent on: the connection the request arrived on. */
export interface ControlConnection {
  send(message: ClientMessage): void;
}

/** What the plane needs from the app: both stores, the reset handlers, the clock and a consumer factory. */
export interface ProcessorControlOptions {
  readonly store: MessageStore;
  readonly events: EventStore;
  readonly resets: ResetRegistry;
  readonly clock: Clock;
  /** Builds a fresh consumer for `processor` (a stopped one is terminal and never restarts). */
  readonly buildConsumer: (processor: string) => EventConsumer;
  /** Where a record the processor cannot handle goes (`SNODRA_EVENTS_DEAD_LETTER_MODE`). */
  readonly deadLetterMode: DeadLetterMode;
  /** The event handlers, whose versions and handlers a dead letter's retry reads. */
  readonly registry: EventRegistry;
  /** Reads a letter's payload as one handler's message; the app passes `decodeMessageValue`. */
  readonly decode: (definition: MessageDefinition, bytes: Uint8Array) => unknown;
}

/** The operation this instance holds the lock for, with the lease it was asked for. */
interface Held {
  readonly id: string;
  readonly leaseMs: number;
}

/** One processor: its consumer, its request queue and the operation held for it. */
interface Slot {
  readonly processor: string;
  consumer: EventConsumer;
  /** The tail of this processor's one-action-at-a-time chain. */
  queue: Promise<void>;
  held: Held | undefined;
  /** The operation whose execute runs on the queue now; undefined when none. */
  executing: string | undefined;
  /** The operations that ended here, with the epoch time until which they are remembered. */
  readonly finished: Map<string, number>;
  /** Counts the changes made to this processor here: a document read at another count is stale. */
  changes: number;
  /** The pause this slot applied, so a poll applies only a change. */
  paused: boolean;
  /** Whether the slot's consumer reads now (a stopped consumer is terminal). */
  running: boolean;
  /** Whether the slot's consumer was stopped and must be rebuilt to read again. */
  terminal: boolean;
  /** The open replay ranges as last read or written. */
  replay: readonly ReplayRange[];
  /** The operation another instance holds (the consumer stays stopped for it). */
  foreignId: string | undefined;
  /** The execute's lease-extension timer, while one runs. */
  extension: ClockTimer | undefined;
}

/** What an execute changed before it stopped. */
interface Changed {
  handlers: number;
  markers: bigint;
  ranges: boolean;
}

/** The control plane of an app's event processors: see the module comment. */
export class ProcessorControl {
  private readonly store: MessageStore;
  private readonly events: EventStore;
  private readonly resets: ResetRegistry;
  private readonly clock: Clock;
  private readonly buildConsumer: (processor: string) => EventConsumer;
  private readonly deadLetterMode: DeadLetterMode;
  private readonly letters: DeadLetterAdmin;
  private readonly slots = new Map<string, Slot>();
  /** When each prepare request arrived: its 8 s bound counts from there, queue wait included. */
  private readonly prepareArrivals = new WeakMap<ControlRequest, number>();
  private pollTimer: ClockTimer | undefined;
  private sampleTimer: ClockTimer | undefined;
  /** A parked-letter resample is queued or running: later kicks join it. */
  private kickQueued = false;
  private detached = true;

  constructor(options: ProcessorControlOptions) {
    this.store = options.store;
    this.events = options.events;
    this.resets = options.resets;
    this.clock = options.clock;
    this.buildConsumer = options.buildConsumer;
    this.deadLetterMode = options.deadLetterMode;
    this.letters = new DeadLetterAdmin({
      store: options.store,
      registry: options.registry,
      clock: options.clock,
      decode: options.decode,
    });
  }

  /**
   * Takes over starting `consumers`: reads their documents, starts each as its document says
   * (paused, replaying, stopped while an unexpired operation holds its lock), then polls the
   * documents. When the documents cannot be read no consumer starts (a pause must not be missed);
   * the polls retry.
   */
  async attach(consumers: readonly EventConsumer[]): Promise<void> {
    let docs: Map<string, ProcessorControlState> | undefined;
    try {
      docs = new Map<string, ProcessorControlState>();
      for (const consumer of consumers) {
        docs.set(consumer.processorName, await this.store.control.get(consumer.processorName));
      }
    } catch (error) {
      warn(
        'could not read the processor control documents: no event processor starts until a poll reads them',
        detail(error),
      );
      docs = undefined;
    }
    this.detached = false;
    for (const consumer of consumers) {
      const slot: Slot = {
        processor: consumer.processorName,
        consumer,
        queue: Promise.resolve(),
        held: undefined,
        executing: undefined,
        finished: new Map(),
        changes: 0,
        paused: false,
        running: false,
        terminal: false,
        replay: [],
        foreignId: undefined,
        extension: undefined,
      };
      this.slots.set(slot.processor, slot);
      this.listen(slot);
    }
    try {
      if (docs !== undefined) {
        const now = this.clock.now();
        for (const slot of this.slots.values()) {
          await this.converge(slot, docs.get(slot.processor), now, 0, true);
        }
      }
    } catch (error) {
      this.detach();
      throw error;
    }
    this.startSampling();
    this.schedulePoll();
  }

  /**
   * Stops polling and taking requests (the consumers are stopped by their owner). Returns the
   * consumers the slots hold now, so the owner stops the ones rebuilt after a reset too.
   */
  detach(): readonly EventConsumer[] {
    this.detached = true;
    if (this.pollTimer !== undefined) {
      this.clock.clearTimeout(this.pollTimer);
      this.pollTimer = undefined;
    }
    if (this.sampleTimer !== undefined) {
      this.clock.clearTimeout(this.sampleTimer);
      this.sampleTimer = undefined;
    }
    const current: EventConsumer[] = [];
    for (const slot of this.slots.values()) {
      if (slot.extension !== undefined) {
        this.clock.clearTimeout(slot.extension);
        slot.extension = undefined;
      }
      current.push(slot.consumer);
    }
    this.slots.clear();
    return current;
  }

  /**
   * One `ProcessorStatus` per processor this instance runs now, in slot order (the app's processors
   * as it registered them), built from memory only: the whole list each status report. Reads the
   * plane's live consumers, never the ones an app may still keep from before a reset.
   */
  statuses(): ProcessorStatus[] {
    const statuses: ProcessorStatus[] = [];
    for (const slot of this.slots.values()) {
      statuses.push(slot.consumer.status());
    }
    return statuses;
  }

  /**
   * Samples every processor's dead-letter count: all of them, or only those that parked a letter
   * since the last sample. Nothing is sampled outside the `collection` mode, whose count reads 0.
   * @internal
   */
  async sampleDeadLetters(force = true): Promise<void> {
    if (this.deadLetterMode !== 'collection') {
      return;
    }
    for (const slot of this.slots.values()) {
      if (this.detached || this.slots.get(slot.processor) !== slot) {
        continue;
      }
      if (!force && !slot.consumer.lettersParked) {
        continue;
      }
      try {
        slot.consumer.sampleDeadLetters(await this.store.deadLetters.count(slot.processor));
      } catch (error) {
        warn(`could not count the dead letters of processor ${slot.processor}`, detail(error));
      }
    }
  }

  /**
   * Handles one `ControlRequest`, answering exactly one `ControlReply` on `connection`: at once for
   * a renewal of the held operation, the dead-letter list beside an execute and the letter changes
   * refused `LOCKED`; otherwise behind the processor's queue.
   */
  handle(request: ControlRequest, connection: ControlConnection): void {
    if (this.detached) {
      this.answer(request, connection, this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, STOPPING));
      return;
    }
    const prepare = request.action?.$case === 'resetPrepare' ? request.action.resetPrepare : undefined;
    if (prepare !== undefined) {
      this.prepareArrivals.set(request, this.clock.now());
    }
    if (prepare !== undefined && Number(prepare.leaseMs) < MIN_RESET_LEASE_MS) {
      this.answer(request, connection, this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, BAD_PREPARE));
      return;
    }
    const slot = this.slots.get(request.processor);
    if (slot === undefined) {
      this.answer(
        request,
        connection,
        this.refused(
          request,
          ControlRefusal.CONTROL_REFUSAL_UNKNOWN_PROCESSOR,
          `processor ${request.processor} does not run on this instance`,
        ),
      );
      return;
    }
    const action = request.action?.$case;
    if (prepare !== undefined && slot.held?.id === prepare.operationId) {
      // A renewal of the operation held here: answered at once, never behind an execute of it.
      this.answerNow(slot, request, connection, () => this.renew(slot, request));
      return;
    }
    if (slot.executing !== undefined && action === 'deadLetterList') {
      // Dead letters never wait behind an execute (the hub gives a request 10 s): the list only reads.
      this.answerNow(slot, request, connection, () => this.listLetters(request));
      return;
    }
    if (slot.executing !== undefined && LETTER_CHANGES.has(action ?? '')) {
      this.answer(
        request,
        connection,
        this.refused(
          request,
          ControlRefusal.CONTROL_REFUSAL_LOCKED,
          `processor '${request.processor}' is executing reset operation ${slot.executing}; try again when it finished`,
        ),
      );
      return;
    }
    this.enqueue(slot, request, connection);
  }

  /** Pauses `processor` on every instance (the document says so; the others follow within a poll). */
  async pause(processor: string): Promise<void> {
    const slot = this.slot(processor);
    await this.setPaused(slot, true, 'local');
  }

  /** Resumes `processor` on every instance. */
  async resume(processor: string): Promise<void> {
    const slot = this.slot(processor);
    await this.setPaused(slot, false, 'local');
  }

  private slot(processor: string): Slot {
    const slot = this.slots.get(processor);
    if (slot === undefined) {
      // This library's stable mapping of the references' "invalid" refusal for a processor this
      // instance does not run (Go wraps ErrInvalid, Python raises NotRunHere): the pause and resume
      // the App exposes refuse with it, naming the processor.
      throw new InvalidRequestError(`processor ${processor} does not run on this instance`);
    }
    return slot;
  }

  // --- the queue ---

  private enqueue(slot: Slot, request: ControlRequest, connection: ControlConnection): void {
    const previous = slot.queue;
    let release: () => void = () => undefined;
    slot.queue = new Promise<void>((resolve) => {
      release = resolve;
    });
    void previous.then(async () => {
      try {
        if (this.detached || this.slots.get(slot.processor) !== slot) {
          this.answer(request, connection, this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, STOPPING));
          return;
        }
        this.answer(request, connection, await this.guarded(slot, request));
      } finally {
        release();
      }
    });
  }

  private answerNow(
    slot: Slot,
    request: ControlRequest,
    connection: ControlConnection,
    work: () => Promise<ControlReply>,
  ): void {
    if (this.detached || this.slots.get(slot.processor) !== slot) {
      this.answer(request, connection, this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, STOPPING));
      return;
    }
    void this.guarded(slot, request, work).then((reply) => this.answer(request, connection, reply));
  }

  private answer(request: ControlRequest, connection: ControlConnection, reply: ControlReply): void {
    info(`control ${request.controlId} ${actionOf(request)} on processor ${request.processor}: ${describe(reply)}`);
    try {
      connection.send(ClientMessage.create({ message: { $case: 'controlReply', controlReply: reply } }));
    } catch (error) {
      warn(`could not send the reply to control ${request.controlId}`, detail(error));
    }
  }

  private async guarded(
    slot: Slot,
    request: ControlRequest,
    work: () => Promise<ControlReply> | ControlReply = () => this.act(slot, request),
  ): Promise<ControlReply> {
    try {
      return await work();
    } catch (error) {
      warn(`control ${request.controlId} on processor ${request.processor} failed`, detail(error));
      return this.failed(request, error);
    }
  }

  private act(slot: Slot, request: ControlRequest): Promise<ControlReply> | ControlReply {
    switch (request.action?.$case) {
      case 'pause':
        return this.setPaused(slot, true, request.controlId).then(() => this.ok(request, 'paused'));
      case 'resume':
        return this.setPaused(slot, false, request.controlId).then(() => this.ok(request, 'resumed'));
      case 'resetPrepare':
        return this.prepare(slot, request);
      case 'resetExecute':
        return this.execute(slot, request);
      case 'resetFinish':
        return this.finish(slot, request);
      case 'deadLetterList':
        return this.listLetters(request);
      case 'deadLetterRetry':
        return this.retryLetter(request);
      case 'deadLetterRetryAll':
        return this.retryAllLetters(request);
      case 'deadLetterDiscard':
        return this.discardLetter(request);
      default:
        return this.refused(
          request,
          ControlRefusal.CONTROL_REFUSAL_INVALID,
          'the control request has no action this instance knows',
        );
    }
  }

  private async setPaused(slot: Slot, paused: boolean, by: string): Promise<void> {
    await trackStorePortCall(this.store.control, (port) =>
      port.setPaused(slot.processor, paused, by, this.clock.now()),
    );
    if (paused) {
      slot.consumer.pause();
    } else {
      slot.consumer.resume();
    }
    slot.paused = paused;
    slot.changes += 1;
  }

  // --- reset ---

  /** The renewal of the operation held on `slot`. One whose lock is gone is refused, never a prepare. */
  private async renew(slot: Slot, request: ControlRequest): Promise<ControlReply> {
    const prepare = request.action?.$case === 'resetPrepare' ? request.action.resetPrepare : undefined;
    if (prepare === undefined) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'the reset has no prepare');
    }
    const op = prepare.operationId;
    const leaseMs = Number(prepare.leaseMs);
    const processor = slot.processor;
    const now = this.clock.now();
    if (await this.store.control.extend(processor, op, now + leaseMs, now)) {
      // Renewal is a prepare too: it answers ok only once the consumer has left the subscription,
      // waiting at most the prepare bound from this request's arrival.
      if (slot.running || !slot.consumer.stopped) {
        const stopped = await this.stopConsumer(slot, this.prepareArrivals.get(request));
        if (!stopped) {
          return this.notStopped(request, processor, op);
        }
      }
      return this.ok(request, 'lease renewed');
    }
    // Its lease passed and was cleared, or it finished meanwhile: a late renewal must not take the free lock.
    if (slot.held?.id === op) {
      slot.held = undefined;
    }
    slot.changes += 1;
    this.ended(slot, op, leaseMs);
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED,
      `lock lost: operation ${op} no longer holds the lock of processor ${processor}`,
    );
  }

  private async prepare(slot: Slot, request: ControlRequest): Promise<ControlReply> {
    const prepare = request.action?.$case === 'resetPrepare' ? request.action.resetPrepare : undefined;
    if (prepare === undefined) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, BAD_PREPARE);
    }
    const op = prepare.operationId;
    const leaseMs = Number(prepare.leaseMs);
    if (op.trim() === '' || leaseMs < MIN_RESET_LEASE_MS) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, BAD_PREPARE);
    }
    if (!this.events.supports('replay')) {
      return this.unsupported(request, 'replay');
    }
    if (this.hasEnded(slot, op)) {
      return this.refused(
        request,
        ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED,
        `operation ${op} already finished on this instance`,
      );
    }
    const processor = slot.processor;
    const now = this.clock.now();
    const locked = await this.store.control.lock(processor, op, now + leaseMs, now);
    if (!locked.taken) {
      const holder = locked.holder;
      return this.refused(
        request,
        ControlRefusal.CONTROL_REFUSAL_LOCKED,
        holder === undefined
          ? `another operation holds the lock of processor ${processor}`
          : `operation ${holder.id} holds the lock of processor ${processor} until ${holder.leaseUntilMs}`,
      );
    }
    slot.held = { id: op, leaseMs };
    slot.changes += 1;
    slot.consumer.operationId = op;
    // The consumer leaves its subscription: a reset must move positions nobody reads. The stop
    // waits at most 8 s from this request's arrival; a handler still running at the bound refuses
    // and keeps the lock, never answering ok while it may still read or acknowledge records.
    let stopped = true;
    if (slot.running || !slot.consumer.stopped) {
      stopped = await this.stopConsumer(slot, this.prepareArrivals.get(request));
    }
    if (!stopped) {
      return this.notStopped(request, processor, op);
    }
    return this.ok(request, `stopped, left the subscription ${slot.consumer.spec.name}`);
  }

  /** The prepare bound passed with a reader or handler still running: FAILED, the lock kept. */
  private notStopped(request: ControlRequest, processor: string, op: string): ControlReply {
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_FAILED,
      `the subscription did not stop within ${durationText(RESET_PREPARE_BOUND_MS)}: the handler of the record in hand of processor ${processor} is still running (it ignored its cancellation); operation ${op} keeps the lock`,
    );
  }

  private async execute(slot: Slot, request: ControlRequest): Promise<ControlReply> {
    if (!this.events.supports('replay')) {
      return this.unsupported(request, 'replay');
    }
    const execute = request.action?.$case === 'resetExecute' ? request.action.resetExecute : undefined;
    const op = execute?.operationId ?? '';
    const held = slot.held;
    if (held === undefined || held.id !== op) {
      return this.notPrepared(slot, request, op);
    }
    slot.executing = op;
    const period = Math.max(1, Math.min(LEASE_EXTENSION_MS, Math.floor(held.leaseMs / 3)));
    const until = this.clock.now() + RESET_EXECUTE_LIMIT_MS;
    const tick = (): void => {
      if (this.detached || this.slots.get(slot.processor) !== slot || this.clock.now() >= until) {
        return;
      }
      const now = this.clock.now();
      void this.store.control.extend(slot.processor, op, now + held.leaseMs, now).catch((error: unknown) => {
        warn(`could not extend the lease of reset operation ${op}`, detail(error));
      });
      slot.extension = this.clock.setTimeout(tick, period);
    };
    slot.extension = this.clock.setTimeout(tick, period);
    try {
      return await this.reset(slot, request, held, until);
    } finally {
      if (slot.extension !== undefined) {
        this.clock.clearTimeout(slot.extension);
        slot.extension = undefined;
      }
      if (this.clock.now() < until) {
        // A whole lease for the finish.
        const now = this.clock.now();
        try {
          await this.store.control.extend(slot.processor, op, now + held.leaseMs, now);
        } catch (error) {
          warn(`could not extend the lease of reset operation ${op} before the finish`, detail(error));
        }
      }
      slot.executing = undefined;
    }
  }

  /** Null when `held`'s lease was extended now and the execute is within `until`; else why not. */
  private async leaseLost(slot: Slot, held: Held, until: number): Promise<string | undefined> {
    if (this.clock.now() - until >= 0) {
      return `lease lost: the reset ran longer than ${durationText(RESET_EXECUTE_LIMIT_MS)}`;
    }
    let renewed: boolean;
    try {
      const now = this.clock.now();
      renewed = await this.store.control.extend(slot.processor, held.id, now + held.leaseMs, now);
    } catch (error) {
      return `lease lost: cannot extend it: ${errorText(error)}`;
    }
    return renewed
      ? undefined
      : `lease lost: operation ${held.id} no longer holds the lock of processor ${slot.processor}`;
  }

  private async reset(slot: Slot, request: ControlRequest, held: Held, until: number): Promise<ControlReply> {
    const processor = slot.processor;
    const spec = slot.consumer.spec;
    const execute = request.action?.$case === 'resetExecute' ? request.action.resetExecute : undefined;
    const wire = execute?.target;
    let target: ResetTarget;
    if (wire?.to === undefined) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'the reset has no target');
    }
    switch (wire.to.$case) {
      case 'earliest':
        target = { kind: 'earliest' };
        break;
      case 'latest':
        target = { kind: 'latest' };
        break;
      case 'timestampMs':
        target = { kind: 'timestamp', timestampMs: Number(wire.to.timestampMs) };
        break;
      case 'positions': {
        const listed = wire.to.positions.positions;
        if (listed.length === 0) {
          return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'the positions target lists no segment');
        }
        const positions = new Map<string, string>();
        for (const item of listed) {
          if (positions.has(item.segment)) {
            return this.refused(
              request,
              ControlRefusal.CONTROL_REFUSAL_INVALID,
              'the positions target names a segment twice',
            );
          }
          positions.set(item.segment, item.position);
        }
        target = { kind: 'positions', positions: [...positions].map(([segment, position]) => ({ segment, position })) };
        break;
      }
      default:
        return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'the reset has no target');
    }
    const compare: PositionOrder = (left, right) => this.events.compare(left, right);
    let admin: EventStoreAdmin;
    try {
      admin = this.events.admin(spec);
    } catch (error) {
      return this.storeRefusal(request, error);
    }
    let plan: readonly ReplayRange[];
    let members: readonly string[];
    try {
      plan = await admin.plan(target);
      members = await admin.members();
    } catch (error) {
      return this.storeRefusal(request, error);
    }
    if (members.length > 0) {
      return this.refused(
        request,
        ControlRefusal.CONTROL_REFUSAL_SUBSCRIBERS_ACTIVE,
        `subscription ${spec.name} still has ${members.length} subscriber(s): ${members.join(', ')}`,
      );
    }
    const open = (await this.store.control.get(processor)).replay;
    const ranges = replaying(plan, target, open, compare);
    const changed: Changed = { handlers: 0, markers: 0n, ranges: false };
    const toldReply = (reply: ControlReply): ControlReply => {
      if (!isRefused(reply) || (changed.handlers === 0 && changed.markers === 0n && !changed.ranges)) {
        return reply;
      }
      const deleted = changed.markers === 0n ? 'no markers deleted' : `${changed.markers} markers deleted`;
      const written = changed.ranges ? ', replay ranges written' : '';
      const cause = cut(refusalMessage(reply), MAX_CAUSE_BYTES);
      const message = `${cause}; reset handlers ran (${changed.handlers}), ${deleted}${written}, positions not moved: retry the reset`;
      return withRefusalMessage(reply, cut(message, MAX_CONTROL_TEXT_BYTES));
    };
    if (ranges.length > 0) {
      const context = { processor, operationId: held.id, target, ranges };
      for (const handler of this.resets.handlers(processor)) {
        changed.handlers += 1;
        try {
          await handler(context);
        } catch (error) {
          warn(
            `reset handler of processor ${processor} failed, the reset ${held.id} stops before the markers`,
            detail(error),
          );
          return toldReply(
            this.refused(
              request,
              ControlRefusal.CONTROL_REFUSAL_RESET_HANDLER_FAILED,
              `${handlerLabel(handler)} failed: ${errorText(error)}`,
            ),
          );
        }
      }
    }
    const lost = await this.leaseLost(slot, held, until);
    if (lost !== undefined) {
      return toldReply(this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, lost));
    }
    let replay: readonly ReplayRange[];
    try {
      if (ranges.length > 0) {
        changed.markers = BigInt(await this.store.processed.deleteMarkers(processor, ranges));
      }
      replay = merged(open, ranges, compare);
      if (ranges.length > 0) {
        await this.store.control.setReplay(processor, replay, this.clock.now());
      }
      changed.ranges = ranges.length > 0;
      const lostAgain = await this.leaseLost(slot, held, until);
      if (lostAgain !== undefined) {
        return toldReply(this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, lostAgain));
      }
      try {
        await admin.apply(plan);
      } catch (error) {
        return toldReply(this.storeRefusal(request, error));
      }
    } catch (error) {
      warn(`reset ${held.id} of processor ${processor} failed after its reset handlers`, detail(error));
      return toldReply(this.failed(request, error));
    }
    slot.changes += 1;
    slot.replay = replay;
    slot.consumer.replay(replay);
    info(
      `processor ${processor} reset to ${target.kind} by operation ${held.id}: positions ${plan
        .map((range) => `${range.segment}@${range.start}`)
        .join(', ')}, replay ${ranges.length}, ${changed.markers} markers deleted, ${changed.handlers} reset handlers`,
    );
    return ControlReply.create({
      controlId: request.controlId,
      result: {
        $case: 'reset',
        reset: {
          ranges: ranges.map((range) => ({ segment: range.segment, from: range.start, until: range.until })),
          markersDeleted: changed.markers,
          resetHandlers: changed.handlers,
        },
      },
    });
  }

  private async finish(slot: Slot, request: ControlRequest): Promise<ControlReply> {
    const finish = request.action?.$case === 'resetFinish' ? request.action.resetFinish : undefined;
    const op = finish?.operationId ?? '';
    const processor = slot.processor;
    const leaseMs = slot.held?.id === op ? slot.held.leaseMs : 0;
    this.ended(slot, op, leaseMs);
    if (slot.held?.id === op) {
      await this.store.control.release(processor, op, this.clock.now());
      slot.held = undefined;
      slot.changes += 1;
      await this.converge(slot);
      return this.ok(request, this.releasedDetail(slot));
    }
    const current = (await this.store.control.get(processor)).operation;
    const now = this.clock.now();
    if (current === undefined || current.leaseUntilMs <= now) {
      await this.converge(slot);
      return this.ok(request, 'no operation holds the lock');
    }
    if (current.id === op) {
      await this.store.control.release(processor, op, now);
      await this.converge(slot);
      return this.ok(request, this.releasedDetail(slot));
    }
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED,
      `operation ${current.id} holds the lock of processor ${processor}, not ${op}`,
    );
  }

  /**
   * The finish reply: consuming resumed only once a reader started; a left-behind reader still
   * running holds the next start for a later poll, so the answer says that instead.
   */
  private releasedDetail(slot: Slot): string {
    return slot.running ? 'released, consuming again' : 'released, waiting for the left-behind reader to end';
  }

  private async notPrepared(slot: Slot, request: ControlRequest, op: string): Promise<ControlReply> {
    const current = (await this.store.control.get(slot.processor)).operation;
    const holder =
      current !== undefined && current.leaseUntilMs > this.clock.now()
        ? `; operation ${current.id} holds the lock`
        : '';
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_NOT_PREPARED,
      `operation ${op} is not prepared on this instance${holder}`,
    );
  }

  /** The refusal of what the event store refused or failed at. */
  private storeRefusal(request: ControlRequest, error: unknown): ControlReply {
    if (error instanceof EventStoreUnsupportedError) {
      return this.unsupported(request, error.feature);
    }
    if (error instanceof EventStoreInvalidError) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, error.message);
    }
    if (error instanceof EventStoreSubscribersActiveError) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_SUBSCRIBERS_ACTIVE, error.message);
    }
    warn(`reset of processor ${request.processor}: the event store failed`, detail(error));
    return this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, errorText(error));
  }

  /** The refusal of an action the event store cannot do. */
  private unsupported(request: ControlRequest, capability: string): ControlReply {
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_UNSUPPORTED,
      `the event store ${this.events.name} lacks the capability ${capability}: processor ${request.processor} cannot be reset`,
    );
  }

  // --- the dead letters ---

  /** The refusal of every dead-letter action when the mode keeps no letters. */
  private wrongMode(request: ControlRequest): ControlReply | undefined {
    if (this.deadLetterMode === 'collection') {
      return undefined;
    }
    return this.refused(
      request,
      ControlRefusal.CONTROL_REFUSAL_INVALID,
      `the dead-letter mode is ${this.deadLetterMode}: there is nothing to list, retry or discard`,
    );
  }

  /** Lists the processor's letters, oldest first, without payloads or headers, with their total. */
  private async listLetters(request: ControlRequest): Promise<ControlReply> {
    const refused = this.wrongMode(request);
    if (refused !== undefined) {
      return refused;
    }
    const list = request.action?.$case === 'deadLetterList' ? request.action.deadLetterList : undefined;
    const limit = list?.limit ?? 0;
    if (limit < 1 || limit > MAX_DEAD_LETTER_LIST) {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, `${BAD_LIMIT}, got ${limit}`);
    }
    const letters = await this.letters.list(request.processor, limit);
    const total = await this.letters.count(request.processor);
    return ControlReply.create({
      controlId: request.controlId,
      result: {
        $case: 'deadLetters',
        deadLetters: {
          letters: letters.map((letter) => ({
            id: letter.id,
            processor: letter.processor,
            source: letter.source,
            segment: letter.segment,
            position: letter.position,
            key: letter.key ?? '',
            eventId: letter.eventId ?? '',
            eventType: cut(letter.eventType ?? '', MAX_CONTROL_TYPE_BYTES),
            reason: letter.reason,
            errorType: cut(letter.error.type, MAX_CONTROL_TYPE_BYTES),
            errorMessage: cut(letter.error.message),
            blockedBy: letter.blockedBy ?? '',
            attempts: letter.attempts,
            parkedAtMs: BigInt(letter.parkedAtMs),
            lastAttemptAtMs: BigInt(letter.lastAttemptAtMs),
          })),
          total: BigInt(total),
        },
      },
    });
  }

  /** Retries the request's letter once; see `DeadLetterAdmin.retry`. */
  private async retryLetter(request: ControlRequest): Promise<ControlReply> {
    const refused = this.wrongMode(request);
    if (refused !== undefined) {
      return refused;
    }
    const retry = request.action?.$case === 'deadLetterRetry' ? request.action.deadLetterRetry : undefined;
    const id = retry?.letterId ?? '';
    if (id.trim() === '') {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'no letter id');
    }
    const outcome = await this.letters.retryFor(request.processor, id);
    info(`retry of dead letter ${id} in processor ${request.processor}: ${outcome.result}`);
    return ControlReply.create({
      controlId: request.controlId,
      result: { $case: 'retry', retry: { result: outcome.result, detail: cut(outcome.detail) } },
    });
  }

  /** Retries every letter of the request's processor; see `DeadLetterAdmin.retryAll`. */
  private async retryAllLetters(request: ControlRequest): Promise<ControlReply> {
    const refused = this.wrongMode(request);
    if (refused !== undefined) {
      return refused;
    }
    const outcome = await this.letters.retryAll(request.processor);
    info(
      `retried the dead letters of processor ${request.processor}: ${outcome.retried} retried, ${outcome.failed} failed, ${outcome.blocked} blocked, ${outcome.skipped} skipped`,
    );
    return ControlReply.create({
      controlId: request.controlId,
      result: {
        $case: 'retryAll',
        retryAll: {
          retried: BigInt(outcome.retried),
          failed: BigInt(outcome.failed),
          blocked: BigInt(outcome.blocked),
          skipped: BigInt(outcome.skipped),
        },
      },
    });
  }

  /** Deletes the request's letter; `NOT_FOUND` when it is gone (or another processor's). */
  private async discardLetter(request: ControlRequest): Promise<ControlReply> {
    const refused = this.wrongMode(request);
    if (refused !== undefined) {
      return refused;
    }
    const discard = request.action?.$case === 'deadLetterDiscard' ? request.action.deadLetterDiscard : undefined;
    const id = discard?.letterId ?? '';
    if (id.trim() === '') {
      return this.refused(request, ControlRefusal.CONTROL_REFUSAL_INVALID, 'no letter id');
    }
    const deleted = await this.letters.discardFor(request.processor, id);
    if (!deleted) {
      return this.refused(
        request,
        ControlRefusal.CONTROL_REFUSAL_NOT_FOUND,
        `no dead letter ${id} in processor ${request.processor}`,
      );
    }
    return this.ok(request, `discarded dead letter ${id}`);
  }

  // --- convergence ---

  /**
   * Runs one poll to its end now instead of waiting for the timer: the tests drive a convergence pass
   * deterministically (the timer's own poll still schedules the next one).
   * @internal
   */
  async pollOnce(): Promise<void> {
    await this.poll();
  }

  private schedulePoll(): void {
    if (this.detached) {
      return;
    }
    this.pollTimer = this.clock.setTimeout(() => {
      void this.poll();
    }, CONTROL_POLL_MS);
  }

  /** Samples the letters at once (a processor may start with letters another instance parked) then every 30 s. */
  private startSampling(): void {
    void this.sampleDeadLetters(true);
    const tick = (): void => {
      if (this.detached) {
        return;
      }
      void this.sampleDeadLetters(true);
      this.sampleTimer = this.clock.setTimeout(tick, DEAD_LETTER_SAMPLE_MS);
    };
    this.sampleTimer = this.clock.setTimeout(tick, DEAD_LETTER_SAMPLE_MS);
  }

  /** Tells `slot`'s consumer to ask for an at-once resample whenever it parks a letter. */
  private listen(slot: Slot): void {
    slot.consumer.onLettersParked(() => this.kickSample());
  }

  /** Resamples the parked processors at once, joining a kick already queued. */
  private kickSample(): void {
    if (this.detached || this.kickQueued) {
      return;
    }
    this.kickQueued = true;
    void Promise.resolve().then(async () => {
      this.kickQueued = false;
      await this.sampleDeadLetters(false);
    });
  }

  private async poll(): Promise<void> {
    if (this.detached) {
      return;
    }
    const slots = [...this.slots.values()];
    if (slots.length === 0) {
      this.schedulePoll();
      return;
    }
    const readAt = new Map<string, number>();
    for (const slot of slots) {
      readAt.set(slot.processor, slot.changes);
    }
    const docs = new Map<string, ProcessorControlState>();
    try {
      for (const slot of slots) {
        docs.set(slot.processor, await this.store.control.get(slot.processor));
      }
    } catch (error) {
      warn('could not read the processor control documents, keeping the processors as they are', detail(error));
      this.schedulePoll();
      return;
    }
    const now = this.clock.now();
    for (const slot of slots) {
      try {
        await this.converge(slot, docs.get(slot.processor), now, readAt.get(slot.processor) ?? slot.changes);
        await this.removePassed(slot, now);
      } catch (error) {
        warn(`could not apply the control document of processor ${slot.processor}`, detail(error));
      }
    }
    this.schedulePoll();
  }

  private converge(
    slot: Slot,
    doc?: ProcessorControlState,
    now?: number,
    readAt?: number,
    failFast = false,
  ): Promise<void> {
    return this.convergeNow(slot, doc, now ?? this.clock.now(), readAt ?? slot.changes, failFast);
  }

  private async convergeNow(
    slot: Slot,
    doc: ProcessorControlState | undefined,
    now: number,
    readAt: number,
    failFast = false,
  ): Promise<void> {
    if (this.detached || this.slots.get(slot.processor) !== slot) {
      return; // detached: the consumer is its owner's to stop, never to start again
    }
    if (slot.changes !== readAt) {
      return; // read before a change made here: it would undo it
    }
    slot.changes += 1;
    let operation = doc?.operation;
    const held = slot.held;
    if (held !== undefined) {
      if (operation === undefined || operation.id !== held.id) {
        slot.held = undefined; // released (another instance's finish) or taken over after it expired
        this.ended(slot, held.id, held.leaseMs);
      } else if (operation.leaseUntilMs <= now && slot.executing === undefined) {
        let expired = false;
        try {
          expired = await this.store.control.expire(slot.processor, held.id, now);
        } catch (error) {
          warn(`could not expire the lease of reset operation ${held.id}`, detail(error));
        }
        if (!expired) {
          return; // renewed meanwhile: next poll
        }
        warn(
          `the lease of reset operation ${held.id} on processor ${slot.processor} passed without a renewal: released it, consuming again`,
        );
        slot.held = undefined;
        this.ended(slot, held.id, held.leaseMs);
        operation = undefined;
      }
    }
    const foreign =
      operation !== undefined && operation.leaseUntilMs > now && operation.id !== slot.held?.id ? operation : undefined;
    const replay = doc?.replay ?? [];
    slot.replay = replay;
    slot.consumer.replay(replay);
    const paused = doc?.paused ?? false;
    if (paused !== slot.paused) {
      if (paused) {
        slot.consumer.pause();
      } else {
        slot.consumer.resume();
      }
      slot.paused = paused;
      info(`processor ${slot.processor} ${paused ? 'paused' : 'resumed'} (processor_control)`);
    }
    const announced = slot.consumer.operationId;
    slot.foreignId = foreign?.id;
    slot.consumer.operationId = slot.held?.id ?? foreign?.id;
    const run = slot.held === undefined && foreign === undefined;
    if (run && !slot.running) {
      try {
        await this.ensureRunning(slot);
      } catch (error) {
        if (failFast) {
          throw error;
        }
        warn(`could not start processor ${slot.processor}, retrying at the next poll`, detail(error));
      }
    } else if (!run && slot.running) {
      info(`processor ${slot.processor} stops: reset operation ${foreign?.id} holds its lock`);
      await this.stopConsumer(slot);
    } else if (!run && foreign !== undefined && announced !== foreign.id) {
      info(`processor ${slot.processor} stays stopped: reset operation ${foreign.id} holds its lock`);
    }
  }

  /** Starts (or rebuilds, after a terminal stop) the slot's consumer as the slot's state says. */
  private async ensureRunning(slot: Slot): Promise<void> {
    if (slot.running) {
      return;
    }
    if (slot.terminal) {
      // A stopped consumer whose handler or reader ignored its abort is still running: never
      // start a second reader beside it; a later poll starts one once it has ended.
      if (!slot.consumer.stopped) {
        return;
      }
      slot.consumer = this.buildConsumer(slot.processor);
      slot.terminal = false;
      this.listen(slot);
    }
    const consumer = slot.consumer;
    consumer.replay(slot.replay);
    if (slot.paused) {
      consumer.pause();
    }
    consumer.operationId = slot.held?.id ?? slot.foreignId;
    slot.running = true;
    try {
      await consumer.start();
    } catch (error) {
      slot.running = false;
      throw error;
    }
  }

  /**
   * Stops the slot's consumer for good within the prepare bound (from `arrivedAtMs` when given):
   * `EventConsumer.stop()` is terminal, so a restart rebuilds one once the old one ended. True
   * when nothing of it runs any more; false when a handler or reader still runs, left behind
   * already told to stop.
   */
  private async stopConsumer(slot: Slot, arrivedAtMs?: number): Promise<boolean> {
    slot.running = false;
    slot.terminal = true;
    try {
      return await slot.consumer.stopWithin(RESET_PREPARE_BOUND_MS, arrivedAtMs);
    } catch (error) {
      warn(`stopping the event processor ${slot.processor} failed`, detail(error));
      return false;
    }
  }

  /** Removes the replay ranges this instance's subscription is past the end of from the document. */
  private async removePassed(slot: Slot, now: number): Promise<void> {
    for (const range of [...slot.consumer.passedRanges()]) {
      let removed = false;
      try {
        removed = await this.store.control.removeRange(slot.processor, range, now);
      } catch (error) {
        warn(`could not remove the replay range of processor ${slot.processor}`, detail(error));
      }
      if (removed) {
        info(
          `processor ${slot.processor} replayed segment ${range.segment} of ${range.source} up to position ${range.until}`,
        );
      }
      const left = slot.consumer.replayRanges().filter((other) => !sameRange(other, range));
      slot.replay = left;
      slot.consumer.replay(left);
    }
  }

  // --- finished operations ---

  /** Remembers that `op` ended on `slot` (see the module comment). */
  private ended(slot: Slot, op: string, leaseMs: number): void {
    const now = this.clock.now();
    for (const [key, expiry] of slot.finished) {
      if (expiry <= now) {
        slot.finished.delete(key);
      }
    }
    const kept = Math.min(Math.max(FINISHED_KEPT_MS, leaseMs * 2), FINISHED_KEPT_MAX_MS);
    slot.finished.set(op, now + kept);
  }

  private hasEnded(slot: Slot, op: string): boolean {
    const expiry = slot.finished.get(op);
    return expiry !== undefined && expiry > this.clock.now();
  }

  // --- replies ---

  private ok(request: ControlRequest, detail: string): ControlReply {
    return ControlReply.create({
      controlId: request.controlId,
      result: { $case: 'ok', ok: { detail: cut(detail) } },
    });
  }

  private refused(request: ControlRequest, code: ControlRefusal, message: string): ControlReply {
    return ControlReply.create({
      controlId: request.controlId,
      result: { $case: 'refused', refused: { code, message: cut(message) } },
    });
  }

  private failed(request: ControlRequest, error: unknown): ControlReply {
    return this.refused(request, ControlRefusal.CONTROL_REFUSAL_FAILED, errorText(error));
  }
}

/** The dead-letter requests that change letters: refused while a reset of the processor executes here. */
const LETTER_CHANGES = new Set<string>(['deadLetterRetry', 'deadLetterRetryAll', 'deadLetterDiscard']);

/** The lower-case name of a request's action, for the log. */
function actionOf(request: ControlRequest): string {
  return request.action?.$case ?? 'none';
}

/** A reply as one log line. */
function describe(reply: ControlReply): string {
  const result = reply.result;
  switch (result?.$case) {
    case 'ok':
      return `ok (${result.ok.detail})`;
    case 'refused':
      return `refused ${ControlRefusal[result.refused.code] ?? String(result.refused.code)}: ${result.refused.message}`;
    case 'reset':
      return `reset (${result.reset.ranges.length} ranges, ${result.reset.markersDeleted} markers deleted, ${result.reset.resetHandlers} reset handlers)`;
    default:
      return result?.$case ?? 'no result';
  }
}

function isRefused(reply: ControlReply): reply is ControlReply & {
  result: { $case: 'refused'; refused: { code: ControlRefusal; message: string } };
} {
  return reply.result?.$case === 'refused';
}

function refusalMessage(reply: ControlReply): string {
  return reply.result?.$case === 'refused' ? reply.result.refused.message : '';
}

function withRefusalMessage(reply: ControlReply, message: string): ControlReply {
  if (reply.result?.$case !== 'refused') {
    return reply;
  }
  return ControlReply.create({
    controlId: reply.controlId,
    result: {
      $case: 'refused',
      refused: { code: reply.result.refused.code, message },
    },
  });
}

/** Whether two ranges name the same source, segment, start and until. */
function sameRange(left: ReplayRange, right: ReplayRange): boolean {
  return (
    left.source === right.source &&
    left.segment === right.segment &&
    left.start === right.start &&
    left.until === right.until
  );
}

/** A reset handler's name in a failure message. */
function handlerLabel(handler: ResetHandler): string {
  const name = (handler as { name?: string }).name?.trim();
  return name === undefined || name === '' ? '<anonymous>' : name;
}

/** An error's text for a warning or a refusal, never a payload or a stack. */
function errorText(error: unknown): string {
  if (error instanceof Error) {
    return `${error.name}: ${error.message}`;
  }
  return String(error);
}

function detail(error: unknown): string {
  return errorText(error);
}

/** One action log line, at INFO. */
function info(message: string): void {
  console.error(`[snodra-control] ${message}`);
}

/** One warning of the plane, under the `SNODRA_CONTROL` code. */
function warn(message: string, detailText?: string): void {
  process.emitWarning(message, { code: 'SNODRA_CONTROL', ...(detailText === undefined ? {} : { detail: detailText }) });
}

const encoder = new TextEncoder();

/** `text` cut to at most `maxBytes` UTF-8 bytes, at a code point boundary. */
function cut(text: string, maxBytes: number = MAX_CONTROL_TEXT_BYTES): string {
  const bytes = encoder.encode(text);
  if (bytes.length <= maxBytes) {
    return text;
  }
  let end = maxBytes;
  while (end > 0 && (bytes[end] ?? 0) >= 0x80 && (bytes[end] ?? 0) < 0xc0) {
    end -= 1; // a continuation byte: do not split the code point before it
  }
  return new TextDecoder('utf-8').decode(bytes.subarray(0, end));
}
