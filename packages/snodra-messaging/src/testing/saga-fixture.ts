/**
 * The saga fixture: drives one saga definition with events, failed commands and time, in memory,
 * step by step (given/when/then), without a hub, a consumer, a relay, a scheduler or a timer.
 *
 * It runs the production saga stage an app would run (`sagaFixtureStage`: the same routing,
 * association lookup, exactly-once markers, version checks, state encoding and deadline firing)
 * over a `MemoryStore`, with `sagasMaxAttempts: 1`. Every step is asynchronous and must be awaited;
 * a step called while another has not settled is refused, so a forgotten `await` fails the next
 * step instead of passing silently. A step fails with an `Error` naming the saga when the saga
 * does (a handler threw, or its state does not round-trip through the shape); an expectation
 * fails with an `AssertionError` saying what was expected and what was found.
 *
 * Kotlin `SagaTestFixture` is the reference; Go `snodratest.SagaFixture` matches it.
 */

import { AssertionError } from 'node:assert';
import { randomUUID } from 'node:crypto';
import { sagaFixtureStage } from '../app.js';
import { EVENT_HEADERS } from '../eventstore.js';
import { MemoryEventStore } from '../eventstore-memory.js';
import type { Clock } from '../internal/clock.js';
import type { SagaEventContext, SagaStage } from '../internal/saga-stage.js';
import { PAYLOAD_VERSION_HEADER } from '../internal/versions.js';
import { definitionOfValue, encodeMessageValue, type MessageDefinition } from '../message.js';
import {
  SAGA_COMMAND_FAILED_TYPE,
  SagaCommandFailed,
  type SagaCommandFailedReason,
  type SagaDefinition,
} from '../saga.js';
import { canonicalJson, type Json } from '../schema.js';
import type { DeadlineDocument, SagaDispatchDocument } from '../store.js';
import { MemoryStore, memorySagaRecords } from '../store-memory.js';

/** The fixture's time unless `options.now` says otherwise: 2026-01-01T00:00:00.000Z. */
export const SAGA_FIXTURE_DEFAULT_TIME: Date = new Date(Date.UTC(2026, 0, 1));

/** At most this many deadlines fire in one `whenTimeElapses` (Kotlin `MAX_DEADLINES_PER_STEP`). */
const MAX_DEADLINES_PER_STEP = 10_000;

const decoder = new TextDecoder();

let eventStore: MemoryEventStore | undefined;

/** The event store the fixture's app is built with; nothing appends to it, so every fixture shares one. */
function fixtureEventStore(): MemoryEventStore {
  eventStore ??= new MemoryEventStore();
  return eventStore;
}

/** One saga definition driven in memory; every method is a step to await. */
// biome-ignore lint/correctness/noUnusedVariables: D-33h types the fixture by its definition's state.
export interface SagaFixture<State> {
  /** Delivers `events` to the saga without observing what they cause: the expectations start after them. */
  givenEvents(...events: unknown[]): Promise<void>;
  /** Sets the fixture's clock to `now`; deadlines are scheduled against it. Ends the observed phase too. */
  givenCurrentTime(now: Date): Promise<void>;
  /** Delivers `event` (a value built by its message definition) with message `headers` to the saga. */
  whenEvent(event: unknown, headers?: Readonly<Record<string, string>>): Promise<void>;
  /**
   * Tells the saga that `command`, which it sent, failed with `reason`, as the dispatch relay does: the
   * `snodra.SagaCommandFailed` notice `failed:<entryId>` of the last recorded command of that type and payload.
   * Refuses a command no saga sent.
   */
  whenCommandFailed(command: unknown, reason: SagaCommandFailedReason, message?: string): Promise<void>;
  /** Advances the clock by `ms`, firing each deadline that falls due on the way at its own due time, in due order. */
  whenTimeElapses(ms: number): Promise<void>;
  /** The number of live (not ended) instances. */
  expectActiveSagas(count: number): Promise<void>;
  /** Some live instance is associated with `key = value`. */
  expectAssociation(key: string, value: string): Promise<void>;
  /** Exactly these commands were sent since the last `given…` step, in order (by type and canonical JSON). */
  expectDispatchedCommands(...commands: unknown[]): Promise<void>;
  /** Exactly these events were published since the last `given…` step, in order (by type and canonical JSON). */
  expectPublishedEvents(...events: unknown[]): Promise<void>;
  /** A deadline `name` is scheduled at exactly `at`. */
  expectScheduledDeadline(name: string, at: Date): Promise<void>;
  /** No deadline is scheduled any more (every one fired or was cancelled). */
  expectNoScheduledDeadlines(): Promise<void>;
  /** The saga ended: it started at least one instance and none is live. */
  expectSagaEnded(): Promise<void>;
}

/**
 * A fixture of `definition`, checked as `app.saga` checks it (`SagaError`). `options.now` is the
 * clock's start (`SAGA_FIXTURE_DEFAULT_TIME` by default).
 */
export function sagaFixture<State>(
  definition: SagaDefinition<State>,
  options: { readonly now?: Date } = {},
): SagaFixture<State> {
  const now = timeOf(options.now ?? SAGA_FIXTURE_DEFAULT_TIME, 'options.now');
  return new Fixture<State>(definition as SagaDefinition<unknown>, now);
}

/** The fixture's clock: the steps move it; nothing may schedule a timer on it. */
class FixtureClock implements Clock {
  constructor(public current: number) {}

  now(): number {
    return this.current;
  }

  setTimeout(): never {
    throw new Error('the saga fixture runs no timer');
  }

  clearTimeout(): void {}
}

class Fixture<State> implements SagaFixture<State> {
  private readonly name: string;
  private readonly clock: FixtureClock;
  private readonly store: MemoryStore<unknown>;
  private readonly stage: SagaStage;
  private readonly signal = new AbortController().signal;
  /** Where the observed dispatch entries start: the end of the given phase. */
  private observedFrom = 0;
  /** The step running now, until its promise settles. */
  private running: string | undefined;

  constructor(definition: SagaDefinition<unknown>, now: number) {
    this.clock = new FixtureClock(now);
    this.store = new MemoryStore({ clock: () => this.clock.now() });
    this.stage = sagaFixtureStage(definition, { store: this.store, eventStore: fixtureEventStore() }, this.clock);
    this.name = definition.name;
  }

  givenEvents(...events: unknown[]): Promise<void> {
    return this.step('givenEvents', async () => {
      for (const event of events) await this.deliver(event, {});
      this.observedFrom = this.records().dispatch().length;
    });
  }

  givenCurrentTime(now: Date): Promise<void> {
    return this.step('givenCurrentTime', async () => {
      this.clock.current = timeOf(now, 'givenCurrentTime');
      this.observedFrom = this.records().dispatch().length;
    });
  }

  whenEvent(event: unknown, headers: Readonly<Record<string, string>> = {}): Promise<void> {
    return this.step('whenEvent', () => this.deliver(event, headers));
  }

  whenCommandFailed(command: unknown, reason: SagaCommandFailedReason, message = ''): Promise<void> {
    return this.step('whenCommandFailed', async () => {
      const wanted = describeValue(command, 'whenCommandFailed');
      const commands = this.records()
        .dispatch()
        .filter((entry) => entry.kind === 'COMMAND');
      const sent = commands.findLast((entry) => describeEntry(entry) === wanted);
      if (sent === undefined) {
        throw new Error(
          `${this.name}: no saga sent ${wanted}, so it cannot have failed; the commands sent are ${show(commands.map(describeEntry))}`,
        );
      }
      const id = `failed:${sent.id}`;
      const notice = SagaCommandFailed({
        sagaId: sent.sagaId,
        commandType: sent.type,
        idempotencyKey: sent.id,
        reason,
        message,
      });
      const headers = {
        [EVENT_HEADERS.id]: id,
        [EVENT_HEADERS.type]: SAGA_COMMAND_FAILED_TYPE,
        [EVENT_HEADERS.correlationId]: sent.headers['correlation-id'] || sent.id,
        [PAYLOAD_VERSION_HEADER]: String(SagaCommandFailed.version),
      };
      await this.apply(SAGA_COMMAND_FAILED_TYPE, encodeMessageValue(SagaCommandFailed, notice), id, headers);
    });
  }

  whenTimeElapses(ms: number): Promise<void> {
    return this.step('whenTimeElapses', async () => {
      if (typeof ms !== 'number' || !Number.isFinite(ms) || ms < 0) {
        throw new RangeError(`time cannot elapse by ${String(ms)} ms: give a finite, non-negative duration`);
      }
      const target = this.clock.current + ms;
      let fired = 0;
      for (;;) {
        let next: DeadlineDocument | undefined;
        for (const deadline of this.records().scheduledDeadlines()) {
          if (deadline.dueAtMs <= target && (next === undefined || deadline.dueAtMs < next.dueAtMs)) next = deadline;
        }
        if (next === undefined) break;
        fired += 1;
        if (fired > MAX_DEADLINES_PER_STEP) {
          throw new Error(
            `${this.name}: more than ${MAX_DEADLINES_PER_STEP} deadlines fell due in one step: a deadline keeps rescheduling itself`,
          );
        }
        if (next.dueAtMs > this.clock.current) this.clock.current = next.dueAtMs;
        try {
          await this.stage.applyDeadline(next, this.signal);
        } catch (error) {
          throw new Error(`Saga ${this.name} failed firing its deadline '${next.name}': ${describeError(error)}`, {
            cause: error,
          });
        }
      }
      this.clock.current = target;
    });
  }

  expectActiveSagas(count: number): Promise<void> {
    return this.step('expectActiveSagas', async () => {
      const live = this.live().length;
      if (live !== count) this.fail(`expected ${count} active sagas but found ${live}`);
    });
  }

  expectAssociation(key: string, value: string): Promise<void> {
    return this.step('expectAssociation', async () => {
      const live = this.live();
      const found = live.some((saga) => saga.associations.some((a) => a.key === key && a.value === value));
      if (!found) {
        const shown = live.map((saga) => show(saga.associations.map((a) => `${a.key}=${a.value}`)));
        this.fail(`expected a live saga associated with ${key}=${value} but found ${show(shown)}`);
      }
    });
  }

  expectDispatchedCommands(...commands: unknown[]): Promise<void> {
    return this.step('expectDispatchedCommands', async () => this.expectDispatched('COMMAND', 'commands', commands));
  }

  expectPublishedEvents(...events: unknown[]): Promise<void> {
    return this.step('expectPublishedEvents', async () => this.expectDispatched('EVENT', 'events', events));
  }

  expectScheduledDeadline(name: string, at: Date): Promise<void> {
    return this.step('expectScheduledDeadline', async () => {
      const atMs = timeOf(at, 'expectScheduledDeadline');
      const scheduled = this.records().scheduledDeadlines();
      if (!scheduled.some((deadline) => deadline.name === name && deadline.dueAtMs === atMs)) {
        this.fail(
          `expected a deadline '${name}' at ${new Date(atMs).toISOString()} but found ${describeDeadlines(scheduled)}`,
        );
      }
    });
  }

  expectNoScheduledDeadlines(): Promise<void> {
    return this.step('expectNoScheduledDeadlines', async () => {
      const scheduled = this.records().scheduledDeadlines();
      if (scheduled.length > 0) this.fail(`expected no scheduled deadlines but found ${describeDeadlines(scheduled)}`);
    });
  }

  expectSagaEnded(): Promise<void> {
    return this.step('expectSagaEnded', async () => {
      const sagas = this.records().sagas();
      if (sagas.length === 0) this.fail('expected the saga to have ended but no instance was ever started');
      const live = sagas.filter((saga) => !saga.ended).length;
      if (live > 0) {
        this.fail(`expected the saga to have ended but ${live} of ${sagas.length} instances are not ended`);
      }
    });
  }

  /** Runs `body` as the only step in flight; a step called before the previous one settled is refused. */
  private step(name: string, body: () => Promise<void>): Promise<void> {
    const running = this.running;
    if (running !== undefined) {
      return Promise.reject(
        new Error(
          `${this.name}: ${name} was called while ${running} had not settled: await every step of the saga fixture`,
        ),
      );
    }
    this.running = name;
    return (async () => {
      try {
        // Nothing of a step runs synchronously in the call: a caller that goes on without awaiting
        // sees none of its effects, and its next step is refused.
        await undefined;
        await body();
      } finally {
        this.running = undefined;
      }
    })();
  }

  private async deliver(event: unknown, headers: Readonly<Record<string, string>>): Promise<void> {
    const definition = definitionOf(event, 'the saga fixture delivers');
    const id = randomUUID();
    await this.apply(definition.type, encodeMessageValue(definition, event), id, {
      ...headers,
      [PAYLOAD_VERSION_HEADER]: String(definition.version),
    });
  }

  /** Applies one event through the production stage; a parked event fails the step. */
  private async apply(
    type: string,
    payload: Uint8Array,
    eventId: string,
    headers: Readonly<Record<string, string>>,
  ): Promise<void> {
    const notice = type === SAGA_COMMAND_FAILED_TYPE;
    if (!notice && !this.stage.interested(type)) return;
    const context: SagaEventContext = {
      eventId,
      correlationId: headers[EVENT_HEADERS.correlationId] || eventId,
      headers,
      signal: this.signal,
    };
    try {
      if (notice) await this.stage.applyNotice(payload, context);
      else await this.stage.apply(type, payload, context);
    } catch (error) {
      throw new Error(`Saga ${this.name} failed handling ${type}: ${describeError(error)}`, { cause: error });
    }
    // The stage parks an event whose handler failed and moves on; a test must see that as a failure.
    const failures = await this.store.sagas.failures.list();
    for (const failure of failures) await this.store.sagas.failures.delete(failure.id);
    const failure = failures[0];
    if (failure !== undefined) {
      throw new Error(
        `Saga ${failure.sagaType} failed handling ${failure.eventType}: ${failure.error}. A step fails when a handler ` +
          'throws or when the saga state cannot be encoded through its shape and decoded again.',
      );
    }
  }

  private expectDispatched(kind: SagaDispatchDocument['kind'], label: string, expected: readonly unknown[]): void {
    const wanted = expected.map((value) => describeValue(value, `the expected ${label}`));
    const found = this.records()
      .dispatch()
      .slice(this.observedFrom)
      .filter((entry) => entry.kind === kind)
      .map(describeEntry);
    if (found.length === wanted.length && found.every((entry, index) => entry === wanted[index])) return;
    this.fail(
      wanted.length === 0
        ? `expected no ${label} but found ${show(found)}`
        : `expected ${label} ${show(wanted)} but found ${show(found)}`,
    );
  }

  private live() {
    return this.records()
      .sagas()
      .filter((saga) => !saga.ended);
  }

  private records() {
    return memorySagaRecords(this.store);
  }

  private fail(message: string): never {
    throw new AssertionError({ message: `${this.name}: ${message}` });
  }
}

function timeOf(value: Date, what: string): number {
  const ms = value instanceof Date ? value.getTime() : Number.NaN;
  if (!Number.isFinite(ms)) throw new RangeError(`${what} needs a valid Date`);
  return ms;
}

function definitionOf(value: unknown, what: string): MessageDefinition {
  const definition = definitionOfValue(value);
  if (definition === undefined) throw new TypeError(`${what} values built by their message definition`);
  return definition;
}

/** A message as the dispatch expectations compare it: its type and its canonical JSON. */
function describeValue(value: unknown, what: string): string {
  const definition = definitionOf(value, what);
  return describe(definition.type, decoder.decode(encodeMessageValue(definition, value)));
}

function describeEntry(entry: SagaDispatchDocument): string {
  return describe(entry.type, entry.payload);
}

function describe(type: string, payload: string): string {
  return `${type} ${canonicalJson(JSON.parse(payload) as Json)}`;
}

function show(values: readonly string[]): string {
  return `[${values.join(', ')}]`;
}

function describeDeadlines(deadlines: readonly DeadlineDocument[]): string {
  return deadlines.length === 0
    ? 'none'
    : show(deadlines.map((deadline) => `'${deadline.name}' at ${new Date(deadline.dueAtMs).toISOString()}`));
}

function describeError(error: unknown): string {
  return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}
