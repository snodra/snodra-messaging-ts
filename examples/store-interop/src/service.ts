/**
 * The probe: one `App` per store family on this library's public API, the four commands the
 * `stores` interop profile drives at level 2 and the three of its level-3 processor-control
 * surface, and the names a run shares with the driver.
 *
 * `kafka` and `rabbitmq` run the in-memory message store, and `postgres`, `mysql` and `mongo` run
 * the matching database add-on (each with Kafka as its event store). Every App registers the
 * service `store-interop` with the instance id `<language>-<family>` and the subscription
 * `<service>.interop-<family>`, so a process of another language that registers the same names
 * shares its Kafka consumer group or its RabbitMQ Streams single-active-consumer name.
 *
 * The families' dead-letter mode is the profile's: the RabbitMQ processor publishes what no
 * handler can take to `<source>.dlt` (and the probe watches that source), every other family parks
 * letters in its message store.
 */

import { randomUUID } from 'node:crypto';

import {
  App,
  type AppSettings,
  type DeadLetterMode,
  deadLetterSource,
  EVENT_HEADERS,
  type EventStore,
  type EventStoreSubscription,
  InvalidRequestError,
  MemoryStore,
  type MessageStore,
  type OutgoingEvent,
  type ResetContext,
  type t,
} from 'snodra-messaging';
import { kafka } from 'snodra-messaging-kafka';
import { mongo } from 'snodra-messaging-mongo';
import { rabbitmq } from 'snodra-messaging-rabbitmq';
import { sql } from 'snodra-messaging-sql';

import {
  Allow,
  AllowReply,
  ControlSet,
  ControlSetReply,
  EVENT_TYPE,
  OrderPlaced,
  Poison,
  PoisonReply,
  Publish,
  PublishRaw,
  PublishRawReply,
  PublishReply,
  SERVICE,
  State,
  StateReply,
  Who,
  WhoReply,
} from './messages.js';
import { Ledger, ObservedStore } from './state.js';

/** One store family: which add-ons a probe of the family runs, and whether the store is shared. */
export interface Family {
  readonly name: string;
  readonly messageStore: 'memory' | 'postgres' | 'mysql' | 'mongo';
  readonly eventStore: 'kafka' | 'rabbitmq-streams';
  readonly shared: boolean;
}

/** The families the profile runs. */
export const FAMILIES: Readonly<Record<string, Family>> = Object.freeze({
  kafka: { name: 'kafka', messageStore: 'memory', eventStore: 'kafka', shared: false },
  rabbitmq: { name: 'rabbitmq', messageStore: 'memory', eventStore: 'rabbitmq-streams', shared: false },
  postgres: { name: 'postgres', messageStore: 'postgres', eventStore: 'kafka', shared: true },
  mysql: { name: 'mysql', messageStore: 'mysql', eventStore: 'kafka', shared: true },
  mongo: { name: 'mongo', messageStore: 'mongo', eventStore: 'kafka', shared: true },
});

/** The order the families run in, and the default when `INTEROP_FAMILIES` is unset. */
export const FAMILY_ORDER: readonly string[] = Object.freeze(['kafka', 'rabbitmq', 'postgres', 'mysql', 'mongo']);

const RUN = /^[a-z0-9]+$/;
const LANGUAGE = /^[a-z][a-z0-9]*$/;

/** The one database both languages share for a run. */
export function databaseName(run: string): string {
  return `snodra_interop_${run}`;
}

/** The event store source (a Kafka topic, a RabbitMQ super stream) of one family. */
export function sourceName(run: string, family: string): string {
  return `snodra.interop.${run}.${family}`;
}

/** The hub instance id of one language in one family. */
export function instanceName(language: string, family: string): string {
  return `${language}-${family}`;
}

/** The processor (and so the subscription) of one family: both languages use it. */
export function processorName(family: string): string {
  return `interop-${family}`;
}

/** The event store subscription (`<service>.<processor>`) of one family. */
export function subscriptionName(family: string): string {
  return `${SERVICE}.${processorName(family)}`;
}

/**
 * The family's dead-letter mode: the RabbitMQ processor publishes what no handler can take to its
 * dead-letter source (the mode the harness proves end to end); every other family parks letters in
 * its message store.
 */
export function deadLetterModeOf(family: string): DeadLetterMode {
  return family === 'rabbitmq' ? 'event-store' : 'collection';
}

/** One event the probe's dead-letter subscription received: mode `event-store` publishes there. */
export interface DltEvent {
  readonly id: string;
  readonly type: string;
  readonly key: string | null;
  readonly segment: string;
  readonly position: string;
  readonly headers: Readonly<Record<string, string>>;
  readonly payload: t.JsonValue;
}

/** The stage-1 processed-event marker the library records for an event. */
export function markerId(family: string, eventId: string): string {
  return `processor:${processorName(family)}:${eventId}`;
}

/** What the probe reads from the environment. */
export interface ProbeSettings {
  readonly language: string;
  readonly run: string;
  readonly hub: string;
  readonly families: readonly string[];
  readonly kafkaBootstrap: string;
  readonly rabbitmqHost: string;
  readonly rabbitmqPort: number;
  readonly rabbitmqUsername: string;
  readonly rabbitmqPassword: string;
  readonly postgresUrl: string;
  readonly mysqlUrl: string;
  readonly mongoUri: string;
  readonly mongoDatabase: string;
  readonly sqlDatabase: string;
  /** How often the app reports its instance status (the level-1 `InstanceStatus`). */
  readonly statusIntervalMs: number;
  /** How long the outbox relay waits between two claims. */
  readonly outboxPollIntervalMs: number;
}

/**
 * The settings of this process. `INTEROP_RUN`, `INTEROP_LANGUAGE` and the endpoints of the
 * families it runs are required; a blank value is not configured.
 *
 * @throws Error naming the variable when a value is missing, blank or malformed.
 */
export function settingsFromEnvironment(env: NodeJS.ProcessEnv = process.env): ProbeSettings {
  const get = (name: string, fallback = ''): string => {
    const value = (env[name] ?? '').trim();
    return value === '' ? fallback : value;
  };
  const run = get('INTEROP_RUN');
  if (run === '') {
    throw new Error('INTEROP_RUN is required (the unique token of the run)');
  }
  if (!RUN.test(run)) {
    throw new Error(`INTEROP_RUN ${JSON.stringify(run)} must be lowercase letters and digits only`);
  }
  const language = get('INTEROP_LANGUAGE');
  if (language === '') {
    throw new Error('INTEROP_LANGUAGE is required');
  }
  if (!LANGUAGE.test(language)) {
    throw new Error(
      `INTEROP_LANGUAGE ${JSON.stringify(language)} must be lowercase letters and digits, starting with a letter`,
    );
  }
  const families: string[] = [];
  for (const raw of get('INTEROP_FAMILIES', FAMILY_ORDER.join(',')).split(',')) {
    const name = raw.trim();
    if (name === '' || families.includes(name)) {
      continue;
    }
    if (!Object.hasOwn(FAMILIES, name)) {
      throw new Error(
        `INTEROP_FAMILIES names the unknown family ${JSON.stringify(name)} (the families are ${FAMILY_ORDER.join(', ')})`,
      );
    }
    families.push(name);
  }
  if (families.length === 0) {
    throw new Error('INTEROP_FAMILIES names no family');
  }
  const port = Number(get('INTEROP_RABBITMQ_PORT', '5552'));
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`INTEROP_RABBITMQ_PORT ${JSON.stringify(get('INTEROP_RABBITMQ_PORT'))} is not a port`);
  }
  const postgresUrl = get('INTEROP_POSTGRES_URL');
  const mysqlUrl = get('INTEROP_MYSQL_URL');
  const mongoUri = get('INTEROP_MONGO_URI');
  if (families.includes('postgres') && postgresUrl === '') {
    throw new Error('INTEROP_POSTGRES_URL is required');
  }
  if (families.includes('mysql') && mysqlUrl === '') {
    throw new Error('INTEROP_MYSQL_URL is required');
  }
  if (families.includes('mongo') && mongoUri === '') {
    throw new Error('INTEROP_MONGO_URI is required');
  }
  const sqlDatabase = databaseName(run);
  for (const [family, url] of [
    ['postgres', postgresUrl],
    ['mysql', mysqlUrl],
  ] as const) {
    if (families.includes(family) && databaseOf(url) !== sqlDatabase) {
      throw new Error(
        `the ${family} URL names ${JSON.stringify(databaseOf(url))}, not the run's database ${JSON.stringify(sqlDatabase)}`,
      );
    }
  }
  const statusIntervalMs = positive(
    get('SNODRA_SERVER_STATUS_INTERVAL_MS', '5000'),
    'SNODRA_SERVER_STATUS_INTERVAL_MS',
  );
  return {
    language,
    run,
    hub: get('INTEROP_HUB', 'hub:7000'),
    families,
    kafkaBootstrap: get('INTEROP_KAFKA_BOOTSTRAP', 'kafka:9092'),
    rabbitmqHost: get('INTEROP_RABBITMQ_HOST', 'rabbitmq'),
    rabbitmqPort: port,
    rabbitmqUsername: get('INTEROP_RABBITMQ_USERNAME', 'guest'),
    rabbitmqPassword: get('INTEROP_RABBITMQ_PASSWORD', 'guest'),
    postgresUrl,
    mysqlUrl,
    mongoUri,
    mongoDatabase: get('INTEROP_MONGO_DATABASE', databaseName(run)),
    sqlDatabase,
    statusIntervalMs,
    outboxPollIntervalMs: 100,
  };
}

/** The database a URL names: its path without the leading slash. */
function databaseOf(url: string): string {
  try {
    return new URL(url).pathname.replace(/^\//, '');
  } catch {
    return '';
  }
}

/** A positive integer from the environment, or an error naming the variable. */
function positive(raw: string, name: string): number {
  const value = Number(raw);
  if (!Number.isInteger(value) || value < 1) {
    throw new Error(`${name} ${JSON.stringify(raw)} must be a positive number of milliseconds`);
  }
  return value;
}

/** What a probe builds its stores with; a test supplies the in-memory pair. */
export interface Stores {
  readonly store: MessageStore;
  readonly eventStore: EventStore;
  /** The database the driver checks, or null for the in-memory families. */
  readonly database: string | null;
}

/** The family's message store and event store, and the database the driver checks. */
export function buildStores(settings: ProbeSettings, family: Family): Stores {
  let store: MessageStore;
  let database: string | null = null;
  switch (family.messageStore) {
    case 'memory':
      store = new MemoryStore();
      break;
    case 'postgres':
      database = settings.sqlDatabase;
      store = sql({ url: settings.postgresUrl, driver: 'postgres' });
      break;
    case 'mysql':
      database = settings.sqlDatabase;
      store = sql({ url: settings.mysqlUrl, driver: 'mysql' });
      break;
    case 'mongo':
      database = settings.mongoDatabase;
      store = mongo({ uri: settings.mongoUri, database });
      break;
  }
  const eventStore =
    family.eventStore === 'kafka'
      ? kafka({ bootstrapServers: settings.kafkaBootstrap })
      : rabbitmq({
          hosts: [settings.rabbitmqHost],
          port: settings.rabbitmqPort,
          username: settings.rabbitmqUsername,
          password: settings.rabbitmqPassword,
        });
  return { store, eventStore, database };
}

/** What one probe is built with; the defaults are the real add-ons and a real hub. */
export interface ProbeOptions {
  /** The stores to run on; `buildStores` by default. A test supplies the in-memory pair. */
  readonly stores?: (settings: ProbeSettings, family: Family) => Stores;
  /** Whether the app dials the hub; true by default, false for a hubless test. */
  readonly hubEnabled?: boolean;
}

/** One family's app in this process, its stores and the ledger of what its consumer did. */
export class Probe {
  readonly family: Family;
  readonly ledger: Ledger;
  readonly store: ObservedStore<unknown>;
  readonly eventStore: EventStore;
  readonly database: string | null;
  readonly app: App;
  readonly instance: string;
  readonly language: string;
  readonly source: string;
  /** What the family's reset handler saw: one entry per reset the app ran. */
  readonly resets: ResetContext[] = [];
  /** How many deliveries the replay-skipping handler counted (it never runs in a replay). */
  optedOut = 0;
  /** The poison ids the driver lets this process's handlers take. */
  readonly #allowed = new Set<string>();
  /** What the family's dead-letter subscription received (mode `event-store` only). */
  readonly #dlt: DltEvent[] = [];
  #dltSubscription: EventStoreSubscription | undefined;
  #seq = 0;

  constructor(settings: ProbeSettings, family: Family, options: ProbeOptions = {}) {
    this.family = family;
    const built = (options.stores ?? buildStores)(settings, family);
    this.ledger = new Ledger(processorName(family.name));
    this.store = new ObservedStore(built.store, this.ledger);
    this.eventStore = built.eventStore;
    this.database = built.database;
    this.instance = instanceName(settings.language, family.name);
    this.language = settings.language;
    this.source = sourceName(settings.run, family.name);
    const appSettings: AppSettings = {
      service: SERVICE,
      instance: this.instance,
      address: settings.hub,
      ...(options.hubEnabled === false ? { hubEnabled: false } : {}),
      eventsSource: this.source,
      deadLetterMode: deadLetterModeOf(family.name),
      outboxPollIntervalMs: settings.outboxPollIntervalMs,
      statusIntervalMs: settings.statusIntervalMs,
    };
    this.app = new App(appSettings, { store: this.store, eventStore: this.eventStore });
    this.#register(settings);
  }

  #register(settings: ProbeSettings): void {
    this.app.commandHandler(Who, WhoReply, () => {
      return WhoReply({ instance: this.instance, language: settings.language, family: this.family.name });
    });

    this.app.commandHandler(Publish, PublishReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.publisher === '') {
        throw new InvalidRequestError('publisher is required');
      }
      if (command.count < 1) {
        throw new InvalidRequestError('count must be positive');
      }
      if (command.keys.length === 0) {
        throw new InvalidRequestError('at least one key is required');
      }
      const ids: string[] = [];
      for (let index = 0; index < command.count; index += 1) {
        const key = command.keys[index % command.keys.length] as string;
        const id = this.#newId(settings, command.publisher);
        this.#seq += 1;
        const seq = this.#seq;
        const payload = Buffer.from(
          JSON.stringify(
            OrderPlaced({
              id,
              run: settings.run,
              publisher: command.publisher,
              family: this.family.name,
              key,
              seq,
            }),
          ),
          'utf8',
        );
        await this.store.outbox.appendNow({
          id,
          type: EVENT_TYPE,
          key,
          headers: { correlationId: id, userId: '', 'snodra-schema-version': '1' },
          payload,
          createdAtMs: Date.now(),
          seq,
          attempts: 0,
        });
        ids.push(id);
      }
      return PublishReply({ instance: this.instance, ids });
    });

    this.app.commandHandler(PublishRaw, PublishRawReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.ids.length === 0) {
        throw new InvalidRequestError('at least one id is required');
      }
      if (command.keys.length === 0) {
        throw new InvalidRequestError('at least one key is required');
      }
      const published: string[] = [];
      for (let index = 0; index < command.ids.length; index += 1) {
        const id = command.ids[index] as string;
        if (id === '') {
          throw new InvalidRequestError('an event id must not be empty');
        }
        const key = command.keys[index % command.keys.length] as string;
        const event: OutgoingEvent = {
          source: sourceName(settings.run, this.family.name),
          id,
          type: EVENT_TYPE,
          key,
          headers: {
            type: EVENT_TYPE,
            id,
            correlationId: id,
            timestamp: new Date().toISOString(),
            source: SERVICE,
            userId: '',
            'snodra-schema-version': '1',
          },
          payload: Buffer.from(
            JSON.stringify(
              OrderPlaced({
                id,
                run: settings.run,
                publisher: command.publisher,
                family: this.family.name,
                key,
                seq: index + 1,
              }),
            ),
            'utf8',
          ),
        };
        await this.eventStore.publish(event);
        published.push(id);
      }
      return PublishRawReply({ instance: this.instance, published });
    });

    this.app.commandHandler(Poison, PoisonReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.id === '') {
        throw new InvalidRequestError('id is required');
      }
      if (command.key === '') {
        throw new InvalidRequestError('key is required');
      }
      await this.eventStore.publish({
        source: this.source,
        id: command.id,
        type: EVENT_TYPE,
        key: command.key,
        headers: {
          type: EVENT_TYPE,
          id: command.id,
          correlationId: command.id,
          timestamp: new Date().toISOString(),
          source: SERVICE,
          userId: '',
          'snodra-schema-version': '1',
        },
        payload: Buffer.from(
          JSON.stringify(
            OrderPlaced({
              id: command.id,
              run: settings.run,
              publisher: command.publisher,
              family: this.family.name,
              key: command.key,
              seq: 1,
              poison: true,
            }),
          ),
          'utf8',
        ),
      });
      return PoisonReply({ instance: this.instance, published: command.id });
    });

    this.app.commandHandler(Allow, AllowReply, (command) => {
      this.#check(settings, command.family, command.run);
      for (const id of command.ids) {
        this.#allowed.add(id);
      }
      return AllowReply({ instance: this.instance, allowed: this.#allowed.size });
    });

    this.app.commandHandler(ControlSet, ControlSetReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.by === '') {
        throw new InvalidRequestError('by is required');
      }
      const processor = processorName(this.family.name);
      await this.store.control.setPaused(processor, command.paused, command.by, Date.now());
      const state = await this.store.control.get(processor);
      return ControlSetReply({
        instance: this.instance,
        paused: state.paused,
        pausedBy: state.pausedBy ?? null,
      });
    });

    this.app.commandHandler(State, StateReply, async (command) => {
      const { deliveries, handled, duplicates } = this.ledger.snapshot();
      const markers: Record<string, boolean> = {};
      for (const id of command.markers ?? []) {
        markers[id] = await this.store.processed.exists(markerId(this.family.name, id));
      }
      const processor = processorName(this.family.name);
      const control = await this.store.control.get(processor);
      const letters = await this.store.deadLetters.list(processor, 100);
      const deadLetterTotal = await this.store.deadLetters.count(processor);
      const dlt = [...this.#dlt];
      return StateReply({
        instance: this.instance,
        language: settings.language,
        family: this.family.name,
        run: settings.run,
        store: this.store.name,
        eventStore: this.eventStore.name,
        source: this.source,
        database: this.database,
        subscription: subscriptionName(this.family.name),
        outboxPending: await this.store.outbox.pending(),
        handled,
        duplicates,
        optedOut: this.optedOut,
        paused: control.paused,
        pausedBy: control.pausedBy ?? null,
        operationId: control.operation?.id ?? null,
        replay: control.replay.map((range) => ({ segment: range.segment, from: range.start, until: range.until })),
        deadLetters: letters.map((letter) => ({
          id: letter.id,
          reason: letter.reason,
          eventId: letter.eventId ?? null,
          attempts: letter.attempts,
        })),
        deadLetterTotal,
        dlt: dlt.map((event) => ({
          id: event.id,
          type: event.type,
          key: event.key,
          segment: event.segment,
          position: event.position,
          headers: { ...event.headers },
          payload: event.payload,
        })),
        dltTotal: dlt.length,
        deliveries: deliveries.map((delivery) => ({
          id: delivery.id,
          segment: delivery.segment,
          position: delivery.position,
          outcome: delivery.outcome,
          publisher: delivery.publisher,
          key: delivery.key,
        })),
        markers,
      });
    });

    this.app.eventHandler(
      OrderPlaced,
      (event) => {
        if (event.poison === true && !this.#allowed.has(event.id)) {
          throw new Error(`the poison event ${event.id} is not allowed yet`);
        }
        this.ledger.observeHandled(event);
      },
      { processor: processorName(this.family.name) },
    );

    // The same type's second handler, which a reset's replay does not run again: the count is how
    // the driver tells a replay from a live delivery.
    this.app.eventHandler(
      OrderPlaced,
      (event) => {
        if (event.poison === true && !this.#allowed.has(event.id)) {
          throw new Error(`the poison event ${event.id} is not allowed yet`);
        }
        this.optedOut += 1;
      },
      { processor: processorName(this.family.name), replay: false },
    );

    this.app.resetHandler(
      (reset) => {
        this.resets.push(reset);
        console.log(
          `the ${this.family.name} probe ran its reset handler (processor ${reset.processor}, operation ${reset.operationId}, ${reset.ranges.length} ranges)`,
        );
      },
      { processor: processorName(this.family.name) },
    );
  }

  #check(settings: ProbeSettings, family: string, run: string): void {
    if (family !== '' && family !== this.family.name) {
      throw new InvalidRequestError(`this instance is the ${this.family.name} family, not ${family}`);
    }
    if (run !== '' && run !== settings.run) {
      throw new InvalidRequestError(`this instance belongs to run ${settings.run}, not ${run}`);
    }
  }

  #newId(settings: ProbeSettings, publisher: string): string {
    return `${settings.run}-${publisher}-${this.family.name}-${randomUUID().replaceAll('-', '')}`;
  }

  /** Starts the app: the hub stream, the relay and the consumer. */
  async start(): Promise<void> {
    await this.app.start();
    await this.#startDlt();
  }

  /**
   * Subscribes to the family's dead-letter source when its processor uses the event-store mode:
   * the subscription receives what the processor published there, the six `snodra-dlt-*` headers
   * included, for the driver to assert.
   */
  async #startDlt(): Promise<void> {
    if (deadLetterModeOf(this.family.name) !== 'event-store') {
      return;
    }
    const subscription = await this.eventStore.subscribe({
      name: `${SERVICE}.${processorName(this.family.name)}-dlt-${this.language}`,
      source: deadLetterSource(this.source),
    });
    this.#dltSubscription = subscription;
    void this.#watchDlt(subscription);
  }

  async #watchDlt(subscription: EventStoreSubscription): Promise<void> {
    for (;;) {
      let next: Awaited<ReturnType<EventStoreSubscription['next']>>;
      try {
        next = await subscription.next();
      } catch {
        return;
      }
      if (next.kind !== 'delivery') {
        continue;
      }
      this.#dlt.push({
        id: next.headers[EVENT_HEADERS.id] ?? '',
        type: next.headers[EVENT_HEADERS.type] ?? '',
        key: next.key ?? null,
        segment: next.segment,
        position: next.position,
        headers: { ...next.headers },
        payload: jsonValue(next.payload),
      });
      try {
        await subscription.ack(next.segment, next.position);
      } catch {
        // The subscription is closing; what was not acknowledged comes again.
        return;
      }
    }
  }

  /** Ends the dead-letter subscription before the event store closes. */
  async #stopDlt(): Promise<void> {
    const subscription = this.#dltSubscription;
    if (subscription === undefined) {
      return;
    }
    this.#dltSubscription = undefined;
    await subscription.close().catch(() => undefined);
  }

  /** Stops the app, then releases the add-ons' own clients. */
  async stop(): Promise<void> {
    await this.#stopDlt();
    try {
      await this.app.stop();
    } finally {
      await closeOwned(this.eventStore);
      await closeOwned(this.store.inner);
    }
  }
}

/** The JSON value of a record's payload, or null when it is not JSON. */
function jsonValue(payload: Uint8Array): t.JsonValue {
  try {
    return JSON.parse(new TextDecoder().decode(payload)) as t.JsonValue;
  } catch {
    return null;
  }
}

/** The probe of every family the settings name, in the profile's order. */
export function buildProbes(settings: ProbeSettings, options: ProbeOptions = {}): Probe[] {
  const probes: Probe[] = [];
  for (const name of FAMILY_ORDER) {
    if (!settings.families.includes(name)) {
      continue;
    }
    probes.push(new Probe(settings, FAMILIES[name] as Family, options));
  }
  return probes;
}

/** Calls an add-on's own `close`, when it has one (it is not part of the ports). */
async function closeOwned(owned: unknown): Promise<void> {
  if (owned === null || typeof owned !== 'object') {
    return;
  }
  const close = (owned as { close?: unknown }).close;
  if (typeof close === 'function') {
    await (close as () => Promise<void>).call(owned);
  }
}
