/**
 * The probe: one `App` per store family on this library's public API, the four commands the
 * `stores` interop profile drives at level 2, the three of its level-3 processor-control surface,
 * the shared saga and the eight commands of its level-4 saga surface, and the names a run shares
 * with the driver.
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
 *
 * Every App registers the saga `interop-saga` (in the `default` processor) with the state fields
 * and the association the Go and Python probes register, so an instance one language starts on a
 * shared store is continued by another. A raw subscription to the family source counts any
 * `snodra.SagaCommandFailed` record: the failure notice is local, so it must stay at zero.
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
  HandlerError,
  MemoryStore,
  type MessageStore,
  type OutgoingEvent,
  type ResetContext,
  SAGA_COMMAND_FAILED_TYPE,
  SagaCommandFailed,
  type SagaCommandFailedValue,
  type SagaContext,
  type SagaDefinition,
  saga,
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
  InteropSagaState,
  type InteropSagaStateValue,
  initialSagaState,
  OrderPlaced,
  Poison,
  PoisonReply,
  Publish,
  PublishRaw,
  PublishRawReply,
  PublishReply,
  SAGA_ADVANCED_TYPE,
  SAGA_ASSOCIATION_KEY,
  SAGA_DEADLINE_DEFAULT_MS,
  SAGA_DEADLINE_NAME,
  SAGA_FAIL_TYPE,
  SAGA_STARTED_TYPE,
  SAGA_TYPE,
  SagaAdvanced,
  SagaDeadlinePayload,
  SagaDispatch,
  SagaDispatchReply,
  SagaFail,
  SagaFailReply,
  SagaLease,
  SagaLeaseReply,
  SagaNotice,
  SagaNoticeReply,
  SagaPublish,
  SagaPublishReply,
  SagaRelease,
  SagaReleaseReply,
  SagaSlow,
  SagaSlowReply,
  SagaSlowStarted,
  SagaSlowStartedReply,
  SagaStarted,
  SagaState,
  SagaStateReply,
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

/** The raw subscription that counts a published `snodra.SagaCommandFailed` on the family source. */
export function noticeWatchName(family: string, language: string): string {
  return `${SERVICE}.${processorName(family)}-notice-${language}`;
}

/** How long a witness claim of `SagaRelease` holds the lease before it is released again. */
const WITNESS_LEASE_MS = 5000;

/**
 * A refusal answered with `INVALID_REQUEST`, as the Go and Python probes' refusals are: a handler
 * declares its code through `HandlerError` (any other thrown error answers `HANDLER_ERROR`).
 */
function invalid(message: string): HandlerError {
  return new HandlerError(message, { code: 'INVALID_REQUEST' });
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
      store = sql({ url: settings.postgresUrl, dialect: 'postgresql' });
      break;
    case 'mysql':
      database = settings.sqlDatabase;
      store = sql({ url: settings.mysqlUrl, dialect: 'mysql' });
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
  /** Saga timing overrides (poll intervals, leases); the library's defaults otherwise. A test shortens them. */
  readonly sagaSettings?: Pick<AppSettings, 'sagasRelayPollInterval' | 'deadlinesPollInterval'>;
  /**
   * Registers more handlers on the app before it starts: a hubless test answers the slow command's
   * `store.runner.SlowStarted` send here, which the driver answers in a run.
   */
  readonly register?: (app: App) => void;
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
  /** How many times the ordinary `SagaCommandFailed` handler ran, per saga id. */
  readonly #notices = new Map<string, number>();
  /** How many `snodra.SagaCommandFailed` records the raw family-source subscription saw, per saga id. */
  readonly #noticeWatch = new Map<string, number>();
  #noticeSubscription: EventStoreSubscription | undefined;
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
      serviceName: SERVICE,
      instanceId: this.instance,
      hubAddress: settings.hub,
      ...(options.hubEnabled === false ? { hubEnabled: false } : {}),
      eventsSource: this.source,
      deadLetterMode: deadLetterModeOf(family.name),
      outboxPollInterval: settings.outboxPollIntervalMs,
      statusInterval: settings.statusIntervalMs,
      ...options.sagaSettings,
    };
    this.app = new App(appSettings, { store: this.store, eventStore: this.eventStore });
    this.#register(settings);
    options.register?.(this.app);
  }

  #register(settings: ProbeSettings): void {
    this.app.commandHandler(Who, WhoReply, () => {
      return WhoReply({ instance: this.instance, language: settings.language, family: this.family.name });
    });

    this.app.commandHandler(Publish, PublishReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.publisher === '') {
        throw invalid('publisher is required');
      }
      if (command.count < 1) {
        throw invalid('count must be positive');
      }
      if (command.keys.length === 0) {
        throw invalid('at least one key is required');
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
        throw invalid('at least one id is required');
      }
      if (command.keys.length === 0) {
        throw invalid('at least one key is required');
      }
      const published: string[] = [];
      for (let index = 0; index < command.ids.length; index += 1) {
        const id = command.ids[index] as string;
        if (id === '') {
          throw invalid('an event id must not be empty');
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
        throw invalid('id is required');
      }
      if (command.key === '') {
        throw invalid('key is required');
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
        throw invalid('by is required');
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
      { processingGroup: processorName(this.family.name) },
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
      { processingGroup: processorName(this.family.name), replay: false },
    );

    this.app.resetHandler(
      (reset) => {
        this.resets.push(reset);
        console.log(
          `the ${this.family.name} probe ran its reset handler (processor ${reset.processor}, operation ${reset.operationId}, ${reset.ranges.length} ranges)`,
        );
      },
      { processingGroup: processorName(this.family.name) },
    );

    this.#registerSagas(settings);
  }

  #registerSagas(settings: ProbeSettings): void {
    this.app.saga(interopSaga(settings.language));

    // The ordinary handler of the local failure notice: the relay's instance dispatches it, never
    // the event store.
    this.app.eventHandler(SagaCommandFailed, (notice) => {
      this.#notices.set(notice.sagaId, (this.#notices.get(notice.sagaId) ?? 0) + 1);
      console.log(
        `the ${this.family.name} probe's ordinary notice handler ran (saga ${notice.sagaId}, reason ${notice.reason}, language ${this.language})`,
      );
    });

    this.app.commandHandler(SagaFail, SagaFailReply, () => {
      throw invalid('the saga fail command fails on purpose');
    });

    this.app.commandHandler(SagaSlow, SagaSlowReply, async (command) => {
      // The driver answers this send only after it probed the lease from the other language: the
      // command stays in flight, and the relay holds the saga's lease, until then.
      await this.app.commands.send(
        SagaSlowStarted({ sagaId: command.sagaId, orderId: command.orderId, language: this.language }),
        SagaSlowStartedReply,
      );
      return SagaSlowReply({});
    });

    this.app.commandHandler(SagaPublish, SagaPublishReply, async (command) => {
      this.#check(settings, command.family, command.run);
      if (command.id === '' || command.key === '' || command.orderId === '') {
        throw invalid('id, key and orderId are required');
      }
      let type: string;
      let payload: unknown;
      if (command.kind === 'started') {
        type = SAGA_STARTED_TYPE;
        const delay = command.deadlineDelayMs ?? 0;
        payload = SagaStarted({
          orderId: command.orderId,
          run: settings.run,
          family: this.family.name,
          mode: command.mode,
          ...(delay !== 0 ? { deadlineDelayMs: delay } : {}),
        });
      } else if (command.kind === 'advanced') {
        type = SAGA_ADVANCED_TYPE;
        payload = SagaAdvanced({
          orderId: command.orderId,
          run: settings.run,
          family: this.family.name,
          mode: command.mode,
        });
      } else {
        throw invalid('kind is started or advanced');
      }
      await this.eventStore.publish({
        source: this.source,
        id: command.id,
        type,
        key: command.key,
        headers: {
          [EVENT_HEADERS.type]: type,
          [EVENT_HEADERS.id]: command.id,
          [EVENT_HEADERS.correlationId]: command.id,
          [EVENT_HEADERS.timestamp]: new Date().toISOString(),
          [EVENT_HEADERS.source]: SERVICE,
          [EVENT_HEADERS.userId]: '',
        },
        payload: Buffer.from(JSON.stringify(payload), 'utf8'),
      });
      return SagaPublishReply({ instance: this.instance, published: command.id });
    });

    this.app.commandHandler(SagaState, SagaStateReply, async (request) => {
      this.#check(settings, request.family, request.run);
      if (request.type === '') {
        throw invalid('type is required');
      }
      const sagas = this.store.sagas.sagas;
      let found: Awaited<ReturnType<typeof sagas.findById>>;
      let live = 0;
      if ((request.sagaId ?? '') !== '') {
        found = await sagas.findById(request.sagaId as string);
        if (found !== undefined) {
          const first = found.associations[0];
          if (first !== undefined) {
            live = (await sagas.findLive(found.type, first.key, first.value)).length;
          } else if (!found.ended) {
            live = 1;
          }
        }
      } else {
        const instances = await sagas.findLive(request.type, request.key ?? '', request.value ?? '');
        live = instances.length;
        found = instances[0];
      }
      if (found === undefined) {
        return SagaStateReply({
          instance: this.instance,
          found: false,
          sagaId: null,
          type: null,
          state: null,
          version: 0,
          live,
          ended: false,
          associations: [],
        });
      }
      return SagaStateReply({
        instance: this.instance,
        found: true,
        sagaId: found.id,
        type: found.type,
        state: JSON.parse(found.state) as t.JsonValue,
        version: found.version,
        live,
        ended: found.ended,
        associations: found.associations.map((association) => ({ key: association.key, value: association.value })),
      });
    });

    this.app.commandHandler(SagaDispatch, SagaDispatchReply, async (request) => {
      this.#check(settings, request.family, request.run);
      if (request.sagaId === '') {
        throw invalid('sagaId is required');
      }
      const dispatch = this.store.sagas.dispatch;
      const entry = await dispatch.nextPending(request.sagaId);
      const pendingCount = await dispatch.pending();
      if (entry === undefined) {
        return SagaDispatchReply({
          instance: this.instance,
          pending: false,
          pendingCount,
          entryId: null,
          seq: 0,
          kind: null,
          type: null,
          attempts: 0,
        });
      }
      return SagaDispatchReply({
        instance: this.instance,
        pending: true,
        pendingCount,
        entryId: entry.id,
        seq: entry.seq,
        kind: entry.kind,
        type: entry.type,
        attempts: entry.attempts,
      });
    });

    this.app.commandHandler(SagaLease, SagaLeaseReply, async (request) => {
      this.#check(settings, request.family, request.run);
      if (request.sagaId === '' || request.owner === '' || request.untilMs <= 0) {
        throw invalid('sagaId, owner and untilMs are required');
      }
      const taken = await this.store.sagas.dispatch.claimLease(
        request.sagaId,
        request.owner,
        Date.now(),
        request.untilMs,
      );
      return SagaLeaseReply({ instance: this.instance, taken });
    });

    this.app.commandHandler(SagaRelease, SagaReleaseReply, async (request) => {
      this.#check(settings, request.family, request.run);
      if (request.sagaId === '' || request.owner === '') {
        throw invalid('sagaId and owner are required');
      }
      const dispatch = this.store.sagas.dispatch;
      await dispatch.releaseLease(request.sagaId, request.owner);
      // releaseLease has no result: claim with a witness, which succeeds only when the release
      // actually freed the lease, release the witness, and prove that release with a fresh claim.
      const witness = `${request.owner}-witness`;
      let now = Date.now();
      let released = await dispatch.claimLease(request.sagaId, witness, now, now + WITNESS_LEASE_MS);
      if (released) {
        await dispatch.releaseLease(request.sagaId, witness);
        const check = `${witness}-check`;
        now = Date.now();
        released = await dispatch.claimLease(request.sagaId, check, now, now + WITNESS_LEASE_MS);
        if (released) {
          await dispatch.releaseLease(request.sagaId, check);
        }
      }
      return SagaReleaseReply({ instance: this.instance, released });
    });

    this.app.commandHandler(SagaNotice, SagaNoticeReply, (request) => {
      this.#check(settings, request.family, request.run);
      return SagaNoticeReply({
        instance: this.instance,
        language: this.language,
        ordinary: this.#notices.get(request.sagaId) ?? 0,
        published: this.#noticeWatch.get(request.sagaId) ?? 0,
      });
    });
  }

  #check(settings: ProbeSettings, family: string, run: string): void {
    if (family !== '' && family !== this.family.name) {
      throw invalid(`this instance is the ${this.family.name} family, not ${family}`);
    }
    if (run !== '' && run !== settings.run) {
      throw invalid(`this instance belongs to run ${settings.run}, not ${run}`);
    }
  }

  #newId(settings: ProbeSettings, publisher: string): string {
    return `${settings.run}-${publisher}-${this.family.name}-${randomUUID().replaceAll('-', '')}`;
  }

  /** Starts the app (the hub stream, the relays, the consumer and the saga scheduler) and the watches. */
  async start(): Promise<void> {
    await this.app.start();
    await this.#startDlt();
    await this.#startNoticeWatch();
  }

  /**
   * Reads the family source as a raw subscription of its own and counts each
   * `snodra.SagaCommandFailed` record per saga id: the failure notice is local, so the count stays 0.
   */
  async #startNoticeWatch(): Promise<void> {
    const subscription = await this.eventStore.subscribe({
      name: noticeWatchName(this.family.name, this.language),
      source: this.source,
    });
    this.#noticeSubscription = subscription;
    void this.#watchNotices(subscription);
  }

  async #watchNotices(subscription: EventStoreSubscription): Promise<void> {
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
      if (next.headers[EVENT_HEADERS.type] === SAGA_COMMAND_FAILED_TYPE) {
        const notice = jsonValue(next.payload);
        const sagaId =
          notice !== null && typeof notice === 'object' && !Array.isArray(notice) ? notice.sagaId : undefined;
        if (typeof sagaId === 'string' && sagaId !== '') {
          this.#noticeWatch.set(sagaId, (this.#noticeWatch.get(sagaId) ?? 0) + 1);
        }
      }
      try {
        await subscription.ack(next.segment, next.position);
      } catch {
        // The subscription is closing; what was not acknowledged comes again.
        return;
      }
    }
  }

  /** Ends the notice subscription before the event store closes. */
  async #stopNoticeWatch(): Promise<void> {
    const subscription = this.#noticeSubscription;
    if (subscription === undefined) {
      return;
    }
    this.#noticeSubscription = undefined;
    await subscription.close().catch(() => undefined);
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
    await this.#stopNoticeWatch();
    try {
      await this.app.shutdown();
    } finally {
      await closeOwned(this.eventStore);
      await closeOwned(this.store.inner);
    }
  }
}

/**
 * The shared saga `interop-saga`: the type, the `orderId` association, the `saga-timeout` deadline
 * and the state fields the Go and Python probes register, each handler naming `language` in the
 * state so the driver can tell which language ran it.
 */
export function interopSaga(language: string): SagaDefinition<InteropSagaStateValue> {
  return saga(SAGA_TYPE, { state: InteropSagaState })
    .initial(initialSagaState)
    .start(SagaStarted, { association: 'orderId', key: SAGA_ASSOCIATION_KEY }, (state, event, context) => {
      state.orderId = event.orderId;
      state.run = event.run;
      state.family = event.family;
      state.mode = event.mode;
      state.startedBy = language;
      state.deadlineScheduledBy = language;
      context.associateWith(SAGA_ASSOCIATION_KEY, event.orderId);
      if (event.mode === 'deadline') {
        const delay = event.deadlineDelayMs ?? 0;
        context.deadlines.schedule(
          SAGA_DEADLINE_NAME,
          { afterMs: delay > 0 ? delay : SAGA_DEADLINE_DEFAULT_MS },
          SagaDeadlinePayload({ orderId: event.orderId, run: event.run, family: event.family }),
        );
      }
      console.log(
        `the probe started a saga ${context.sagaId} (order ${event.orderId}, mode ${event.mode}, language ${language})`,
      );
    })
    .on(SagaAdvanced, { association: 'orderId', key: SAGA_ASSOCIATION_KEY }, (state, event, context) => {
      state.advancedBy = language;
      state.advances += 1;
      console.log(
        `the probe continued a saga ${context.sagaId} (order ${event.orderId}, mode ${event.mode}, language ${language})`,
      );
      if (event.mode === 'lease') {
        state.slowRecordedBy = language;
        context.send(SagaSlow({ sagaId: context.sagaId, orderId: event.orderId }));
      } else if (event.mode === 'notice') {
        state.noticeCommandType = SAGA_FAIL_TYPE;
        context.send(SagaFail({ sagaId: context.sagaId, orderId: event.orderId }));
      }
    })
    .deadline(SAGA_DEADLINE_NAME, { payload: SagaDeadlinePayload }, (state, payload, context) => {
      state.deadlineFired = true;
      state.deadlineFiredBy = language;
      console.log(
        `the probe fired a saga deadline ${context.sagaId} (order ${payload?.orderId ?? ''}, language ${language})`,
      );
    })
    .commandFailed({}, (state, notice: SagaCommandFailedValue, context: SagaContext) => {
      state.noticeBy = language;
      state.noticeReason = notice.reason;
      state.noticeCommandType = notice.commandType;
      state.noticeKey = notice.idempotencyKey;
      state.noticeMessage = notice.message;
      state.notices += 1;
      console.log(
        `the probe's saga received a command failure ${context.sagaId} (${notice.reason}, language ${language})`,
      );
    });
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
