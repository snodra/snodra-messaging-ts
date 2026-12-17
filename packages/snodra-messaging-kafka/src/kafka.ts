/**
 * The Kafka event store: the core's `EventStore` on Apache Kafka.
 *
 * On Kafka a source is a topic, a segment one of its partitions (the partition number in
 * decimal) and a position an offset (in decimal); a subscription's name is its consumer group,
 * `<prefix>.<processor>` (the prefix is the service name by default). The layout on the wire is
 * the one every official Snodra library writes
 * (https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules):
 *
 * - one record per event: the value is the event's JSON payload, the key the event's key (an
 *   empty key is a key; an event without one has no record key), and every header a record
 *   header whose name and UTF-8 value are as given;
 * - the producer partitions a keyed record as the Java client's default partitioner does:
 *   murmur2 of the key's bytes (seed `0x9747b28c`), masked positive and taken modulo the
 *   partitions. One key therefore lands on one partition whatever the publishing library is, and
 *   its events keep their order there;
 * - a processor reads in the consumer group `<prefix>.<processor>` on the classic group protocol,
 *   offering the `range` assignor every official add-on offers, so the members of every official
 *   library meet in one group;
 * - the group's committed offset is the next one to read: acknowledging the record at offset N
 *   stores N+1, and a new group starts at the earliest offset;
 * - the producer compresses no record batch, as the other reference add-ons' producers do;
 * - a dead letter goes to `<source>.dlt`.
 *
 * The store declares the capabilities `replay`, `browse`, `lag` and `native-dead-letter`: a
 * subscription reports its lag, the dead-letter source is the topic `<source>.dlt`, and `admin` is
 * the reset side (`KafkaAdmin` in `./admin.ts`). The library has no event browser interface;
 * `browse` is declared as the Kotlin capability set does, for a topic another program can read.
 * It never creates or changes topics: the infrastructure does.
 *
 * The client is `@confluentinc/kafka-javascript`, a native module (librdkafka) with prebuilt
 * binaries for Node 24 and 26; the core and the other add-ons never load it. The package is
 * CommonJS without named exports, so the module is reached through its default export.
 */

import { readFileSync } from 'node:fs';
import * as kafkaClient from '@confluentinc/kafka-javascript';
import {
  type Capability,
  ConfigurationError,
  type Delivery,
  durationText,
  EVENT_HEADERS,
  type EventStore,
  type EventStoreAdmin,
  EventStoreFailedError,
  EventStoreInvalidError,
  EventStoreRejectedError,
  type EventStoreSubscription,
  envDuration,
  envInteger,
  envValue,
  type OutgoingEvent,
  refuseOldNames,
  type SegmentStatus,
  type SubscriptionEvent,
  type SubscriptionSpec,
  segmentOrder,
} from 'snodra-messaging';
import { KafkaAdmin } from './admin.js';
import { committedOffset, comparePositions, parsePosition, parseSegment, positionOf, segmentOf } from './offsets.js';

const { Kafka } = kafkaClient.KafkaJS;

/** The name this add-on reports as the processors' event store. */
const NAME = 'kafka';

/** The bootstrap servers used when the configuration names none. */
const DEFAULT_BOOTSTRAP = 'broker:19092';

/** The client id used when the configuration names none. */
const DEFAULT_CLIENT_ID = 'snodra-messaging';

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_SESSION_TIMEOUT_MS = 10_000;
const DEFAULT_MAX_POLL_RECORDS = 100;
const DEFAULT_STATUS_REFRESH_MS = 1_000;
const DEFAULT_ADMIN_TIMEOUT_MS = 10_000;

/** The most bytes of a client id Kafka accepts. */
const MAX_CLIENT_ID_BYTES = 255;

/** How often a subscription reads its assignment from the client. */
const ASSIGNMENT_POLL_MS = 100;

/** The capabilities the Kafka store offers: replay, browse, lag and the `<source>.dlt` destination. */
const CAPABILITIES: ReadonlySet<Capability> = new Set<Capability>(['replay', 'browse', 'lag', 'native-dead-letter']);

/** A produce failure no retry can fix: the event is rejected and the relay gives it up. */
const PERMANENT_PUBLISH_CODES = new Set<number>([
  kafkaClient.KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_MSG_SIZE,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_MSG,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_RECORD,
  kafkaClient.KafkaJS.ErrorCodes.ERR_RECORD_LIST_TOO_LARGE,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_REQUIRED_ACKS,
  kafkaClient.KafkaJS.ErrorCodes.ERR_TOPIC_EXCEPTION,
  kafkaClient.KafkaJS.ErrorCodes.ERR_TOPIC_AUTHORIZATION_FAILED,
  kafkaClient.KafkaJS.ErrorCodes.ERR_CLUSTER_AUTHORIZATION_FAILED,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_REQUEST,
  kafkaClient.KafkaJS.ErrorCodes.ERR_UNSUPPORTED_FOR_MESSAGE_FORMAT,
  kafkaClient.KafkaJS.ErrorCodes.ERR_INVALID_TIMESTAMP,
  kafkaClient.KafkaJS.ErrorCodes.ERR_POLICY_VIOLATION,
  kafkaClient.KafkaJS.ErrorCodes.ERR_UNSUPPORTED_COMPRESSION_TYPE,
]);

/** The values of `SNODRA_KAFKA_SECURITY_PROTOCOL`. */
export const SECURITY_PROTOCOLS = Object.freeze(['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'] as const);

/** The values of `SNODRA_KAFKA_SASL_MECHANISM`. */
export const SASL_MECHANISMS = Object.freeze(['PLAIN', 'SCRAM-SHA-256', 'SCRAM-SHA-512'] as const);

/** One value of `SNODRA_KAFKA_SECURITY_PROTOCOL`. */
export type KafkaSecurityProtocol = (typeof SECURITY_PROTOCOLS)[number];

/** One value of `SNODRA_KAFKA_SASL_MECHANISM`. */
export type KafkaSaslMechanism = (typeof SASL_MECHANISMS)[number];

/** How the store reaches Kafka, and the add-on's own bounds. */
export interface KafkaConfig {
  /** The broker list as `host:port` entries, comma separated; `'broker:19092'` when absent. */
  readonly bootstrapServers?: string;
  /** `security.protocol`: one of {@link SECURITY_PROTOCOLS} (`SNODRA_KAFKA_SECURITY_PROTOCOL`). */
  readonly securityProtocol?: KafkaSecurityProtocol | string;
  /** `sasl.mechanism`: one of {@link SASL_MECHANISMS} (`SNODRA_KAFKA_SASL_MECHANISM`). */
  readonly saslMechanism?: KafkaSaslMechanism | string;
  /** `sasl.username` (`SNODRA_KAFKA_SASL_USERNAME`); needs the password and the mechanism. */
  readonly saslUsername?: string;
  /** `sasl.password` (`SNODRA_KAFKA_SASL_PASSWORD`); needs the user. Never shown. */
  readonly saslPassword?: string;
  /** A file holding the password, read once and trimmed (`SNODRA_KAFKA_SASL_PASSWORD_FILE`); wins over the password. */
  readonly saslPasswordFile?: string;
  /** `ssl.ca.location` (`SNODRA_KAFKA_TLS_CA_FILE`): PEM CA certificates of the brokers. */
  readonly tlsCaFile?: string;
  /** `ssl.certificate.location` (`SNODRA_KAFKA_TLS_CLIENT_CERT_FILE`); needs the key. */
  readonly tlsClientCertFile?: string;
  /** `ssl.key.location` (`SNODRA_KAFKA_TLS_CLIENT_KEY_FILE`); needs the certificate. */
  readonly tlsClientKeyFile?: string;
  /** The client id every client of the store starts from (`'snodra-messaging'`). */
  readonly clientId?: string;
  /** How long a broker has to answer a produce request (30 000 ms). */
  readonly requestTimeoutMs?: number;
  /** How long a crashed instance stays a group member (10 000 ms). */
  readonly sessionTimeoutMs?: number;
  /**
   * The most records one subscription holds for its processor before the client is told to wait
   * (100). The client fetches in bytes, so this is the add-on's own backpressure bound.
   */
  readonly maxPollRecords?: number;
  /** How often `segments()`'s committed and end offsets are refreshed (1 000 ms, `SNODRA_KAFKA_STATUS_REFRESH_MS`). */
  readonly statusRefresh?: number;
  /** How long one acknowledgement's commit or one status refresh's admin reads may take (10 000 ms, `SNODRA_KAFKA_ADMIN_TIMEOUT_MS`). */
  readonly adminTimeout?: number;
  /**
   * Extra client options, in librdkafka's own names, for every client the store builds (the
   * producer, the subscriptions' consumers, the admin client and the reset's one-off consumer):
   * the place for `security.protocol`, `sasl.*` and `ssl.*` (`'security.protocol': 'SASL_SSL'`).
   * A key the add-on sets itself (`FIXED_OPTIONS`, in any spelling the client takes), a key the
   * client does not know, the KafkaJS form (`sasl: {...}`, `ssl: true`) and a value the client
   * refuses are `EventStoreInvalidError`, naming the key, never its value. No secret
   * (`sasl.password`, `ssl.key.password` and the like) appears in an error, a log or `inspect()`;
   * the client library's own log may name a configured file path (`ssl.ca.location`).
   */
  readonly options?: Readonly<Record<string, unknown>>;
}

/** The validated configuration, every default materialised. */
interface ResolvedConfig {
  readonly bootstrapServers: string;
  readonly clientId: string;
  readonly requestTimeoutMs: number;
  readonly sessionTimeoutMs: number;
  readonly maxPollRecords: number;
  readonly statusRefresh: number;
  readonly adminTimeout: number;
  readonly options: Readonly<Record<string, ClientOptionValue>>;
}

/** A client option's value as the client takes it; a function is one of its callbacks. */
type ClientOptionValue = string | number | boolean | ((...args: never[]) => unknown);

/**
 * The client options the add-on sets itself, by librdkafka's name, with what sets them: `options`
 * cannot hold them, since the client would let an option override the add-on's own setting.
 */
export const FIXED_OPTIONS: ReadonlyMap<string, string> = new Map([
  ['bootstrap.servers', 'it is set by bootstrapServers'],
  ['client.id', 'it is set by clientId (each consumer adds its subscription and instance)'],
  ['group.id', "a subscription's consumer group is its name"],
  ['enable.auto.commit', 'the add-on commits an offset on acknowledgement (auto-commit is off)'],
  ['enable.auto.offset.store', 'the client stores the offsets itself'],
  ['allow.auto.create.topics', 'the add-on decides topic creation (a partner source never creates its topic)'],
  ['auto.offset.reset', "a new group starts at the earliest offset (a partner source's startAt)"],
  ['session.timeout.ms', 'it is set by sessionTimeoutMs'],
  ['request.timeout.ms', 'it is set by requestTimeoutMs'],
  ['partitioner', 'the producer places a keyed record with murmur2_random, as every official library does'],
  ['enable.idempotence', 'the producer is idempotent'],
  ['acks', 'the idempotent producer sends with acks=all'],
  [
    'transactional.id',
    "the add-on's producer is not transactional: it never opens a transaction, so publish would fail",
  ],
  ['partition.assignment.strategy', "the consumers offer range, the assignor every official add-on's client offers"],
  ['group.protocol', 'the consumers join on the classic group protocol'],
  ['group.instance.id', 'each consumer is a member of its own; one static id would fence the others'],
  ['js.key.serializer.builder', 'the producer writes the key and the value as bytes'],
  ['js.value.serializer.builder', 'the producer writes the key and the value as bytes'],
  ['js.key.deserializer.builder', 'the consumers read the key and the value as bytes'],
  ['js.value.deserializer.builder', 'the consumers read the key and the value as bytes'],
  ['rebalance_cb', 'the client sets it itself'],
  ['offset_commit_cb', 'the client sets it itself'],
  ['event_cb', 'the client sets it itself'],
  ['dr_cb', 'the client sets it itself'],
  ['dr_msg_cb', 'the client sets it itself'],
  ['client.software.name', 'the client sets it itself'],
  ['client.software.version', 'the client sets it itself'],
]);

/** librdkafka's other names of a fixed key: it resolves them to the same property. */
const OPTION_ALIASES: ReadonlyMap<string, string> = new Map([
  ['metadata.broker.list', 'bootstrap.servers'],
  ['auto.commit.enable', 'enable.auto.commit'],
  ['request.required.acks', 'acks'],
]);

/** The KafkaJS-compatible configuration's keys: `options` takes librdkafka's form only. */
const KAFKAJS_KEYS: ReadonlySet<string> = new Set([
  'kafkaJS',
  'brokers',
  'clientId',
  'sasl',
  'ssl',
  'requestTimeout',
  'enforceRequestTimeout',
  'connectionTimeout',
  'authenticationTimeout',
  'retry',
  'socketFactory',
  'reauthenticationThreshold',
  'logLevel',
  'logger',
  'idempotent',
  'groupId',
  'sessionTimeout',
  'fromBeginning',
  'autoCommit',
  'allowAutoTopicCreation',
]);

/**
 * The fixed key `key` stands for, compared as librdkafka compares names: exactly (case matters),
 * through its aliases, and without the `topic.` prefix it strips from a topic-level property.
 */
function fixedKeyOf(key: string): string | undefined {
  let name = key.startsWith('topic.') ? key.slice('topic.'.length) : key;
  name = OPTION_ALIASES.get(name) ?? name;
  return FIXED_OPTIONS.has(name) ? name : undefined;
}

/**
 * Validates `options` for `label` and returns a frozen copy. `reasons` may say better than
 * `FIXED_OPTIONS` why a fixed key is refused (a partner source names its own fields). No message
 * holds a value: an option can be a password. @internal
 */
export function checkClientOptions(
  options: unknown,
  label: string,
  reasons: ReadonlyMap<string, string> = new Map(),
): Readonly<Record<string, ClientOptionValue>> {
  if (options === undefined) {
    return Object.freeze({});
  }
  if (options === null || typeof options !== 'object' || Array.isArray(options)) {
    throw new EventStoreInvalidError(`${label}: options must be an object of client options`);
  }
  const checked: Record<string, ClientOptionValue> = {};
  for (const [key, value] of Object.entries(options)) {
    const name = JSON.stringify(key);
    const fixed = fixedKeyOf(key);
    if (fixed !== undefined) {
      const why = reasons.get(fixed) ?? FIXED_OPTIONS.get(fixed);
      throw new EventStoreInvalidError(
        `${label}: options[${name}] cannot be set: ${why}. The add-on sets ${[...FIXED_OPTIONS.keys()].join(', ')} itself`,
      );
    }
    if (KAFKAJS_KEYS.has(key)) {
      throw new EventStoreInvalidError(
        `${label}: options[${name}] is the client's KafkaJS form; options take librdkafka's names (security.protocol, sasl.mechanism, sasl.username, sasl.password, ssl.ca.location, ...)`,
      );
    }
    if (
      !(
        typeof value === 'string' ||
        typeof value === 'boolean' ||
        typeof value === 'function' ||
        (typeof value === 'number' && Number.isFinite(value))
      )
    ) {
      throw new EventStoreInvalidError(
        `${label}: options[${name}] must be a string, a number, a boolean or a function (a callback)`,
      );
    }
    checked[key] = value as ClientOptionValue;
  }
  // The client checks a name and a value only when it builds a client; a configuration object
  // of its own checks them now, without connecting. Its message can quote the value, so it is
  // never passed on.
  for (const [key, value] of Object.entries(checked)) {
    // A callback, and the JavaScript client's own `js.*` settings, never reach librdkafka.
    if (typeof value === 'function' || key.startsWith('js.')) {
      continue;
    }
    try {
      new kafkaClient.RdKafka.Producer({ [key]: value } as kafkaClient.RdKafka.ProducerGlobalConfig);
    } catch (error) {
      const unknown = messageOf(error).startsWith('No such configuration property');
      throw new EventStoreInvalidError(
        unknown
          ? `${label}: options[${JSON.stringify(key)}] is not an option of the client (librdkafka's names, which are case-sensitive)`
          : `${label}: the client refuses the value of options[${JSON.stringify(key)}]`,
      );
    }
  }
  return Object.freeze(checked);
}

const OLD_NAMES: readonly (readonly [string, string])[] = Object.freeze([
  ['SNODRA_KAFKA_BOOTSTRAP', 'SNODRA_KAFKA_BOOTSTRAP_SERVERS'],
]);

const INT32_MAX = 2_147_483_647;

/** The bootstrap servers from the environment (or `broker:19092`), without the service's security subset. */
export function defaultBootstrapServers(env: NodeJS.ProcessEnv = process.env): string {
  try {
    refuseOldNames(env, OLD_NAMES);
    return envValue(env, 'SNODRA_KAFKA_BOOTSTRAP_SERVERS') ?? DEFAULT_BOOTSTRAP;
  } catch (error) {
    throw asInvalid(error);
  }
}

/**
 * The configuration from the environment: `SNODRA_KAFKA_BOOTSTRAP_SERVERS` (`broker:19092` when
 * absent), the shared security subset (`SNODRA_KAFKA_SECURITY_PROTOCOL`, `SNODRA_KAFKA_SASL_*`,
 * `SNODRA_KAFKA_TLS_*`), `SNODRA_KAFKA_ADMIN_TIMEOUT_MS`, `SNODRA_KAFKA_STATUS_REFRESH_MS` (both
 * also in their unit form) and `SNODRA_KAFKA_MAX_POLL_RECORDS`. A blank variable is unset; the old
 * `SNODRA_KAFKA_BOOTSTRAP` is refused naming its replacement.
 */
export function kafkaConfigFromEnv(env: NodeJS.ProcessEnv = process.env): KafkaConfig {
  try {
    return readKafkaConfigFromEnv(env);
  } catch (error) {
    throw asInvalid(error);
  }
}

function asInvalid(error: unknown): EventStoreInvalidError {
  if (error instanceof ConfigurationError) {
    return new EventStoreInvalidError(error.message);
  }
  return error as EventStoreInvalidError;
}

function readKafkaConfigFromEnv(env: NodeJS.ProcessEnv): KafkaConfig {
  const bootstrap = defaultBootstrapServers(env);
  const config: { -readonly [Field in keyof KafkaConfig]: KafkaConfig[Field] } = {
    bootstrapServers: bootstrap,
  };
  const text = (name: string): string | undefined => envValue(env, name);
  const protocol = text('SNODRA_KAFKA_SECURITY_PROTOCOL');
  if (protocol !== undefined) config.securityProtocol = protocol.toUpperCase();
  const mechanism = text('SNODRA_KAFKA_SASL_MECHANISM');
  if (mechanism !== undefined) config.saslMechanism = mechanism.toUpperCase();
  const username = text('SNODRA_KAFKA_SASL_USERNAME');
  if (username !== undefined) config.saslUsername = username;
  const password = text('SNODRA_KAFKA_SASL_PASSWORD');
  if (password !== undefined) config.saslPassword = password;
  const passwordFile = text('SNODRA_KAFKA_SASL_PASSWORD_FILE');
  if (passwordFile !== undefined) config.saslPasswordFile = passwordFile;
  const caFile = text('SNODRA_KAFKA_TLS_CA_FILE');
  if (caFile !== undefined) config.tlsCaFile = caFile;
  const certFile = text('SNODRA_KAFKA_TLS_CLIENT_CERT_FILE');
  if (certFile !== undefined) config.tlsClientCertFile = certFile;
  const keyFile = text('SNODRA_KAFKA_TLS_CLIENT_KEY_FILE');
  if (keyFile !== undefined) config.tlsClientKeyFile = keyFile;
  const adminTimeout = envDuration(env, 'SNODRA_KAFKA_ADMIN_TIMEOUT_MS', {
    min: 1,
    max: INT32_MAX,
    what: 'must be positive',
  });
  if (adminTimeout !== undefined) config.adminTimeout = adminTimeout;
  const statusRefresh = envDuration(env, 'SNODRA_KAFKA_STATUS_REFRESH_MS', {
    min: 1,
    max: INT32_MAX,
    what: 'must be positive',
  });
  if (statusRefresh !== undefined) config.statusRefresh = statusRefresh;
  const maxPollRecords = envInteger(env, 'SNODRA_KAFKA_MAX_POLL_RECORDS', 1, INT32_MAX);
  if (maxPollRecords !== undefined) config.maxPollRecords = maxPollRecords;
  // The subset's values and pairs are checked here too, so a bad environment fails the reader.
  enumValue(config.securityProtocol, 'securityProtocol (SNODRA_KAFKA_SECURITY_PROTOCOL)', SECURITY_PROTOCOLS);
  enumValue(config.saslMechanism, 'saslMechanism (SNODRA_KAFKA_SASL_MECHANISM)', SASL_MECHANISMS);
  const hasUser = config.saslUsername !== undefined;
  const hasPassword = config.saslPassword !== undefined || config.saslPasswordFile !== undefined;
  if (hasUser && !hasPassword) {
    throw new EventStoreInvalidError(
      'SNODRA_KAFKA_SASL_USERNAME needs SNODRA_KAFKA_SASL_PASSWORD or SNODRA_KAFKA_SASL_PASSWORD_FILE',
    );
  }
  if (hasPassword && !hasUser) {
    const set = [
      ...(config.saslPassword === undefined ? [] : ['SNODRA_KAFKA_SASL_PASSWORD']),
      ...(config.saslPasswordFile === undefined ? [] : ['SNODRA_KAFKA_SASL_PASSWORD_FILE']),
    ].join(' and ');
    throw new EventStoreInvalidError(`${set} needs SNODRA_KAFKA_SASL_USERNAME`);
  }
  if (hasUser && config.saslMechanism === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_SASL_USERNAME needs SNODRA_KAFKA_SASL_MECHANISM');
  }
  if (config.tlsClientCertFile !== undefined && config.tlsClientKeyFile === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_TLS_CLIENT_CERT_FILE needs SNODRA_KAFKA_TLS_CLIENT_KEY_FILE');
  }
  if (config.tlsClientKeyFile !== undefined && config.tlsClientCertFile === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_TLS_CLIENT_KEY_FILE needs SNODRA_KAFKA_TLS_CLIENT_CERT_FILE');
  }
  return config;
}

/** Creates the Kafka event store. The store connects on its first call. */
export function kafka(config: KafkaConfig = {}): KafkaEventStore {
  return new KafkaEventStore(config);
}

/** The Kafka event store. */
export class KafkaEventStore implements EventStore {
  readonly name = NAME;
  readonly capabilities = CAPABILITIES;
  readonly #config: ResolvedConfig;
  #kafka: kafkaClient.KafkaJS.Kafka | undefined;
  #producer: Promise<kafkaClient.KafkaJS.Producer> | undefined;
  #admin: Promise<kafkaClient.KafkaJS.Admin> | undefined;
  #instances = 0;
  #closed = false;

  constructor(config: KafkaConfig = {}) {
    this.#config = resolve(config);
  }

  /** Whether the store declares `capability`; it declares `replay`, `browse`, `lag` and `native-dead-letter`. */
  supports(capability: Capability): boolean {
    return this.capabilities.has(capability);
  }

  /**
   * Appends `event` to the topic named by its source and returns once the brokers acknowledged it
   * (an idempotent producer, acks=all). A blank source, a name no Kafka topic can have, an
   * oversized record or a refused authorization is `EventStoreRejectedError` (the relay gives it
   * up at once); any other failure is `EventStoreFailedError` (another try may succeed).
   */
  async publish(event: OutgoingEvent): Promise<void> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    if (event.source === '') {
      throw new EventStoreInvalidError('the event has no source');
    }
    if (!validTopic(event.source)) {
      throw new EventStoreRejectedError(`the topic ${JSON.stringify(event.source)} cannot exist`);
    }
    const producer = await this.#producing();
    try {
      await producer.send({
        topic: event.source,
        messages: [
          {
            key: event.key === undefined ? undefined : Buffer.from(event.key, 'utf8'),
            value: Buffer.from(event.payload),
            headers: recordHeaders(event.headers),
          },
        ],
      });
    } catch (error) {
      if (isPermanentPublishError(error)) {
        throw new EventStoreRejectedError(`kafka: ${messageOf(error)}`, { cause: error });
      }
      throw new EventStoreFailedError(`kafka: ${messageOf(error)}`, { cause: error });
    }
  }

  /**
   * Joins `spec` as one more instance: a consumer of the group `spec.name` reading the topic
   * `spec.source`. The consumer connects and subscribes before the call returns; the group joins
   * in the background, so the first `next()` waits for the assignment (an empty one included).
   */
  async subscribe(spec: SubscriptionSpec): Promise<EventStoreSubscription> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    if (!validTopic(spec.source)) {
      throw new EventStoreInvalidError(`the topic ${JSON.stringify(spec.source)} cannot exist`);
    }
    return this.join(spec, {});
  }

  /**
   * Joins `spec` with the consumer's start position and topic creation chosen by the caller: a
   * partner source starts where its configuration says and never lets the broker create the
   * topic. @internal
   */
  async join(spec: SubscriptionSpec, options: JoinOptions): Promise<EventStoreSubscription> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    this.#instances += 1;
    const subscription = new KafkaSubscription(
      this,
      this.#client(),
      spec,
      this.#config,
      clientIdOf(this.#config.clientId, spec.name, this.#instances),
      options,
    );
    await subscription.start();
    return subscription;
  }

  /** The reset side of `spec`: the group's members, a reset target's plan, and its apply. */
  admin(spec: SubscriptionSpec): EventStoreAdmin {
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    if (!validTopic(spec.source)) {
      throw new EventStoreInvalidError(`the topic ${JSON.stringify(spec.source)} cannot exist`);
    }
    return new KafkaAdmin(this.#client(), spec, () => this.#adminClient(), {
      adminTimeoutMs: this.#config.adminTimeout,
      sessionTimeoutMs: this.#config.sessionTimeoutMs,
      clientId: this.#config.clientId,
    });
  }

  /** Decimal offsets by value; text that is not an offset after every offset. */
  compare(a: string, b: string): number {
    return comparePositions(a, b);
  }

  /**
   * Releases the producer and the admin client. The subscriptions are the caller's to close;
   * `close` is idempotent and does not close them.
   */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    const producer = this.#producer;
    this.#producer = undefined;
    if (producer !== undefined) {
      await producer.then((client) => client.disconnect()).catch(() => undefined);
    }
    const admin = this.#admin;
    this.#admin = undefined;
    if (admin !== undefined) {
      await admin.then((client) => client.disconnect()).catch(() => undefined);
    }
  }

  /** The end offset of every partition of `topic`, the next offset appended. @internal */
  async endOffsets(topic: string): Promise<ReadonlyMap<number, bigint>> {
    const admin = await this.#adminClient();
    const ends = new Map<number, bigint>();
    const offsets = await bounded(admin.fetchTopicOffsets(topic), this.#config.adminTimeout, 'the end offsets');
    for (const entry of offsets) {
      ends.set(entry.partition, BigInt(entry.high));
    }
    return ends;
  }

  /** The group's committed offsets on `topic`, as the last stored. @internal */
  async committedOffsets(group: string, topic: string): Promise<ReadonlyMap<number, bigint>> {
    const admin = await this.#adminClient();
    const committed = new Map<number, bigint>();
    const offsets = await bounded(
      admin.fetchOffsets({ groupId: group, topics: [topic] }),
      this.#config.adminTimeout,
      'the committed offsets',
    );
    for (const entry of offsets) {
      for (const partition of entry.partitions) {
        if (BigInt(partition.offset) >= 0n) {
          committed.set(partition.partition, BigInt(partition.offset));
        }
      }
    }
    return committed;
  }

  /**
   * The configuration every client of the store starts from: the options, then the bootstrap
   * servers and the client id. @internal
   */
  clientConfig(): Record<string, unknown> {
    return {
      ...this.#config.options,
      'bootstrap.servers': this.#config.bootstrapServers,
      'client.id': this.#config.clientId,
    };
  }

  /** The shared Kafka object every client is created from. */
  #client(): kafkaClient.KafkaJS.Kafka {
    let client = this.#kafka;
    if (client === undefined) {
      client = new Kafka(this.clientConfig() as kafkaClient.KafkaJS.CommonConstructorConfig);
      this.#kafka = client;
    }
    return client;
  }

  #producing(): Promise<kafkaClient.KafkaJS.Producer> {
    if (this.#producer === undefined) {
      const pending = this.#connectProducer();
      this.#producer = pending;
      pending.catch(() => {
        if (this.#producer === pending) {
          this.#producer = undefined;
        }
      });
    }
    return this.#producer;
  }

  async #connectProducer(): Promise<kafkaClient.KafkaJS.Producer> {
    const producer = this.#client().producer({
      'request.timeout.ms': this.#config.requestTimeoutMs,
      // The Java client's default partitioner for keyed records; an unkeyed record has no
      // placement rule. Nothing is compressed: a consumer without the codec must read the topic.
      partitioner: 'murmur2_random',
      kafkaJS: { idempotent: true },
    });
    try {
      await producer.connect();
      return producer;
    } catch (error) {
      await producer.disconnect().catch(() => undefined);
      throw new EventStoreFailedError(`kafka: the producer could not connect: ${messageOf(error)}`, {
        cause: error,
      });
    }
  }

  async #adminClient(): Promise<kafkaClient.KafkaJS.Admin> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    if (this.#admin === undefined) {
      const pending = this.#connectAdmin();
      this.#admin = pending;
      pending.catch(() => {
        if (this.#admin === pending) {
          this.#admin = undefined;
        }
      });
    }
    return this.#admin;
  }

  async #connectAdmin(): Promise<kafkaClient.KafkaJS.Admin> {
    const admin = this.#client().admin({ 'client.id': `${this.#config.clientId}-admin` });
    try {
      await admin.connect();
      return admin;
    } catch (error) {
      await admin.disconnect().catch(() => undefined);
      throw new EventStoreFailedError(`kafka: the admin client could not connect: ${messageOf(error)}`, {
        cause: error,
      });
    }
  }
}

/** How a subscription's consumer starts and whether its metadata requests may create the topic. @internal */
export interface JoinOptions {
  /** Where a group with no committed offset starts; `true` (the earliest offset) by default. */
  readonly fromBeginning?: boolean;
  /** Sets the client's `allow.auto.create.topics`; the client's own default when absent. */
  readonly allowAutoTopicCreation?: boolean;
}

/** One instance's subscription of a processor: a consumer of the group and what it fetched. */
class KafkaSubscription implements EventStoreSubscription {
  readonly #store: KafkaEventStore;
  readonly #spec: SubscriptionSpec;
  readonly #config: ResolvedConfig;
  readonly #group: string;
  readonly #source: string;
  #consumer: kafkaClient.KafkaJS.Consumer;
  #assignmentTimer: NodeJS.Timeout | undefined;
  #statusTimer: NodeJS.Timeout | undefined;
  #closed = false;
  #paused = false;
  #firstAssignment = false;
  /** The partitions announced to the processor. */
  readonly #announced = new Set<number>();
  /** The assignment changes and the deliveries not handed out yet, in order. */
  readonly #changes: SubscriptionEvent[] = [];
  readonly #pending: PendingRecord[] = [];
  /** The next offset this subscription delivers per partition. */
  readonly #positions = new Map<number, bigint>();
  /** The offset to commit per partition (the acknowledged one plus one). */
  readonly #acked = new Map<number, bigint>();
  /** The group's committed offset per partition, as last read from the broker. */
  readonly #committed = new Map<number, bigint>();
  /** The end offset per partition, as last read from the broker. */
  readonly #heads = new Map<number, bigint>();
  /** Where a redelivery seeks a partition back to, until the record comes again. */
  readonly #rewind = new Map<number, bigint>();
  readonly #waiters: Array<() => void> = [];
  readonly #drainWaiters: Array<() => void> = [];
  #commits: Promise<void> = Promise.resolve();
  #refreshing = false;
  #error: string | undefined;

  constructor(
    store: KafkaEventStore,
    client: kafkaClient.KafkaJS.Kafka,
    spec: SubscriptionSpec,
    config: ResolvedConfig,
    clientId: string,
    options: JoinOptions = {},
  ) {
    this.#store = store;
    this.#spec = spec;
    this.#config = config;
    this.#group = spec.name;
    this.#source = spec.source;
    this.#consumer = client.consumer({
      'client.id': clientId,
      kafkaJS: {
        groupId: spec.name,
        fromBeginning: options.fromBeginning ?? true,
        ...(options.allowAutoTopicCreation === undefined
          ? {}
          : { allowAutoTopicCreation: options.allowAutoTopicCreation }),
        autoCommit: false,
        sessionTimeout: config.sessionTimeoutMs,
        // The classic group protocol (the client's default) and `range`, the assignor the other
        // official add-ons' clients default to; the client's own KafkaJS default is roundrobin,
        // which a Kotlin or Rust member does not offer, so the group could not form.
        partitionAssignors: [kafkaClient.KafkaJS.PartitionAssignors.range],
      },
    });
  }

  /** Creates the consumer, connects it and subscribes; the group joins in the background. */
  async start(): Promise<void> {
    try {
      await this.#consumer.connect();
      await this.#consumer.subscribe({ topics: [this.#source] });
      await this.#consumer.run({ eachMessage: (payload) => this.#eachMessage(payload) });
    } catch (error) {
      await this.#stopConsumer();
      throw new EventStoreFailedError(
        `kafka: the subscription ${JSON.stringify(this.#spec.name)} could not join: ${messageOf(error)}`,
        { cause: error },
      );
    }
    this.#assignmentTimer = setInterval(() => this.#pollAssignment(), ASSIGNMENT_POLL_MS);
    this.#assignmentTimer.unref();
    this.#statusTimer = setInterval(() => void this.#refreshStatus(), this.#config.statusRefresh);
    this.#statusTimer.unref();
  }

  /** The next assignment change or delivery; waits for one. */
  async next(): Promise<SubscriptionEvent> {
    for (;;) {
      if (this.#closed) {
        throw new EventStoreInvalidError('the subscription is closed');
      }
      const change = this.#changes.shift();
      if (change !== undefined) {
        return change;
      }
      if (!this.#paused) {
        const delivery = this.#take();
        if (delivery !== undefined) {
          return delivery;
        }
      }
      await this.#wait();
    }
  }

  /**
   * Acknowledges the delivery at `position` of `segment` and every earlier one: the group commits
   * the offset after it. An acknowledgement of a segment this subscription no longer holds is
   * dropped.
   */
  async ack(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const partition = parseSegment(segment);
    const offset = parsePosition(position);
    if (!this.#announced.has(partition)) {
      return;
    }
    this.#belowHead(partition, offset);
    const next = offset + 1n;
    const acked = this.#acked.get(partition);
    if (acked !== undefined && acked >= next) {
      return;
    }
    this.#acked.set(partition, next);
    await this.#commit(partition, next);
  }

  /**
   * Hands the delivery at `position` of `segment` and the segment's later records out again. A
   * redelivery only moves back: the next position itself changes nothing, one ahead is invalid, and
   * so is one at or past the partition's head.
   */
  async redeliver(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const partition = parseSegment(segment);
    const offset = parsePosition(position);
    if (!this.#announced.has(partition)) {
      return;
    }
    this.#belowHead(partition, offset);
    const next = this.#positions.get(partition);
    if (next !== undefined && offset > next) {
      throw new EventStoreInvalidError(
        `position ${offset} is ahead of the next position ${next} of partition ${partition}: a redelivery only moves back`,
      );
    }
    if (next === undefined || offset === next) {
      return;
    }
    this.#rewind.set(partition, offset);
    this.#positions.set(partition, offset);
    this.#dropPending(partition);
    this.#seek(partition, offset);
    this.#wake();
  }

  /** Refuses a position at or past the partition's head as far as it is known. */
  #belowHead(partition: number, offset: bigint): void {
    const head = this.#heads.get(partition);
    const delivered = this.#positions.get(partition);
    if (head === undefined && delivered === undefined) {
      return;
    }
    const known =
      head !== undefined && delivered !== undefined ? (head > delivered ? head : delivered) : (head ?? delivered ?? 0n);
    if (offset >= known) {
      throw new EventStoreInvalidError(`position ${offset} is at or past the head ${known} of partition ${partition}`);
    }
  }

  /** Stops delivering without losing the place; assignment changes still come through. */
  pause(): void {
    if (this.#closed || this.#paused) {
      return;
    }
    this.#paused = true;
    this.#pausePartitions([...this.#announced]);
    this.#wake();
  }

  /** Delivers again from where the pause stopped. */
  resume(): void {
    if (this.#closed || !this.#paused) {
      return;
    }
    this.#paused = false;
    this.#resumePartitions([...this.#announced]);
    this.#wake();
  }

  /** The assigned segments, in segment order, with their positions, committed offsets and lag. */
  segments(): readonly SegmentStatus[] {
    if (this.#closed) {
      return [];
    }
    const statuses: SegmentStatus[] = [];
    for (const partition of [...this.#announced].sort((a, b) => a - b)) {
      const position = this.#positions.get(partition) ?? this.#committed.get(partition);
      const committed = max(this.#acked.get(partition), this.#committed.get(partition));
      const head = this.#heads.get(partition);
      const base = committed ?? position;
      statuses.push({
        segment: segmentOf(partition),
        position: position === undefined ? undefined : positionOf(position),
        committed: committed === undefined ? undefined : positionOf(committed),
        head: head === undefined ? undefined : positionOf(head),
        lag: head !== undefined && base !== undefined ? Number(head > base ? head - base : 0n) : undefined,
      });
    }
    return statuses.sort((a, b) => segmentOrder(a.segment, b.segment));
  }

  /** The latest trouble the subscription recovered from by itself, and clears it. */
  takeError(): string | undefined {
    const error = this.#error;
    this.#error = undefined;
    return error;
  }

  /** Leaves the group after flushing the acknowledgements. Idempotent. */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    clearInterval(this.#assignmentTimer);
    clearInterval(this.#statusTimer);
    this.#wake();
    this.#releaseDrain();
    await this.#commits;
    await this.#flush();
    await this.#stopConsumer();
  }

  /** One fetched record, held until the processor takes it. */
  async #eachMessage(payload: kafkaClient.KafkaJS.EachMessagePayload): Promise<void> {
    if (this.#closed || payload.topic !== this.#source) {
      return;
    }
    const message = payload.message;
    let offset: bigint;
    try {
      offset = parsePosition(message.offset);
    } catch {
      return; // an offset that is not one: nothing this add-on can deliver
    }
    const timestamp = Number(message.timestamp);
    this.#pending.push({
      partition: payload.partition,
      offset,
      key: message.key === null ? undefined : message.key.toString('utf8'),
      headers: deliveredHeaders(message.headers),
      payload: new Uint8Array(message.value ?? Buffer.alloc(0)),
      timestampMs: Number.isFinite(timestamp) && timestamp > 0 ? timestamp : 0,
    });
    this.#wake();
    if (this.#pending.length >= this.#config.maxPollRecords) {
      await this.#drain();
    }
  }

  /** Reads the client's assignment and queues the changes the processor has not seen. */
  #pollAssignment(): void {
    if (this.#closed) {
      return;
    }
    let current: Set<number>;
    try {
      current = new Set(
        this.#consumer
          .assignment()
          .filter((entry) => entry.topic === this.#source)
          .map((entry) => entry.partition),
      );
    } catch (error) {
      this.#recordError(`kafka: the assignment was not read: ${messageOf(error)}`);
      return;
    }
    // A record fetched for a partition this instance never announced and no longer holds is stale:
    // the next instance of the group reads it from the committed offset.
    for (let index = this.#pending.length - 1; index >= 0; index -= 1) {
      const partition = (this.#pending[index] as PendingRecord).partition;
      if (!this.#announced.has(partition) && !current.has(partition)) {
        this.#pending.splice(index, 1);
      }
    }
    this.#releaseDrain();
    const lost = [...this.#announced].filter((partition) => !current.has(partition)).sort((a, b) => a - b);
    const gained = [...current].filter((partition) => !this.#announced.has(partition)).sort((a, b) => a - b);
    if (!this.#firstAssignment && lost.length === 0 && gained.length === 0) {
      this.#firstAssignment = true;
      this.#changes.push({ kind: 'assigned', segments: [] });
      this.#wake();
      return;
    }
    this.#firstAssignment = true;
    if (lost.length > 0) {
      for (const partition of lost) {
        this.#announced.delete(partition);
        this.#positions.delete(partition);
        this.#acked.delete(partition);
        this.#committed.delete(partition);
        this.#heads.delete(partition);
        this.#rewind.delete(partition);
        this.#dropPending(partition);
      }
      this.#changes.push({ kind: 'revoked', segments: lost.map(segmentOf) });
    }
    if (lost.length > 0 || gained.length > 0) {
      for (const partition of gained) {
        this.#announced.add(partition);
      }
      this.#changes.push({ kind: 'assigned', segments: gained.map(segmentOf) });
      if (this.#paused && gained.length > 0) {
        this.#pausePartitions(gained);
      }
      this.#wake();
    }
  }

  /** Takes the next delivery whose partition is announced, in arrival order. */
  #take(): Delivery | undefined {
    for (let index = 0; index < this.#pending.length; index += 1) {
      const record = this.#pending[index] as PendingRecord;
      if (!this.#announced.has(record.partition)) {
        continue;
      }
      this.#pending.splice(index, 1);
      const target = this.#rewind.get(record.partition);
      if (target !== undefined) {
        if (record.offset < target) {
          index -= 1;
          continue; // fetched before the seek took effect
        }
        if (record.offset > target) {
          this.#seek(record.partition, target); // an old fetch overtook the sought record
          index -= 1;
          continue;
        }
        this.#rewind.delete(record.partition);
      }
      const next = this.#positions.get(record.partition);
      if (next !== undefined && record.offset < next) {
        index -= 1;
        continue; // a duplicate from an old fetch
      }
      this.#positions.set(record.partition, record.offset + 1n);
      this.#releaseDrain();
      return {
        kind: 'delivery',
        segment: segmentOf(record.partition),
        position: positionOf(record.offset),
        key: record.key,
        headers: record.headers,
        payload: record.payload,
        timestampMs: record.timestampMs,
      };
    }
    return undefined;
  }

  /** Commits `next` for `partition`, serialised with every other commit. */
  #commit(partition: number, next: bigint): Promise<void> {
    const run = this.#commits.then(() => this.#commitNow(partition, next));
    this.#commits = run.catch(() => undefined);
    return run;
  }

  async #commitNow(partition: number, next: bigint): Promise<void> {
    const deadline = Date.now() + this.#config.adminTimeout;
    for (;;) {
      if (!this.#announced.has(partition) || this.#closed) {
        return; // revoked meanwhile: the record comes again to the segment's next holder
      }
      try {
        await this.#consumer.commitOffsets([{ topic: this.#source, partition, offset: positionOf(next) }]);
        return;
      } catch (error) {
        if (!retriableCommit(error) || Date.now() >= deadline) {
          this.#recordError(`kafka: the acknowledgement was not committed: ${messageOf(error)}`);
          throw new EventStoreFailedError(`kafka: the group refused the acknowledgement: ${messageOf(error)}`, {
            cause: error,
          });
        }
        await delay(100);
      }
    }
  }

  /** Commits what was acknowledged of the partitions still held, best effort. */
  async #flush(): Promise<void> {
    const offsets = [...this.#acked]
      .filter(([partition]) => this.#announced.has(partition))
      .map(([partition, offset]) => ({ topic: this.#source, partition, offset: positionOf(offset) }));
    if (offsets.length === 0) {
      return;
    }
    try {
      await bounded(this.#consumer.commitOffsets(offsets), this.#config.adminTimeout, 'the acknowledged offsets');
    } catch (error) {
      this.#recordError(`kafka: the acknowledged offsets were not committed: ${messageOf(error)}`);
    }
  }

  /** Moves a partition's fetch position back. */
  #seek(partition: number, offset: bigint): void {
    try {
      this.#consumer.seek({ topic: this.#source, partition, offset: positionOf(offset) });
    } catch (error) {
      this.#recordError(`kafka: the seek to ${partition}/${offset} failed: ${messageOf(error)}`);
    }
  }

  #pausePartitions(partitions: readonly number[]): void {
    if (partitions.length === 0) {
      return;
    }
    try {
      this.#consumer.pause([{ topic: this.#source, partitions: [...partitions] }]);
    } catch (error) {
      this.#recordError(`kafka: the pause failed: ${messageOf(error)}`);
    }
  }

  #resumePartitions(partitions: readonly number[]): void {
    if (partitions.length === 0) {
      return;
    }
    try {
      this.#consumer.resume([{ topic: this.#source, partitions: [...partitions] }]);
    } catch (error) {
      this.#recordError(`kafka: the resume failed: ${messageOf(error)}`);
    }
  }

  #dropPending(partition: number): void {
    for (let index = this.#pending.length - 1; index >= 0; index -= 1) {
      if ((this.#pending[index] as PendingRecord).partition === partition) {
        this.#pending.splice(index, 1);
      }
    }
    this.#releaseDrain();
  }

  /** Refreshes the committed offsets and end offsets `segments()` reports, without blocking. */
  async #refreshStatus(): Promise<void> {
    if (this.#closed || this.#refreshing || this.#announced.size === 0) {
      return;
    }
    this.#refreshing = true;
    try {
      const [ends, committed] = await Promise.allSettled([
        this.#store.endOffsets(this.#source),
        this.#store.committedOffsets(this.#group, this.#source),
      ]);
      if (ends.status === 'fulfilled') {
        for (const [partition, head] of ends.value) {
          if (this.#announced.has(partition)) {
            this.#heads.set(partition, head);
          }
        }
      } else if (!this.#closed) {
        this.#recordError(`kafka: the end offsets were not read: ${messageOf(ends.reason)}`);
      }
      if (committed.status === 'fulfilled') {
        for (const [partition, offset] of committed.value) {
          if (this.#announced.has(partition)) {
            this.#committed.set(partition, offset);
          }
        }
      } else if (!this.#closed) {
        this.#recordError(`kafka: the committed offsets were not read: ${messageOf(committed.reason)}`);
      }
    } finally {
      this.#refreshing = false;
    }
  }

  /** Waits until an assignment change, a delivery or the close wakes this subscription. */
  #wait(): Promise<void> {
    return new Promise<void>((resolve) => {
      this.#waiters.push(resolve);
    });
  }

  /** Wakes every waiting `next()`. */
  #wake(): void {
    const waiters = this.#waiters.splice(0);
    for (const resolve of waiters) {
      resolve();
    }
  }

  /** Waits while the subscription holds the most records it will. */
  #drain(): Promise<void> {
    if (this.#closed || this.#pending.length < this.#config.maxPollRecords) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      this.#drainWaiters.push(resolve);
    });
  }

  /** Lets a blocked `eachMessage` go on once the processor took a record. */
  #releaseDrain(): void {
    if (this.#drainWaiters.length === 0) {
      return;
    }
    if (this.#closed || this.#pending.length < this.#config.maxPollRecords) {
      const waiters = this.#drainWaiters.splice(0);
      for (const resolve of waiters) {
        resolve();
      }
    }
  }

  #recordError(text: string): void {
    if (!this.#closed) {
      this.#error = text;
    }
  }

  async #stopConsumer(): Promise<void> {
    try {
      await this.#consumer.disconnect();
    } catch (error) {
      this.#recordError(`kafka: the subscription did not disconnect cleanly: ${messageOf(error)}`);
    }
  }
}

/** One fetched record, copied out of the client's buffers. */
interface PendingRecord {
  readonly partition: number;
  readonly offset: bigint;
  readonly key: string | undefined;
  readonly headers: Readonly<Record<string, string>>;
  readonly payload: Uint8Array;
  readonly timestampMs: number;
}

/** Validates the configuration and materialises every default. */
function resolve(config: KafkaConfig): ResolvedConfig {
  const bootstrapServers = (config.bootstrapServers ?? DEFAULT_BOOTSTRAP).trim();
  if (bootstrapServers === '') {
    throw new EventStoreInvalidError('the Kafka bootstrap servers are empty');
  }
  const clientId = (config.clientId ?? DEFAULT_CLIENT_ID).trim();
  if (clientId === '') {
    throw new EventStoreInvalidError('the Kafka client id is empty');
  }
  if (Buffer.byteLength(clientId, 'utf8') > MAX_CLIENT_ID_BYTES) {
    throw new EventStoreInvalidError(`the Kafka client id is longer than ${MAX_CLIENT_ID_BYTES} bytes`);
  }
  const requestTimeoutMs = config.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
  const sessionTimeoutMs = config.sessionTimeoutMs ?? DEFAULT_SESSION_TIMEOUT_MS;
  const maxPollRecords = config.maxPollRecords ?? DEFAULT_MAX_POLL_RECORDS;
  const statusRefresh = config.statusRefresh ?? DEFAULT_STATUS_REFRESH_MS;
  const adminTimeout = config.adminTimeout ?? DEFAULT_ADMIN_TIMEOUT_MS;
  if (!Number.isInteger(requestTimeoutMs) || requestTimeoutMs < 1) {
    throw new EventStoreInvalidError(
      `the Kafka request timeout must be at least ${durationText(1)}, was ${durationText(requestTimeoutMs)}`,
    );
  }
  if (!Number.isInteger(sessionTimeoutMs) || sessionTimeoutMs < 1) {
    throw new EventStoreInvalidError(
      `the Kafka session timeout must be at least ${durationText(1)}, was ${durationText(sessionTimeoutMs)}`,
    );
  }
  if (requestTimeoutMs <= sessionTimeoutMs) {
    throw new EventStoreInvalidError(
      `the Kafka request timeout (${durationText(requestTimeoutMs)}) must be longer than the session timeout (${durationText(sessionTimeoutMs)})`,
    );
  }
  if (!Number.isInteger(maxPollRecords) || maxPollRecords < 1) {
    throw new EventStoreInvalidError(
      `maxPollRecords (SNODRA_KAFKA_MAX_POLL_RECORDS) must be at least 1, was ${maxPollRecords}`,
    );
  }
  if (!Number.isInteger(statusRefresh) || statusRefresh < 1) {
    throw new EventStoreInvalidError(
      `statusRefresh (SNODRA_KAFKA_STATUS_REFRESH_MS) must be positive, was ${statusRefresh}`,
    );
  }
  if (!Number.isInteger(adminTimeout) || adminTimeout < 1) {
    throw new EventStoreInvalidError(
      `adminTimeout (SNODRA_KAFKA_ADMIN_TIMEOUT_MS) must be positive, was ${adminTimeout}`,
    );
  }

  const securityProtocol = enumValue(
    config.securityProtocol,
    'securityProtocol (SNODRA_KAFKA_SECURITY_PROTOCOL)',
    SECURITY_PROTOCOLS,
  );
  const saslMechanism = enumValue(config.saslMechanism, 'saslMechanism (SNODRA_KAFKA_SASL_MECHANISM)', SASL_MECHANISMS);
  const saslUsername = nonBlank(config.saslUsername);
  const saslPassword = nonBlank(config.saslPassword);
  const saslPasswordFile = nonBlank(config.saslPasswordFile);
  const tlsCaFile = nonBlank(config.tlsCaFile);
  const tlsClientCertFile = nonBlank(config.tlsClientCertFile);
  const tlsClientKeyFile = nonBlank(config.tlsClientKeyFile);

  // The incomplete pairs fail the startup naming the setting that is set and the one it needs.
  if (saslUsername !== undefined && saslPassword === undefined && saslPasswordFile === undefined) {
    throw new EventStoreInvalidError(
      'SNODRA_KAFKA_SASL_USERNAME needs SNODRA_KAFKA_SASL_PASSWORD or SNODRA_KAFKA_SASL_PASSWORD_FILE',
    );
  }
  if ((saslPassword !== undefined || saslPasswordFile !== undefined) && saslUsername === undefined) {
    const set = [
      ...(saslPassword === undefined ? [] : ['SNODRA_KAFKA_SASL_PASSWORD']),
      ...(saslPasswordFile === undefined ? [] : ['SNODRA_KAFKA_SASL_PASSWORD_FILE']),
    ].join(' and ');
    throw new EventStoreInvalidError(`${set} needs SNODRA_KAFKA_SASL_USERNAME`);
  }
  if (saslUsername !== undefined && saslMechanism === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_SASL_USERNAME needs SNODRA_KAFKA_SASL_MECHANISM');
  }
  if (tlsClientCertFile !== undefined && tlsClientKeyFile === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_TLS_CLIENT_CERT_FILE needs SNODRA_KAFKA_TLS_CLIENT_KEY_FILE');
  }
  if (tlsClientKeyFile !== undefined && tlsClientCertFile === undefined) {
    throw new EventStoreInvalidError('SNODRA_KAFKA_TLS_CLIENT_KEY_FILE needs SNODRA_KAFKA_TLS_CLIENT_CERT_FILE');
  }

  const password = saslPasswordFile === undefined ? saslPassword : readPasswordFile(saslPasswordFile);
  if (tlsCaFile !== undefined) requireFile(tlsCaFile, 'SNODRA_KAFKA_TLS_CA_FILE');
  if (tlsClientCertFile !== undefined) requireFile(tlsClientCertFile, 'SNODRA_KAFKA_TLS_CLIENT_CERT_FILE');
  if (tlsClientKeyFile !== undefined) requireFile(tlsClientKeyFile, 'SNODRA_KAFKA_TLS_CLIENT_KEY_FILE');

  const checked = checkClientOptions(config.options, 'kafka');
  const clashes: string[] = [];
  const clash = (variable: string, field: unknown, keys: readonly string[]): void => {
    if (field === undefined) return;
    for (const key of keys) {
      if (Object.hasOwn(checked, key)) {
        clashes.push(`${variable} and options[${JSON.stringify(key)}] are both set: set the client setting once`);
      }
    }
  };
  clash('SNODRA_KAFKA_SECURITY_PROTOCOL', securityProtocol, ['security.protocol']);
  clash('SNODRA_KAFKA_SASL_MECHANISM', saslMechanism, ['sasl.mechanism', 'sasl.mechanisms']);
  clash('SNODRA_KAFKA_SASL_USERNAME', saslUsername, ['sasl.username']);
  clash(saslPasswordFile !== undefined ? 'SNODRA_KAFKA_SASL_PASSWORD_FILE' : 'SNODRA_KAFKA_SASL_PASSWORD', password, [
    'sasl.password',
  ]);
  clash('SNODRA_KAFKA_TLS_CA_FILE', tlsCaFile, ['ssl.ca.location', 'ssl.ca.pem']);
  const certificateKeys = ['ssl.certificate.location', 'ssl.certificate.pem', 'ssl.key.location', 'ssl.key.pem'];
  clash('SNODRA_KAFKA_TLS_CLIENT_CERT_FILE', tlsClientCertFile, certificateKeys);
  clash('SNODRA_KAFKA_TLS_CLIENT_KEY_FILE', tlsClientKeyFile, certificateKeys);
  if (clashes.length > 0) {
    throw new EventStoreInvalidError(clashes.join('; '));
  }

  const options: Record<string, ClientOptionValue> = { ...checked };
  const put = (key: string, value: ClientOptionValue | undefined): void => {
    if (value !== undefined) options[key] = value;
  };
  put('security.protocol', securityProtocol);
  put('sasl.mechanism', saslMechanism);
  put('sasl.username', saslUsername);
  put('sasl.password', password);
  put('ssl.ca.location', tlsCaFile);
  put('ssl.certificate.location', tlsClientCertFile);
  put('ssl.key.location', tlsClientKeyFile);
  return {
    options: Object.freeze(options),
    bootstrapServers,
    clientId,
    requestTimeoutMs,
    sessionTimeoutMs,
    maxPollRecords,
    statusRefresh,
    adminTimeout,
  };
}

function nonBlank(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim();
  return trimmed === '' ? undefined : trimmed;
}

function enumValue<Value extends string>(
  value: string | undefined,
  setting: string,
  allowed: readonly Value[],
): Value | undefined {
  if (value === undefined) return undefined;
  const trimmed = value.trim().toUpperCase();
  if (trimmed === '') return undefined;
  if (!(allowed as readonly string[]).includes(trimmed)) {
    throw new EventStoreInvalidError(`${setting} must be one of ${allowed.join(', ')}, got ${JSON.stringify(value)}`);
  }
  return trimmed as Value;
}

/** The trimmed content of a password file, refusing an unreadable or empty one naming its variable. */
function readPasswordFile(path: string): string {
  let content: string;
  try {
    content = readFileSync(path, 'utf8').trim();
  } catch (error) {
    throw new EventStoreInvalidError(`SNODRA_KAFKA_SASL_PASSWORD_FILE ${path} cannot be read: ${messageOf(error)}`);
  }
  if (content === '') {
    throw new EventStoreInvalidError(`SNODRA_KAFKA_SASL_PASSWORD_FILE ${path} is empty: it must hold the password`);
  }
  return content;
}

/** Checks that a TLS file can be read, naming the setting (never its content). */
function requireFile(path: string, setting: string): void {
  try {
    readFileSync(path);
  } catch (error) {
    throw new EventStoreInvalidError(`${setting} ${path} cannot be read: ${messageOf(error)}`);
  }
}

/** `<client id>-<subscription>-<instance>`, cut to the bytes Kafka accepts. @internal */
export function clientIdOf(base: string, name: string, instance: number): string {
  const full = `${base}-${name}-${instance}`;
  const bytes = Buffer.from(full, 'utf8');
  if (bytes.length <= MAX_CLIENT_ID_BYTES) {
    return full;
  }
  return bytes.subarray(0, MAX_CLIENT_ID_BYTES).toString('utf8');
}

/** Whether `name` is a topic Kafka can have: 1 to 249 characters of `[a-zA-Z0-9._-]`. @internal */
export function validTopic(name: string): boolean {
  return name.length > 0 && name.length <= 249 && /^[a-zA-Z0-9._-]+$/.test(name) && name !== '.' && name !== '..';
}

/**
 * The record's headers by name, in a deterministic order: the other headers sorted by name, then
 * `type`, `id`, `timestamp` and `source`. The wire page says the official libraries do not agree
 * on the order and a reader looks a header up by its name, never by its place.
 */
function recordHeaders(headers: Readonly<Record<string, string>>): Record<string, Buffer> {
  const trailing: readonly string[] = [
    EVENT_HEADERS.type,
    EVENT_HEADERS.id,
    EVENT_HEADERS.timestamp,
    EVENT_HEADERS.source,
  ];
  const names = Object.keys(headers)
    .filter((name) => !trailing.includes(name))
    .sort();
  for (const name of trailing) {
    if (Object.hasOwn(headers, name)) {
      names.push(name);
    }
  }
  const record: Record<string, Buffer> = {};
  for (const name of names) {
    record[name] = Buffer.from(headers[name] ?? '', 'utf8');
  }
  return record;
}

/** The record's headers by name; a repeated name keeps its last value, as the contract does. */
function deliveredHeaders(headers: kafkaClient.KafkaJS.IHeaders | undefined): Record<string, string> {
  const delivered: Record<string, string> = {};
  for (const [name, value] of Object.entries(headers ?? {})) {
    const one = Array.isArray(value) ? value[value.length - 1] : value;
    if (one !== undefined) {
      delivered[name] = typeof one === 'string' ? one : one.toString('utf8');
    }
  }
  return delivered;
}

/** Whether a produce failure no retry can fix. */
function isPermanentPublishError(error: unknown): boolean {
  const code = (error as { code?: unknown } | undefined)?.code;
  return typeof code === 'number' && PERMANENT_PUBLISH_CODES.has(code);
}

/** Whether a commit failure may succeed on another try (a rebalance in progress, a timeout). @internal */
export function retriableCommit(error: unknown): boolean {
  const type = (error as { type?: unknown } | undefined)?.type;
  if (type === 'REBALANCE_IN_PROGRESS' || type === 'NOT_COORDINATOR_FOR_GROUP' || type === 'ILLEGAL_GENERATION') {
    return true;
  }
  const code = (error as { code?: unknown } | undefined)?.code;
  return (
    typeof code === 'number' &&
    (code === kafkaClient.KafkaJS.ErrorCodes.ERR__STATE || code === kafkaClient.KafkaJS.ErrorCodes.ERR__TIMED_OUT)
  );
}

/** The greater of two offsets, either of which may be unknown. */
function max(left: bigint | undefined, right: bigint | undefined): bigint | undefined {
  if (left === undefined) {
    return right;
  }
  if (right === undefined) {
    return left;
  }
  return left > right ? left : right;
}

/** An error's message, or the value itself as text. @internal */
export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** `call`'s outcome, or a failure naming `what` when it does not answer within `ms`. @internal */
export function bounded<Result>(call: Promise<Result>, ms: number, what: string): Promise<Result> {
  return new Promise<Result>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${what}: no answer within ${durationText(ms)}`)), ms);
    call.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/** Resolves after `ms`. */
function delay(ms: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}
