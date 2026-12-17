/**
 * The RabbitMQ Streams event store: a super stream for the events, one consumer name per processor.
 *
 * On RabbitMQ Streams a source is a super stream (`snodra.events`, partition streams
 * `snodra.events-0` to `-N`, created by the infrastructure); a source that is a plain stream (the
 * dead-letter stream `snodra.events.dlt`) is read and written as one partition. A segment is the
 * partition stream's suffix after `<source>-` (`3`), `0` for a plain stream; a position is the
 * offset in decimal.
 *
 * The layout on the wire is the one every Snodra library writes
 * (<https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules>):
 *
 * - one AMQP 1.0 message per event, published with protocol version 1, no sub-entry batching and
 *   no compression: exactly one `data` section (the JSON payload), the event id as the string
 *   `properties.message-id`, the symbol `application/json` as `properties.content-type`, the key as
 *   the symbol-keyed message annotation `x-routing-key` (absent when the event has none), and every
 *   header an application property with a string value. The client writes an empty string as an
 *   AMQP null, so an event whose key is empty carries no annotation and a reader sees no key
 *   (SG-27); its routing still uses the empty key, as every other library does;
 * - the partition is the stream clients' hash routing: murmur3 x86_32 of the routing key's UTF-8
 *   bytes (the event's key, else its id), seed 104729, taken unsigned, modulo the partitions in the
 *   broker's order;
 * - a processor's subscription is the consumer name `<service>.<processor>` on every partition,
 *   with `single-active-consumer=true`, `name`, `super-stream=<source>` (absent on a plain stream)
 *   and `snodra-member=<a random id per instance>`;
 * - the offset stored per partition under the consumer name is the next offset to read (the
 *   acknowledged offset plus one), stored every 10 000 acknowledgements or 5 s and always on
 *   deactivation and close; a consumer with none starts at the first offset, and on activation it
 *   answers the broker's consumer update with the stored offset;
 * - a dead letter goes to the plain stream `<source>.dlt`;
 * - every connection of the store is named `snodra-messaging`.
 *
 * The store declares `browse`, `lag` and `native-dead-letter` (the library has no event browser
 * interface; `browse` is declared as the Kotlin capability set does, for streams another program
 * can read), and no `replay` yet, so `admin` throws `EventStoreUnsupportedError('replay')`. It
 * never creates or changes streams: the infrastructure does.
 *
 * The client is `rabbitmq-stream-js-client` 1.1.0, pure JavaScript, with the one patch
 * `src/client-patch.ts` carries: the client has no parameter for the `snodra-member` subscribe
 * property. `frameMax` and `heartbeat` are the client's `connect` options, not a bound on the
 * add-on's own frames.
 */

import { randomUUID, X509Certificate } from 'node:crypto';
import { readFileSync } from 'node:fs';
import {
  type Client,
  type Consumer,
  connect,
  type DeclareConsumerParams,
  Offset,
  type Publisher,
} from 'rabbitmq-stream-js-client';
import type { Message } from 'rabbitmq-stream-js-client/dist/publisher.js';
import { FrameSizeException } from 'rabbitmq-stream-js-client/dist/requests/frame_size_exception.js';
import type { SuperStreamConsumer } from 'rabbitmq-stream-js-client/dist/super_stream_consumer.js';
import {
  type Capability,
  ConfigurationError,
  type Delivery,
  type EventStore,
  type EventStoreAdmin,
  EventStoreFailedError,
  EventStoreInvalidError,
  EventStoreRejectedError,
  type EventStoreSubscription,
  EventStoreUnsupportedError,
  envDuration,
  envFlag,
  envInteger,
  envValue,
  type OutgoingEvent,
  type SegmentStatus,
  type SubscriptionEvent,
  type SubscriptionSpec,
  segmentOrder,
  durationText,
} from 'snodra-messaging';
import {
  type ConsumerUpdate,
  installClientPatch,
  observeConsumerUpdates,
  type PatchedDeclareConsumerParams,
} from './client-patch.js';
import {
  committedOffset,
  comparePositions,
  parsePosition,
  partitionFor,
  positionOf,
  routingKey,
  SINGLE_SEGMENT,
  segmentOf,
} from './routing.js';

/** The name this add-on reports as the processors' event store. */
const NAME = 'rabbitmq-streams';

/** The connection name every store connection carries (the wire rules name it). */
const STORE_CONNECTION = 'snodra-messaging';

/** The subscribe property that tells the instances of one subscription apart. */
const MEMBER_PROPERTY = 'snodra-member';

/** The message annotation that carries the event's key (absent for an unkeyed event). */
const KEY_ANNOTATION = 'x-routing-key';

/** The content type every event message carries. */
const CONTENT_TYPE = 'application/json';

const DEFAULT_HOST = 'rabbitmq';
const DEFAULT_PORT = 5552;
const DEFAULT_TLS_PORT = 5551;
const DEFAULT_VIRTUAL_HOST = '/';
const DEFAULT_USERNAME = 'guest';
const DEFAULT_PASSWORD = 'guest';

const DEFAULT_OFFSET_STORE_MESSAGES = 10_000;
const DEFAULT_OFFSET_STORE_INTERVAL_MS = 5_000;
const DEFAULT_CONFIRM_TIMEOUT_MS = 30_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 10_000;
const DEFAULT_STATUS_REFRESH_MS = 5_000;
const DEFAULT_MANAGEMENT_TIMEOUT_MS = 5_000;
const DEFAULT_FRAME_MAX = 1_048_576;
const DEFAULT_HEARTBEAT = 30;

/** The deliveries a partition buffers before the client's handler waits. */
const READY_LIMIT = 1_000;

/** How long a subscription active on no partition waits before its first, empty assignment. */
const FIRST_SETTLE_MS = 1_000;

/** The publish refusals no retry can fix. */
const ACCESS_REFUSED = 16;
const FRAME_TOO_LARGE = 14;

/** The stream responses the add-on reads. */
const STREAM_DOES_NOT_EXIST = 2;
const NO_OFFSET = 19;

/** The capabilities the level-2 store offers: browse, lag and the `<source>.dlt` destination. */
const CAPABILITIES: ReadonlySet<Capability> = new Set<Capability>(['browse', 'lag', 'native-dead-letter']);

/** How the store reaches RabbitMQ, and the add-on's own bounds. */
export interface RabbitMQConfig {
  /** The nodes as `host` or `host:port` entries, tried in order; `['rabbitmq']` when absent. */
  readonly hosts?: readonly string[];
  /** The port of a host given without one; 5552, or 5551 with `tls`. */
  readonly port?: number;
  /** The virtual host (`'/'`). */
  readonly virtualHost?: string;
  /** The user (`guest`). */
  readonly username?: string;
  /** The password (`guest`); `passwordFile` wins and is read once, when the store is built. */
  readonly password?: string;
  readonly passwordFile?: string;
  /** TLS to every node, verified against `tlsCaFile` (required with TLS). */
  readonly tls?: boolean;
  /** The PEM CA certificates the nodes are verified against. */
  readonly tlsCaFile?: string;
  /** The hosts are a load balancer: connect through them until the needed node answers. */
  readonly loadBalancer?: boolean;
  /** Store a position every so many acknowledgements (10 000). */
  readonly offsetStoreMessages?: number;
  /** Or this often, whichever comes first (5 000 ms). */
  readonly offsetStoreInterval?: number;
  /** The longest a publish waits for the broker's confirm (30 000 ms). */
  readonly confirmTimeout?: number;
  /** The management API's root without credentials, read for the level-3 reset only. */
  readonly managementUrl?: string;
  readonly managementUsername?: string;
  readonly managementPassword?: string;
  readonly managementPasswordFile?: string;
  readonly managementCaFile?: string;
  /** How long one management call may take (5 000 ms). */
  readonly managementTimeout?: number;
  /** How long one request to a node may take (10 000 ms). */
  readonly requestTimeout?: number;
  /** How often `segments()`'s committed offset is refreshed from the broker (5 000 ms). */
  readonly statusRefresh?: number;
  /** The largest frame a node accepts (1 048 576), the client's `connect` option. */
  readonly frameMax?: number;
  /** The heartbeat in seconds (30), the client's `connect` option. */
  readonly heartbeat?: number;
}

/** The validated configuration, every default materialised. */
interface ResolvedConfig {
  readonly hosts: readonly string[];
  readonly port: number;
  readonly virtualHost: string;
  readonly username: string;
  readonly password: string;
  readonly tls: boolean;
  /** The PEM the nodes are verified against, read and checked at construction. */
  readonly tlsCa: string | undefined;
  readonly loadBalancer: boolean;
  readonly offsetStoreMessages: number;
  readonly offsetStoreInterval: number;
  readonly confirmTimeout: number;
  readonly managementUrl: string | undefined;
  readonly managementUsername: string | undefined;
  readonly managementPassword: string | undefined;
  readonly managementCaFile: string | undefined;
  readonly managementTimeout: number;
  readonly requestTimeout: number;
  readonly statusRefresh: number;
  readonly frameMax: number;
  readonly heartbeat: number;
}

/** A source's layout: its partition streams and their segments, in the broker's order. */
interface Layout {
  /** Whether the source is a super stream (`false`: one plain stream). */
  readonly superStream: boolean;
  readonly streams: readonly string[];
  readonly segments: readonly string[];
}

/** The configuration from the environment: the `SNODRA_RABBITMQ_*` variables every add-on reads. */
export function rabbitmqConfigFromEnv(env: NodeJS.ProcessEnv = process.env): RabbitMQConfig {
  try {
    return readRabbitMQConfigFromEnv(env);
  } catch (error) {
    if (error instanceof ConfigurationError) {
      throw new EventStoreInvalidError(error.message);
    }
    throw error;
  }
}

function readRabbitMQConfigFromEnv(env: NodeJS.ProcessEnv): RabbitMQConfig {
  const hosts = (envValue(env, 'SNODRA_RABBITMQ_HOSTS') ?? '')
    .split(',')
    .map((host) => host.trim())
    .filter((host) => host !== '');
  return {
    hosts: hosts.length === 0 ? [DEFAULT_HOST] : hosts,
    port: envInteger(env, 'SNODRA_RABBITMQ_PORT', 1, 65535),
    virtualHost: envValue(env, 'SNODRA_RABBITMQ_VIRTUAL_HOST') ?? DEFAULT_VIRTUAL_HOST,
    username: envValue(env, 'SNODRA_RABBITMQ_USERNAME') ?? DEFAULT_USERNAME,
    password: envValue(env, 'SNODRA_RABBITMQ_PASSWORD') ?? DEFAULT_PASSWORD,
    passwordFile: envValue(env, 'SNODRA_RABBITMQ_PASSWORD_FILE'),
    tls: envFlag(env, 'SNODRA_RABBITMQ_TLS') ?? false,
    tlsCaFile: envValue(env, 'SNODRA_RABBITMQ_TLS_CA_FILE'),
    loadBalancer: envFlag(env, 'SNODRA_RABBITMQ_LOAD_BALANCER') ?? false,
    offsetStoreMessages: envInteger(env, 'SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES', 1, 0x7fffffff),
    offsetStoreInterval: envDuration(env, 'SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS', {
      min: 1,
      max: 0x7fffffff,
      what: 'must be positive',
    }),
    confirmTimeout: envDuration(env, 'SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS', {
      min: 1,
      max: 0x7fffffff,
      what: 'must be positive',
    }),
    requestTimeout: envDuration(env, 'SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS', {
      min: 1,
      max: 0x7fffffff,
      what: 'must be positive',
    }),
    statusRefresh: envDuration(env, 'SNODRA_RABBITMQ_STATUS_REFRESH_MS', {
      min: 1,
      max: 0x7fffffff,
      what: 'must be positive',
    }),
    managementUrl: envValue(env, 'SNODRA_RABBITMQ_MANAGEMENT_URL'),
    managementUsername: envValue(env, 'SNODRA_RABBITMQ_MANAGEMENT_USERNAME'),
    managementPassword: envValue(env, 'SNODRA_RABBITMQ_MANAGEMENT_PASSWORD'),
    managementPasswordFile: envValue(env, 'SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE'),
    managementCaFile: envValue(env, 'SNODRA_RABBITMQ_MANAGEMENT_CA_FILE'),
    managementTimeout: envDuration(env, 'SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS', {
      min: 1,
      max: 0x7fffffff,
      what: 'must be positive',
    }),
  };
}

/** Creates the RabbitMQ Streams event store. The store connects on its first call. */
export function rabbitmq(config: RabbitMQConfig = {}): RabbitMQEventStore {
  return new RabbitMQEventStore(config);
}

/** The RabbitMQ Streams event store. */
export class RabbitMQEventStore implements EventStore {
  readonly name = NAME;
  readonly capabilities = CAPABILITIES;
  readonly #config: ResolvedConfig;
  #client: Promise<Client> | undefined;
  #closed = false;
  readonly #layouts = new Map<string, Layout>();
  readonly #publishers = new Map<string, Promise<Publisher>>();
  /** The publish confirms waited for, by `<publisher>:<publishing id>`: two publishers on one
   * connection number their records separately. */
  readonly #confirms = new Map<string, Deferred<void>>();
  /** The consumer-update handlers by `<connection>:<subscription>`. */
  readonly #handlers = new Map<string, (update: ConsumerUpdate) => void>();
  /** The updates that arrived before their consumer was registered. */
  readonly #early = new Map<string, ConsumerUpdate[]>();

  constructor(config: RabbitMQConfig = {}) {
    this.#config = resolve(config);
  }

  /** Whether the store declares `capability`; at level 2 it declares `lag` and `native-dead-letter`. */
  supports(capability: Capability): boolean {
    return this.capabilities.has(capability);
  }

  /**
   * Appends `event` to its source's partition and returns once the broker confirmed it. A blank
   * source, a message over the frame limit or a refused authorization is
   * `EventStoreRejectedError` (the relay gives it up at once); any other failure is
   * `EventStoreFailedError` (another try may succeed).
   */
  async publish(event: OutgoingEvent): Promise<void> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    if (event.source === '') {
      throw new EventStoreInvalidError('the event has no source');
    }
    const layout = await this.#layout(event.source);
    const partition = partitionFor(routingKey(event.key, event.id), layout.streams.length);
    const stream = layout.streams[partition] as string;
    const publisher = await this.#publisher(stream);
    const payload = Buffer.from(event.payload);
    const options = messageOptions(event);
    let publishingId: bigint;
    try {
      ({ publishingId } = await publisher.send(payload, options));
    } catch (error) {
      // A message the frame refuses never reached the broker and leaves the publisher healthy;
      // any other failure may have ended the connection, so the next publish declares it again.
      if (!(error instanceof FrameSizeException)) {
        this.#publishers.delete(stream);
      }
      throw publishError(error);
    }
    const key = confirmKey(publisher, publishingId);
    const confirmed = deferred<void>();
    this.#confirms.set(key, confirmed);
    try {
      await bounded(confirmed.promise, this.#config.confirmTimeout, 'the publish confirm');
    } catch (error) {
      this.#confirms.delete(key);
      throw error instanceof EventStoreFailedError ? error : publishError(error);
    }
  }

  /**
   * Joins `spec` as one more instance: one single-active consumer per partition stream, the
   * consumer name `spec.name` on every one of them, and this instance's `snodra-member` id.
   */
  async subscribe(spec: SubscriptionSpec): Promise<EventStoreSubscription> {
    if (this.#closed) {
      throw new EventStoreFailedError('the event store is closed');
    }
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    const layout = await this.#layout(spec.source);
    const client = await this.#connected();
    const subscription = new RabbitSubscription(this, spec, layout, randomUUID(), this.#config);
    await subscription.start(client);
    return subscription;
  }

  // TODO(spec-gap): SG-32 — the pinned client cannot obtain a chunk's timestamp or a stream's bounds,
  // so the add-on declares no `replay`; `admin()` throws EventStoreUnsupportedError('replay').
  /** The reset side of `spec`: unsupported (SG-32 — no replay at level 3). */
  admin(spec: SubscriptionSpec): EventStoreAdmin {
    if (spec.name === '' || spec.source === '') {
      throw new EventStoreInvalidError('a subscription needs a name and a source');
    }
    throw new EventStoreUnsupportedError('replay');
  }

  /** Decimal offsets by value of any length; text that is not an offset after every offset. */
  compare(a: string, b: string): number {
    return comparePositions(a, b);
  }

  /**
   * Releases the publishers and the client. The subscriptions are the caller's to close; `close`
   * is idempotent and does not close them.
   */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    for (const confirmed of this.#confirms.values()) {
      confirmed.reject(new EventStoreFailedError('the event store is closed'));
    }
    this.#confirms.clear();
    const publishers = [...this.#publishers.values()];
    this.#publishers.clear();
    for (const pending of publishers) {
      await pending.then((publisher) => publisher.close()).catch(() => undefined);
    }
    const client = this.#client;
    this.#client = undefined;
    if (client !== undefined) {
      await client.then((connected) => connected.close()).catch(() => undefined);
    }
  }

  /** The source's layout, read once and kept: the infrastructure creates and names the streams. */
  async #layout(source: string): Promise<Layout> {
    const cached = this.#layouts.get(source);
    if (cached !== undefined) {
      return cached;
    }
    const client = await this.#connected();
    // A partitions query that fails is not cached: the metadata below then answers "does not
    // exist" for a super stream, so nothing wrong is remembered and the call fails as `failed`
    // (the relay and the core retry). A successful layout is kept: the infrastructure creates and
    // names the streams, and a partition added later is read once the subscription is made again.
    let partitions: string[] = [];
    try {
      partitions = await bounded(
        client.queryPartitions({ superStream: source }),
        this.#config.requestTimeout,
        `the partitions of ${source}`,
      );
    } catch {
      partitions = [];
    }
    if (partitions.length > 0) {
      const layout: Layout = {
        superStream: true,
        streams: partitions,
        segments: partitions.map((stream) => segmentOf(source, stream)),
      };
      this.#layouts.set(source, layout);
      return layout;
    }
    const [metadata] = await bounded(
      client.queryMetadata({ streams: [source] }),
      this.#config.requestTimeout,
      `the metadata of ${source}`,
    );
    if (metadata === undefined || metadata.responseCode === STREAM_DOES_NOT_EXIST) {
      throw new EventStoreFailedError(`rabbitmq: the source ${JSON.stringify(source)} does not exist`);
    }
    const layout: Layout = { superStream: false, streams: [source], segments: [SINGLE_SEGMENT] };
    this.#layouts.set(source, layout);
    return layout;
  }

  /** The client, connected on first use; every node of the configuration is tried in order. */
  #connected(): Promise<Client> {
    if (this.#closed) {
      return Promise.reject(new EventStoreFailedError('the event store is closed'));
    }
    if (this.#client === undefined) {
      const pending = this.#connect();
      this.#client = pending;
      pending.catch(() => {
        if (this.#client === pending) {
          this.#client = undefined;
        }
      });
    }
    return this.#client;
  }

  async #connect(): Promise<Client> {
    installClientPatch();
    const ssl = this.#config.tls ? { ca: this.#config.tlsCa, rejectUnauthorized: true } : undefined;
    let lastError: unknown;
    for (const host of this.#config.hosts) {
      const { hostname, port } = addressOf(host, this.#config.port);
      try {
        // TODO(spec-gap): SG-29 — the client picks a replica for a consumer, so the subscription's
        // offsets are read and written on whichever node it sits on, not on the leader's.
        const client = await connect({
          hostname,
          port,
          username: this.#config.username,
          password: this.#config.password,
          vhost: this.#config.virtualHost,
          frameMax: this.#config.frameMax,
          heartbeat: this.#config.heartbeat,
          connectionName: STORE_CONNECTION,
          ...(ssl === undefined ? {} : { ssl }),
          ...(this.#config.loadBalancer ? { addressResolver: { enabled: true as const } } : {}),
        });
        observeConsumerUpdates(client, (update) => this.#onConsumerUpdate(update));
        return client;
      } catch (error) {
        lastError = error;
      }
    }
    throw new EventStoreFailedError(
      `rabbitmq: no node answered (${this.#config.hosts.join(', ')}): ${messageOf(lastError)}`,
      { cause: lastError },
    );
  }

  /** The publisher of one partition stream, declared without a producer name (no deduplication). */
  #publisher(stream: string): Promise<Publisher> {
    const cached = this.#publishers.get(stream);
    if (cached !== undefined) {
      return cached;
    }
    const pending = this.#declarePublisher(stream);
    this.#publishers.set(stream, pending);
    pending.catch(() => {
      if (this.#publishers.get(stream) === pending) {
        this.#publishers.delete(stream);
      }
    });
    return pending;
  }

  async #declarePublisher(stream: string): Promise<Publisher> {
    const client = await this.#connected();
    const publisher = await bounded(
      client.declarePublisher({ stream }),
      this.#config.requestTimeout,
      `the publisher of ${stream}`,
    );
    publisher.on('publish_confirm', (code, publishingIds) => {
      for (const id of publishingIds) {
        const key = confirmKey(publisher, id);
        const confirmed = this.#confirms.get(key);
        if (confirmed === undefined) {
          continue;
        }
        this.#confirms.delete(key);
        if (code === null) {
          confirmed.resolve();
        } else if (code === ACCESS_REFUSED || code === FRAME_TOO_LARGE) {
          confirmed.reject(new EventStoreRejectedError(`rabbitmq: the broker refused the event with code ${code}`));
        } else {
          confirmed.reject(new EventStoreFailedError(`rabbitmq: the broker refused the event with code ${code}`));
        }
      }
    });
    return publisher;
  }

  /** Routes one consumer update to its subscription, or keeps it for one that is still joining. */
  #onConsumerUpdate(update: ConsumerUpdate): void {
    const key = consumerKey(update.connectionId, update.subscriptionId);
    const handler = this.#handlers.get(key);
    if (handler !== undefined) {
      handler(update);
      return;
    }
    const pending = this.#early.get(key);
    if (pending === undefined) {
      this.#early.set(key, [update]);
    } else {
      pending.push(update);
    }
  }

  /**
   * Registers a subscription's consumer and returns the updates that arrived before it: the
   * broker sends a consumer update right after the subscribe response, often in the same read.
   * @internal
   */
  registerConsumer(
    connectionId: string,
    subscriptionId: number,
    handler: (update: ConsumerUpdate) => void,
  ): readonly ConsumerUpdate[] {
    const key = consumerKey(connectionId, subscriptionId);
    this.#handlers.set(key, handler);
    const pending = this.#early.get(key) ?? [];
    this.#early.delete(key);
    return pending;
  }

  /** Forgets a consumer that closed. @internal */
  forgetConsumer(connectionId: string, subscriptionId: number): void {
    const key = consumerKey(connectionId, subscriptionId);
    this.#handlers.delete(key);
    this.#early.delete(key);
  }

  /** The offset stored for `reference` on `stream`, or undefined when none is. @internal */
  async storedOffset(stream: string, reference: string): Promise<bigint | undefined> {
    const client = await this.#connected();
    try {
      return await bounded(
        client.queryOffset({ stream, reference }),
        this.#config.requestTimeout,
        `the stored offset of ${stream}`,
      );
    } catch (error) {
      if (responseCodeOf(error) === NO_OFFSET) {
        return undefined;
      }
      throw new EventStoreFailedError(`rabbitmq: the stored offset of ${stream}: ${messageOf(error)}`, {
        cause: error,
      });
    }
  }

  /** What the subscription needs of the configuration. @internal */
  get settings(): ResolvedConfig {
    return this.#config;
  }
}

/** One instance's subscription of a processor: a single active consumer per partition stream. */
class RabbitSubscription implements EventStoreSubscription {
  readonly #store: RabbitMQEventStore;
  readonly #spec: SubscriptionSpec;
  readonly #layout: Layout;
  readonly #member: string;
  readonly #config: ResolvedConfig;
  readonly #parts: Part[] = [];
  readonly #changes: SubscriptionEvent[] = [];
  readonly #waiters: Array<() => void> = [];
  readonly #drainWaiters: Array<() => void> = [];
  #paused = false;
  #closed = false;
  #announced = false;
  #error: string | undefined;
  #broken: string | undefined;
  #settle: NodeJS.Timeout | undefined;
  #status: NodeJS.Timeout | undefined;
  #offsetTimer: NodeJS.Timeout | undefined;
  #turn = 0;

  constructor(
    store: RabbitMQEventStore,
    spec: SubscriptionSpec,
    layout: Layout,
    member: string,
    config: ResolvedConfig,
  ) {
    this.#store = store;
    this.#spec = spec;
    this.#layout = layout;
    this.#member = member;
    this.#config = config;
  }

  /** Declares one consumer per partition stream; the broker's activations follow in the background. */
  async start(client: Client): Promise<void> {
    try {
      for (const [index, stream] of this.#layout.streams.entries()) {
        const segment = this.#layout.segments[index] as string;
        const part = new Part(segment, stream);
        this.#parts.push(part);
        const params: PatchedDeclareConsumerParams = {
          stream,
          offset: Offset.first(),
          singleActive: true,
          consumerRef: this.#spec.name,
          consumerUpdateListener: () => this.#answerUpdate(part),
          properties: { [MEMBER_PROPERTY]: this.#member },
          connectionClosedListener: (hadError) =>
            this.#fail(`rabbitmq: the connection to ${stream} closed${hadError ? ' with an error' : ''}`),
        };
        // The client's default credit policy (one credit, granted when a chunk completes) keeps a
        // partition to one chunk in flight, so its messages are handled in order and `#enqueue`
        // never has to drop a record that overtook another (N-4). The add-on sets no policy.
        const consumer = await bounded(
          client.declareConsumer(
            params as DeclareConsumerParams,
            (message) => this.#onMessage(part, message),
            this.#layout.superStream
              ? ({ superStream: this.#spec.source } as unknown as SuperStreamConsumer)
              : undefined,
          ),
          this.#config.requestTimeout,
          `the consumer of ${stream}`,
        );
        part.attach(consumer, consumer.getConnectionInfo().id);
        const pending = this.#store.registerConsumer(part.connectionId as string, consumer.consumerId, (update) => {
          part.pendingActive = update.active;
        });
        const last = pending[pending.length - 1];
        if (last !== undefined) {
          await this.#applyUpdate(part, last.active);
        }
        this.#enqueueEarly(part);
      }
    } catch (error) {
      await this.#abandon();
      throw error instanceof EventStoreFailedError
        ? error
        : new EventStoreFailedError(
            `rabbitmq: the subscription ${JSON.stringify(this.#spec.name)} could not join: ${messageOf(error)}`,
            { cause: error },
          );
    }
    this.#settle = setTimeout(() => this.#settleFirst(), FIRST_SETTLE_MS);
    this.#settle.unref();
    this.#status = setInterval(() => void this.#refreshStatus(), this.#config.statusRefresh);
    this.#status.unref();
    this.#offsetTimer = setInterval(() => void this.#storePending(), this.#config.offsetStoreInterval);
    this.#offsetTimer.unref();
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
      if (this.#broken !== undefined) {
        throw new EventStoreFailedError(this.#broken);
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
   * Acknowledges the delivery at `position` of `segment` and every earlier one: the stored offset
   * becomes the next one to read, written every 10 000 acknowledgements, every 5 s and at close.
   */
  async ack(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const offset = parsePosition(position);
    const next = committedOffset(position);
    const part = this.#part(segment);
    if (part === undefined || !part.active) {
      return;
    }
    this.#belowHead(part, offset);
    if (part.acked !== undefined && part.acked >= next) {
      return;
    }
    if (part.stored !== undefined && offset < part.stored) {
      return;
    }
    part.acked = next;
    part.inflight = part.inflight.filter((delivery) => parsePosition(delivery.position) > offset);
    part.unstored += 1;
    const due =
      part.unstored >= this.#config.offsetStoreMessages ||
      Date.now() - part.lastStoreMs >= this.#config.offsetStoreInterval;
    if (due) {
      part.unstored = 0;
      part.lastStoreMs = Date.now();
      await this.#storeOffset(part, next);
    }
  }

  /**
   * Hands the delivery at `position` of `segment` and the segment's later deliveries out again,
   * without leaving the subscription.
   */
  async redeliver(segment: string, position: string): Promise<void> {
    if (this.#closed) {
      throw new EventStoreInvalidError('the subscription is closed');
    }
    const from = parsePosition(position);
    const part = this.#part(segment);
    if (part === undefined || !part.active) {
      return;
    }
    this.#belowHead(part, from);
    const nextPosition =
      part.ready.length > 0
        ? parsePosition((part.ready[0] as Delivery).position)
        : part.inflight.length > 0
          ? parsePosition((part.inflight[0] as Delivery).position)
          : part.next;
    if (nextPosition !== undefined && from > nextPosition) {
      throw new EventStoreInvalidError(
        `position ${from} is ahead of the next position ${nextPosition} of segment ${segment}: a redelivery only moves back`,
      );
    }
    if (nextPosition !== undefined && from === nextPosition) {
      return;
    }
    const again = part.inflight.filter((delivery) => parsePosition(delivery.position) >= from);
    part.inflight = part.inflight.filter((delivery) => parsePosition(delivery.position) < from);
    if (again.length > 0) {
      part.ready = [...again, ...part.ready];
    }
    this.#wake();
  }

  /** Refuses a position at or past the segment's head as far as this subscription knows it. */
  #belowHead(part: Part, offset: bigint): void {
    let known = 0n;
    for (const value of [part.head, part.handed, part.next]) {
      if (value !== undefined && value > known) known = value;
    }
    if (offset >= known) {
      throw new EventStoreInvalidError(
        `position ${offset} is at or past the head ${known} of segment ${part.segment}`,
      );
    }
  }

  /** Stops delivering without losing the place; assignment changes still come through. */
  pause(): void {
    if (this.#closed || this.#paused) {
      return;
    }
    this.#paused = true;
    this.#wake();
  }

  /** Delivers again from where the pause stopped. */
  resume(): void {
    if (this.#closed || !this.#paused) {
      return;
    }
    this.#paused = false;
    this.#wake();
  }

  /** The active segments, in the hub's order, with positions, committed offsets, heads and lag. */
  segments(): readonly SegmentStatus[] {
    if (this.#closed) {
      return [];
    }
    const statuses: SegmentStatus[] = [];
    for (const part of this.#parts) {
      if (!part.active) {
        continue;
      }
      const first = part.ready[0];
      const position =
        first !== undefined ? first.position : part.next === undefined ? undefined : positionOf(part.next);
      const committed = part.acked ?? part.stored;
      const base = part.next ?? part.stored;
      const pending = part.ready.length + part.inflight.length;
      const ahead = part.head !== undefined && base !== undefined && part.head > base ? Number(part.head - base) : 0;
      statuses.push({
        segment: part.segment,
        position,
        committed: committed === undefined ? undefined : positionOf(committed),
        head: part.head === undefined ? undefined : positionOf(part.head),
        lag: pending + ahead,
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

  /** Leaves the subscription after flushing the acknowledgements. Idempotent. */
  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    clearTimeout(this.#settle);
    clearInterval(this.#status);
    clearInterval(this.#offsetTimer);
    this.#wake();
    this.#releaseDrain();
    for (const part of this.#parts) {
      if (part.acked !== undefined) {
        await this.#storeOffset(part, part.acked);
      }
      this.#store.forgetConsumer(part.connectionId ?? '', part.consumer?.consumerId ?? -1);
      const consumer = part.consumer;
      if (consumer !== undefined) {
        try {
          await bounded(consumer.close(), this.#config.requestTimeout, 'closing the consumer');
        } catch (error) {
          this.#recordError(`rabbitmq: the consumer of ${part.stream} did not close: ${messageOf(error)}`);
        }
      }
    }
  }

  /** Closes what a failed join opened, storing nothing. */
  async #abandon(): Promise<void> {
    this.#closed = true;
    clearTimeout(this.#settle);
    clearInterval(this.#status);
    clearInterval(this.#offsetTimer);
    this.#wake();
    this.#releaseDrain();
    for (const part of this.#parts) {
      if (part.connectionId !== undefined && part.consumer !== undefined) {
        this.#store.forgetConsumer(part.connectionId, part.consumer.consumerId);
      }
      const consumer = part.consumer;
      if (consumer !== undefined) {
        await consumer.close().catch(() => undefined);
      }
    }
  }

  /**
   * Answers the broker's consumer update: activate or deactivate, then the offset to read from.
   * The updates of one partition are answered one at a time, in the order the broker sent them: the
   * client emits them without awaiting, so a rapid activation and deactivation could otherwise
   * interleave around the stored-offset read. Each call takes its own update's flag first.
   */
  #answerUpdate(part: Part): Promise<Offset> {
    const active = part.pendingActive;
    part.pendingActive = undefined;
    const answer = part.answers.then(() => this.#answer(part, active));
    part.answers = answer.catch(() => undefined);
    return answer;
  }

  async #answer(part: Part, active: boolean | undefined): Promise<Offset> {
    let stored: bigint | undefined;
    if (active === undefined || !part.attached) {
      stored = await this.#store.storedOffset(part.stream, this.#spec.name).catch((error: unknown) => {
        this.#recordError(`rabbitmq: the stored offset of ${part.stream} was not read: ${messageOf(error)}`);
        return undefined;
      });
      part.earlyStored = stored;
    } else {
      stored = await this.#applyUpdate(part, active);
    }
    return stored === undefined ? Offset.first() : Offset.offset(stored);
  }

  /** Applies an activation or a deactivation, answering what the broker should read from. */
  async #applyUpdate(part: Part, active: boolean): Promise<bigint | undefined> {
    if (active) {
      // The offset the answer read before the consumer was registered, once: a later activation
      // reads the broker again, which another instance may have moved since.
      let stored = part.earlyStored;
      part.earlyStored = undefined;
      if (stored === undefined) {
        stored = await this.#store.storedOffset(part.stream, this.#spec.name).catch((error: unknown) => {
          this.#recordError(`rabbitmq: the stored offset of ${part.stream} was not read: ${messageOf(error)}`);
          return undefined;
        });
      }
      part.active = true;
      part.next = stored;
      part.acked = undefined;
      part.handed = undefined;
      part.stored = stored;
      part.ready = [];
      part.inflight = [];
      part.head = maxKnown(part.head, stored);
      part.unstored = 0;
      part.lastStoreMs = Date.now();
      this.#announced = true;
      this.#changes.push({ kind: 'assigned', segments: [part.segment] });
      this.#wake();
      return stored;
    }
    if (part.active) {
      part.active = false;
      part.handed = undefined;
      part.ready = [];
      part.inflight = [];
      this.#changes.push({ kind: 'revoked', segments: [part.segment] });
      this.#changes.push({ kind: 'assigned', segments: [] });
      this.#wake();
      if (part.acked !== undefined) {
        await this.#storeOffset(part, part.acked);
      }
    }
    return this.#store.storedOffset(part.stream, this.#spec.name).catch((error: unknown) => {
      this.#recordError(`rabbitmq: the stored offset of ${part.stream} was not read: ${messageOf(error)}`);
      return undefined;
    });
  }

  /** One delivered message: buffered until its consumer is registered, then queued for `next`. */
  async #onMessage(part: Part, message: Message): Promise<void> {
    if (!part.attached) {
      part.early.push(message);
      return;
    }
    this.#enqueue(part, message);
    await this.#drain();
  }

  /** Buffers a message for `next`, skipping what the subscription already delivered. */
  #enqueue(part: Part, message: Message): void {
    if (this.#closed || !part.active) {
      return;
    }
    const offset = message.offset;
    if (offset === undefined) {
      return;
    }
    if (part.next !== undefined && offset < part.next) {
      return;
    }
    part.ready.push(deliveryOf(part, offset, message));
    part.next = offset + 1n;
    part.handed = maxKnown(part.handed, part.next);
    part.head = maxKnown(part.head, part.next);
    this.#wake();
  }

  /** Queues the messages that arrived before the consumer was registered, in order. */
  #enqueueEarly(part: Part): void {
    const early = part.early.splice(0);
    for (const message of early) {
      this.#enqueue(part, message);
    }
  }

  /** Takes the next delivery, in turn across the active partitions. */
  #take(): Delivery | undefined {
    const count = this.#parts.length;
    for (let step = 0; step < count; step += 1) {
      const part = this.#parts[(this.#turn + step) % count] as Part;
      if (!part.active || part.ready.length === 0) {
        continue;
      }
      const delivery = part.ready.shift() as Delivery;
      part.inflight.push(delivery);
      this.#turn = (this.#turn + step + 1) % count;
      this.#releaseDrain();
      return delivery;
    }
    return undefined;
  }

  /** The first assignment of a subscription the broker gave no partition yet. */
  #settleFirst(): void {
    if (this.#closed || this.#announced) {
      return;
    }
    this.#announced = true;
    this.#changes.push({ kind: 'assigned', segments: [] });
    this.#wake();
  }

  /** Refreshes each active partition's committed offset from the broker, without blocking. */
  async #refreshStatus(): Promise<void> {
    if (this.#closed) {
      return;
    }
    for (const part of this.#parts) {
      if (!part.active || (part.acked !== undefined && part.acked > (part.stored ?? -1n))) {
        continue;
      }
      try {
        const stored = await this.#store.storedOffset(part.stream, this.#spec.name);
        if (!this.#closed && part.active) {
          part.stored = stored;
        }
      } catch (error) {
        this.#recordError(`rabbitmq: the stored offset of ${part.stream} was not read: ${messageOf(error)}`);
      }
    }
  }

  /** Writes the acknowledged offset of every active partition, every offset store interval. */
  async #storePending(): Promise<void> {
    if (this.#closed) {
      return;
    }
    for (const part of this.#parts) {
      if (!part.active || part.acked === undefined) {
        continue;
      }
      if (part.lastStored !== undefined && part.acked <= part.lastStored) {
        continue;
      }
      await this.#storeOffset(part, part.acked);
    }
  }

  /** Stores the offset `next` of `part`, never going backwards. */
  async #storeOffset(part: Part, next: bigint): Promise<void> {
    if (part.lastStored !== undefined && next <= part.lastStored) {
      return;
    }
    const consumer = part.consumer;
    if (consumer === undefined) {
      return;
    }
    try {
      await bounded(consumer.storeOffset(next), this.#config.requestTimeout, `storing the offset of ${part.stream}`);
      part.lastStored = next;
      part.stored = next;
    } catch (error) {
      this.#recordError(`rabbitmq: the offset of ${part.stream} was not stored: ${messageOf(error)}`);
    }
  }

  #part(segment: string): Part | undefined {
    for (const part of this.#parts) {
      if (part.segment === segment) {
        return part;
      }
    }
    return undefined;
  }

  /** Waits until a delivery, a change or the close wakes this subscription. */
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

  /** Waits while the subscription holds the most deliveries it will. */
  #drain(): Promise<void> {
    if (this.#closed || this.#buffered() < READY_LIMIT) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      this.#drainWaiters.push(resolve);
    });
  }

  /** Lets a blocked handler go on once the processor took a delivery. */
  #releaseDrain(): void {
    if (this.#drainWaiters.length === 0) {
      return;
    }
    if (this.#closed || this.#buffered() < READY_LIMIT) {
      const waiters = this.#drainWaiters.splice(0);
      for (const resolve of waiters) {
        resolve();
      }
    }
  }

  #buffered(): number {
    let total = 0;
    for (const part of this.#parts) {
      total += part.ready.length + part.inflight.length;
    }
    return total;
  }

  #fail(text: string): void {
    if (!this.#closed && this.#broken === undefined) {
      this.#broken = text;
      this.#error = text;
    }
    this.#wake();
  }

  #recordError(text: string): void {
    if (!this.#closed) {
      this.#error = text;
    }
  }
}

/** One partition stream of a subscription: its consumer and what it holds. */
class Part {
  readonly segment: string;
  readonly stream: string;
  consumer: Consumer | undefined;
  connectionId: string | undefined;
  /** The broker's latest update for this consumer, until the answer runs. */
  pendingActive: boolean | undefined;
  /** The offset the answer read before the consumer was registered. */
  earlyStored: bigint | undefined;
  /** The messages delivered before the consumer was registered. */
  readonly early: Message[] = [];
  active = false;
  next: bigint | undefined;
  acked: bigint | undefined;
  handed: bigint | undefined;
  stored: bigint | undefined;
  head: bigint | undefined;
  ready: Delivery[] = [];
  inflight: Delivery[] = [];
  unstored = 0;
  lastStoreMs = 0;
  lastStored: bigint | undefined;
  /** The last consumer update answered, so the next waits for it (N-3). */
  answers: Promise<unknown> = Promise.resolve();

  constructor(segment: string, stream: string) {
    this.segment = segment;
    this.stream = stream;
  }

  get attached(): boolean {
    return this.consumer !== undefined;
  }

  attach(consumer: Consumer, connectionId: string): void {
    this.consumer = consumer;
    this.connectionId = connectionId;
  }
}

/** A promise with its two outcomes, for the publish confirms. */
interface Deferred<Value> {
  readonly promise: Promise<Value>;
  readonly resolve: (value: Value) => void;
  readonly reject: (error: unknown) => void;
}

/** A deferred of `Value`, settled once. */
function deferred<Value>(): Deferred<Value> {
  let resolve!: (value: Value) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<Value>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

/** One delivery of `message` at `offset` of `part`'s segment. */
function deliveryOf(part: Part, offset: bigint, message: Message): Delivery {
  return {
    kind: 'delivery',
    segment: part.segment,
    position: positionOf(offset),
    key: keyOf(message),
    headers: headersOf(message),
    payload: new Uint8Array(message.content),
    timestampMs: timestampOf(message),
  };
}

/** The AMQP message options of `event`: the wire layout the other libraries read. */
function messageOptions(event: OutgoingEvent): {
  messageProperties: { messageId: string; contentType: string };
  applicationProperties: Record<string, string>;
  messageAnnotations?: Record<string, string>;
} {
  return {
    messageProperties: { messageId: event.id, contentType: CONTENT_TYPE },
    applicationProperties: { ...event.headers },
    // TODO(spec-gap): SG-27 — the client writes an empty string as an AMQP null, which a reader
    // sees as no key at all: an empty key travels as an absent annotation, never as a null one.
    ...(event.key === undefined || event.key === '' ? {} : { messageAnnotations: { [KEY_ANNOTATION]: event.key } }),
  };
}

/** The event's key: the `x-routing-key` annotation, as a string or a symbol. */
function keyOf(message: Message): string | undefined {
  const annotations = message.messageAnnotations as Record<string, unknown> | undefined;
  const value = annotations?.[KEY_ANNOTATION];
  return typeof value === 'string' ? value : undefined;
}

/** Every application property of `message`, by name, its value as text. */
function headersOf(message: Message): Record<string, string> {
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(message.applicationProperties ?? {})) {
    headers[name] = typeof value === 'string' ? value : String(value);
  }
  return headers;
}

// TODO(spec-gap): SG-28
/**
 * When the event store appended the event. The client discards a delivered chunk's own timestamp
 * (it keeps the messages only), so the event's `timestamp` header is the closest the add-on can
 * report: it is the publisher's record time, and it does not move when the event comes again.
 */
function timestampOf(message: Message): number {
  const header = headersOf(message).timestamp;
  const parsed = header === undefined ? Number.NaN : Date.parse(header);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : Date.now();
}

/** Maps a publish failure to the contract's two outcomes. */
function publishError(error: unknown): Error {
  if (error instanceof FrameSizeException) {
    return new EventStoreRejectedError(`rabbitmq: the event does not fit one frame: ${messageOf(error)}`, {
      cause: error,
    });
  }
  const code = responseCodeOf(error);
  if (code === ACCESS_REFUSED || code === FRAME_TOO_LARGE) {
    return new EventStoreRejectedError(`rabbitmq: the broker refused the event with code ${code}`, {
      cause: error,
    });
  }
  return new EventStoreFailedError(`rabbitmq: ${messageOf(error)}`, { cause: error });
}

/** The stream response code of an error, when it carries one. */
function responseCodeOf(error: unknown): number | undefined {
  const code = (error as { code?: unknown } | undefined)?.code;
  return typeof code === 'number' ? code : undefined;
}

/** Validates the configuration and materialises every default. */
function resolve(config: RabbitMQConfig): ResolvedConfig {
  const hosts = (config.hosts ?? [DEFAULT_HOST]).map((host) => host.trim()).filter((host) => host !== '');
  if (hosts.length === 0) {
    throw new EventStoreInvalidError('the RabbitMQ hosts are empty');
  }
  const tls = config.tls ?? false;
  const port = config.port ?? (tls ? DEFAULT_TLS_PORT : DEFAULT_PORT);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new EventStoreInvalidError(`the RabbitMQ port must be 1 to 65535, was ${port}`);
  }
  const tlsCaFile = blankToUndefined(config.tlsCaFile);
  if (tls && tlsCaFile === undefined) {
    throw new EventStoreInvalidError(
      'RabbitMQ TLS (SNODRA_RABBITMQ_TLS) needs tlsCaFile (SNODRA_RABBITMQ_TLS_CA_FILE): the nodes are verified against it, never trusted unverified',
    );
  }
  // Read and check the CA now, as the other official add-ons do: a file that is missing or holds no
  // certificate is a bad setting, never a raw read error out of publish or subscribe. Without TLS
  // the file is not read (a CA next to a plaintext connection changes nothing).
  const tlsCa = tls ? readCertificates(tlsCaFile as string) : undefined;
  const offsetStoreMessages = config.offsetStoreMessages ?? DEFAULT_OFFSET_STORE_MESSAGES;
  if (!Number.isInteger(offsetStoreMessages) || offsetStoreMessages < 1) {
    throw new EventStoreInvalidError(
      `the offset store messages (SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES) must be at least 1, was ${offsetStoreMessages}`,
    );
  }
  const positive = (value: number | undefined, fallback: number, what: string): number => {
    const resolved = value ?? fallback;
    if (!Number.isInteger(resolved) || resolved < 1) {
      throw new EventStoreInvalidError(`the RabbitMQ ${what} must be positive, was ${durationText(resolved)}`);
    }
    return resolved;
  };
  const heartbeat = config.heartbeat ?? DEFAULT_HEARTBEAT;
  if (!Number.isInteger(heartbeat) || heartbeat < 0) {
    throw new EventStoreInvalidError(`the RabbitMQ heartbeat must not be negative, was ${heartbeat}`);
  }
  const managementUrl = blankToUndefined(config.managementUrl)?.replace(/\/+$/, '');
  if (managementUrl !== undefined) {
    checkManagementUrl(managementUrl);
  }
  const username = blankToUndefined(config.username) ?? DEFAULT_USERNAME;
  const password =
    readPassword(blankToUndefined(config.password), config.passwordFile, 'SNODRA_RABBITMQ_PASSWORD_FILE') ??
    DEFAULT_PASSWORD;
  return {
    hosts,
    port,
    virtualHost: blankToUndefined(config.virtualHost) ?? DEFAULT_VIRTUAL_HOST,
    username,
    password,
    tls,
    tlsCa,
    loadBalancer: config.loadBalancer ?? false,
    offsetStoreMessages,
    offsetStoreInterval: positive(
      config.offsetStoreInterval,
      DEFAULT_OFFSET_STORE_INTERVAL_MS,
      'offset store interval (SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS)',
    ),
    confirmTimeout: positive(
      config.confirmTimeout,
      DEFAULT_CONFIRM_TIMEOUT_MS,
      'confirm timeout (SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS)',
    ),
    managementUrl,
    // The management API's login is the stream user's unless it is given (Go, Python and Rust
    // default it the same way). Its password file is read only with a URL: at level 2 the
    // management API is not called, and a missing file must not keep the service from starting.
    managementUsername: blankToUndefined(config.managementUsername) ?? username,
    managementPassword:
      readPassword(
        blankToUndefined(config.managementPassword),
        managementUrl === undefined ? undefined : config.managementPasswordFile,
        'SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE',
      ) ?? password,
    managementCaFile: blankToUndefined(config.managementCaFile),
    managementTimeout: positive(
      config.managementTimeout,
      DEFAULT_MANAGEMENT_TIMEOUT_MS,
      'management timeout (SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS)',
    ),
    requestTimeout: positive(
      config.requestTimeout,
      DEFAULT_REQUEST_TIMEOUT_MS,
      'request timeout (SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS)',
    ),
    statusRefresh: positive(
      config.statusRefresh,
      DEFAULT_STATUS_REFRESH_MS,
      'status refresh (SNODRA_RABBITMQ_STATUS_REFRESH_MS)',
    ),
    frameMax: positive(config.frameMax, DEFAULT_FRAME_MAX, 'frame max'),
    heartbeat,
  };
}

/** Refuses a management URL that is not `http(s)://host[:port]` or that carries credentials. */
function checkManagementUrl(url: string): void {
  let parsed: URL;
  try {
    parsed = new URL(url);
  } catch {
    throw new EventStoreInvalidError('the management URL (SNODRA_RABBITMQ_MANAGEMENT_URL) must be http(s)://host:port');
  }
  if (parsed.username !== '' || parsed.password !== '') {
    throw new EventStoreInvalidError(
      'the management URL (SNODRA_RABBITMQ_MANAGEMENT_URL) must not carry credentials: set managementUsername and managementPassword (SNODRA_RABBITMQ_MANAGEMENT_USERNAME, SNODRA_RABBITMQ_MANAGEMENT_PASSWORD)',
    );
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new EventStoreInvalidError('the management URL (SNODRA_RABBITMQ_MANAGEMENT_URL) must be http(s)://host:port');
  }
}

/** `host` as `(host, port)`: a host without a port takes `fallback`, IPv6 in brackets. */
function addressOf(host: string, fallback: number): { hostname: string; port: number } {
  if (host.startsWith('[')) {
    const end = host.indexOf(']');
    if (end !== -1) {
      const name = host.slice(1, end);
      const rest = host.slice(end + 1);
      if (rest.startsWith(':') && /^[0-9]+$/.test(rest.slice(1))) {
        return { hostname: name, port: Number(rest.slice(1)) };
      }
      return { hostname: name, port: fallback };
    }
  }
  const separator = host.lastIndexOf(':');
  if (separator > 0 && host.indexOf(':') === separator) {
    const maybePort = host.slice(separator + 1);
    if (/^[0-9]+$/.test(maybePort)) {
      return { hostname: host.slice(0, separator), port: Number(maybePort) };
    }
  }
  return { hostname: host, port: fallback };
}

/**
 * The password: the file wins over the value, and is read once. Its surrounding whitespace is
 * trimmed, as the other official add-ons trim it, so a file that cannot be read or holds nothing
 * but whitespace is `EventStoreInvalidError` naming the setting and the path, never its content.
 */
function readPassword(password: string | undefined, file: string | undefined, setting: string): string | undefined {
  const path = blankToUndefined(file);
  if (path === undefined) {
    return password;
  }
  const content = readFile(path, setting).trim();
  if (content === '') {
    throw new EventStoreInvalidError(`the RabbitMQ password file (${setting}) is empty: ${path}`);
  }
  return content;
}

/** The CA certificates of `file`, read and checked: every certificate in it must parse. */
function readCertificates(file: string): string {
  const pem = readFile(file, 'SNODRA_RABBITMQ_TLS_CA_FILE');
  const certificates = pem.match(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g) ?? [];
  if (certificates.length === 0) {
    throw new EventStoreInvalidError(
      `the RabbitMQ TLS CA file (SNODRA_RABBITMQ_TLS_CA_FILE) holds no certificate: ${file}`,
    );
  }
  for (const certificate of certificates) {
    try {
      new X509Certificate(certificate);
    } catch {
      throw new EventStoreInvalidError(
        `the RabbitMQ TLS CA file (SNODRA_RABBITMQ_TLS_CA_FILE) holds a certificate that cannot be read: ${file}`,
      );
    }
  }
  return pem;
}

/** `file`'s text, or `EventStoreInvalidError` naming `setting` and the path when it cannot be read. */
function readFile(file: string, setting: string): string {
  try {
    return readFileSync(file, 'utf8');
  } catch {
    throw new EventStoreInvalidError(`the RabbitMQ file of ${setting} could not be read: ${file}`);
  }
}

/** `text` without its surrounding space, or undefined when it is blank. */
function blankToUndefined(text: string | undefined): string | undefined {
  const trimmed = (text ?? '').trim();
  return trimmed === '' ? undefined : trimmed;
}

/** `<publisher>:<publishing id>`, the key a publish confirm is waited for by. */
function confirmKey(publisher: Publisher, publishingId: bigint): string {
  return `${publisher.publisherId}:${publishingId}`;
}

/** `<connection>:<subscription>`, the key a consumer update is routed by. */
function consumerKey(connectionId: string, subscriptionId: number): string {
  return `${connectionId}:${subscriptionId}`;
}

/** The greater of two offsets, either of which may be unknown. */
function maxKnown(left: bigint | undefined, right: bigint | undefined): bigint | undefined {
  if (left === undefined) {
    return right;
  }
  if (right === undefined) {
    return left;
  }
  return left > right ? left : right;
}

/** An error's message, or the value itself as text. */
function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/** `call`'s outcome, or a failure naming `what` when it does not answer within `ms`. */
function bounded<Result>(call: Promise<Result>, ms: number, what: string): Promise<Result> {
  return new Promise<Result>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new EventStoreFailedError(`rabbitmq: ${what}: no answer within ${durationText(ms)}`)),
      ms,
    );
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
