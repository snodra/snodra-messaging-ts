/**
 * A partner's Kafka topic as a partner source of the core (D-33i; Kotlin `KafkaExternalSource`, Go
 * `kafka/external.go`, Python `snodra_kafka/external.py`): `app.externalSource(name,
 * kafkaExternalSource(name, service, { topic }), translator)`.
 *
 * The topic is read as the event store reads a processor's subscription: in a consumer group of the
 * service's own (`<service>.external.<name>` by default), the partition in decimal is the segment
 * and the offset in decimal the position, and the group commits an offset (the next one to read)
 * only after the core applied, ignored or gave up the record. Translating, the retries and the
 * dedupe id (`<name>:<partition>:<offset>` unless the translator gives a key) are the core's.
 *
 * The partner's topic is never created: the consumer runs with `allow.auto.create.topics=false`.
 */

import {
  EventStoreFailedError,
  EventStoreInvalidError,
  type EventStoreSubscription,
  type ExternalSourceProvider,
} from 'snodra-messaging';
import {
  checkClientOptions,
  defaultBootstrapServers,
  type KafkaConfig,
  KafkaEventStore,
  messageOf,
  validTopic,
} from './kafka.js';

/** One partner topic read as a partner source. */
export interface KafkaExternalSourceConfig {
  /** The partner's topic. Required; the source never creates it. */
  readonly topic: string;
  /** The consumer group the source reads in. Default `<service>.external.<name>`. */
  readonly groupId?: string;
  /** The partner's cluster, `host:port` entries comma separated. Default: the service's own Kafka (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`, default `broker:19092`). */
  readonly bootstrapServers?: string;
  /** Where a group with no committed offset starts: `earliest` (the default) or `latest`. */
  readonly startAt?: 'earliest' | 'latest';
  /**
   * Extra client options for the partner's cluster, in librdkafka's own names (`security.protocol`,
   * `sasl.*`, `ssl.*`), checked as `KafkaConfig.options` are. They are the source's own: the
   * service's event store's options are not taken over. The servers, the group, the start
   * position and topic creation are the source's fields and cannot be set here.
   */
  readonly options?: Readonly<Record<string, unknown>>;
}

/** Why a partner source refuses a fixed option, where its own fields set it. */
const SOURCE_OPTION_REASONS: ReadonlyMap<string, string> = new Map([
  ['bootstrap.servers', "it is set by the source's bootstrapServers"],
  ['group.id', "it is set by the source's groupId"],
  ['auto.offset.reset', "it is set by the source's startAt"],
  ['allow.auto.create.topics', "a partner source never creates the partner's topic"],
  ['client.id', "each consumer's client id is derived from the source's group"],
]);

/**
 * The partner source `name` of `service` over a partner's Kafka topic: an `ExternalSourceProvider`
 * to register under the same name (`app.externalSource(name, provider, translator)` refuses another
 * one). A blank name, service (without a group id), topic, group id or bootstrap list, a topic name
 * Kafka cannot have, and an unknown `startAt` are refused with `EventStoreInvalidError`. Its client
 * connects on the first `subscribe`; the app closes it after it stopped.
 */
export function kafkaExternalSource(
  name: string,
  service: string,
  config: KafkaExternalSourceConfig,
): ExternalSourceProvider {
  return new KafkaExternalSource(name, service, config);
}

class KafkaExternalSource implements ExternalSourceProvider {
  readonly name: string;
  readonly source: string;
  readonly subscription: string;
  readonly #fromBeginning: boolean;
  readonly #store: KafkaEventStore;
  readonly #optionNames: readonly string[];

  constructor(name: string, service: string, config: KafkaExternalSourceConfig) {
    if (typeof name !== 'string' || name.trim() === '') {
      throw new EventStoreInvalidError('an external Kafka source needs a name');
    }
    const topic = typeof config?.topic === 'string' ? config.topic.trim() : '';
    if (topic === '') {
      throw new EventStoreInvalidError(`external Kafka source '${name}': the topic must not be blank`);
    }
    if (!validTopic(topic)) {
      throw new EventStoreInvalidError(
        `external Kafka source '${name}': the topic ${JSON.stringify(topic)} cannot exist`,
      );
    }
    let group: string;
    if (config.groupId === undefined) {
      const owner = typeof service === 'string' ? service.trim() : '';
      if (owner === '') {
        throw new EventStoreInvalidError(
          `external Kafka source '${name}' needs the service's name for its consumer group, or a group id`,
        );
      }
      group = `${owner}.external.${name}`;
    } else {
      group = config.groupId.trim();
      if (group === '') {
        throw new EventStoreInvalidError(`external Kafka source '${name}': the group id must not be blank`);
      }
    }
    const startAt = config.startAt ?? 'earliest';
    if (startAt !== 'earliest' && startAt !== 'latest') {
      throw new EventStoreInvalidError(
        `external Kafka source '${name}': startAt is earliest or latest, not ${JSON.stringify(startAt)}`,
      );
    }
    let kafka: KafkaConfig;
    if (config.bootstrapServers === undefined) {
      kafka = { bootstrapServers: defaultBootstrapServers() };
    } else {
      if (config.bootstrapServers.trim() === '') {
        throw new EventStoreInvalidError(`external Kafka source '${name}': the bootstrap servers must not be blank`);
      }
      kafka = { bootstrapServers: config.bootstrapServers };
    }
    this.name = name;
    this.source = topic;
    this.subscription = group;
    this.#fromBeginning = startAt === 'earliest';
    // Checked here first, so a refusal names the source and its own fields.
    const options = checkClientOptions(config.options, `external Kafka source '${name}'`, SOURCE_OPTION_REASONS);
    this.#store = new KafkaEventStore({ ...kafka, options });
    this.#optionNames = Object.keys(options).sort();
  }

  /**
   * Joins the group as one more instance. The consumer connects and subscribes before the call
   * returns; the group joins in the background. A failure is `EventStoreFailedError` (the core
   * subscribes again after a backoff).
   */
  async subscribe(): Promise<EventStoreSubscription> {
    try {
      return await this.#store.join(
        { name: this.subscription, source: this.source },
        { fromBeginning: this.#fromBeginning, allowAutoTopicCreation: false },
      );
    } catch (error) {
      throw new EventStoreFailedError(
        `kafka: subscribing ${this.subscription} to the partner topic ${this.source}: ${messageOf(error)}`,
        { cause: error },
      );
    }
  }

  /** Releases the source's clients; the subscriptions are the core's to close. Idempotent. */
  close(): Promise<void> {
    return this.#store.close();
  }

  toString(): string {
    return `KafkaExternalSource(name=${this.name}, topic=${this.source}, group=${this.subscription}, startAt=${this.#fromBeginning ? 'earliest' : 'latest'}, options=[${this.#optionNames.join(', ')}])`;
  }
}
