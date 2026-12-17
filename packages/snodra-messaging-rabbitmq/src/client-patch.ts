/**
 * The patches the RabbitMQ Streams client needs, kept inside this add-on.
 *
 * `rabbitmq-stream-js-client` 1.1.0 builds a consumer's subscribe properties from `singleActive`,
 * `consumerRef`, `filter` and `consumerTag`, and offers no way to add another one. The Snodra wire
 * rules require a fourth property, `snodra-member=<a random id per subscription instance>`, which is
 * what the management API uses to tell the instances of one subscription apart
 * (<https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules>).
 *
 * {@link declareConsumerOnConnection} is the client's own function from `dist/client.js` of 1.1.0,
 * unchanged except for the marked line that merges a `properties` record the caller passes. It is
 * installed on the client's prototype before any client is created, so the packed tarball carries
 * the patch in its `dist`: nothing rewrites `node_modules`, and an install with `--ignore-scripts`
 * gets the same behaviour as any other. It is process-wide: a host application that also uses the
 * client directly gets the same `properties` parameter and the same tolerant reader. Because the
 * copy is the client's own function, {@link installClientPatch} refuses any installed version but
 * {@link PINNED_CLIENT} and checks that the three members it replaces are there, so a bumped or
 * de-duplicated client fails loudly instead of being mis-patched.
 *
 * The second, smaller hook exists because the client's public `consumerUpdateListener` is called for
 * an activation and a deactivation alike and carries no flag, while the add-on must report the
 * assignment and the revocation apart. {@link observeConsumerUpdates} wraps the client's own
 * consumer-update callback — it copies none of it — and hands the update, its `active` byte
 * included, to the add-on before the client answers the broker.
 *
 * The third replaces two methods of the client's AMQP 1.0 reader and its encoder:
 *
 * - `ApplicationProperties.parse` refuses an empty header value. The client writes one as an AMQP
 *   null (`amqpWriteString` has no empty-string form) and its own reader refuses both a null and an
 *   empty string with `invalid nextByteType`: an event whose `userId` is empty — every event
 *   published without a verified user, by every official library — would break a TypeScript
 *   consumer. {@link parseApplicationProperties} reads both as an empty value, which is what the
 *   publishing libraries mean by them.
 * - `Properties.parse` reads the `group-sequence` field as a bare 4-byte uint whatever its format
 *   code says. A message section written by a Go client carries `group-sequence: 0` in the compact
 *   `uint0` form (one byte, no value), so the stock reader consumes four bytes of the next section
 *   and ends the connection with `Not supported format code`. {@link parseProperties} reads every
 *   property by its own format code.
 *
 * The fourth replaces the client's AMQP 1.0 encoder, whose `amqpWriteString` writes every empty
 * string as an AMQP **null** (`if (!data) return amqpWriteNull(writer)`), where the wire rules say
 * every header is an application property with an AMQP string value and the `x-routing-key`
 * annotation holds the event key as a string, an empty key included. {@link amqpEncode} writes an
 * empty string as the one-byte Str8 of length zero and writes message-annotation map keys as AMQP
 * symbols (their AMQP 1.0 type; application-property keys stay strings), keeping every other byte
 * as the client wrote it.
 */

import { createRequire } from 'node:module';
import { Client, type DeclareConsumerParams } from 'rabbitmq-stream-js-client';
import { ApplicationProperties } from 'rabbitmq-stream-js-client/dist/amqp10/applicationProperties.js';
import { Properties } from 'rabbitmq-stream-js-client/dist/amqp10/properties.js';
import { type Connection, errorMessageOf } from 'rabbitmq-stream-js-client/dist/connection.js';
import { computeExtendedConsumerId } from 'rabbitmq-stream-js-client/dist/consumer.js';
import { defaultCreditPolicy } from 'rabbitmq-stream-js-client/dist/consumer_credit_policy.js';
import {
  AmqpByte,
  type MessageAnnotations,
  type MessageApplicationProperties,
  type MessageProperties,
} from 'rabbitmq-stream-js-client/dist/publisher.js';
import type { DataWriter } from 'rabbitmq-stream-js-client/dist/requests/data_writer.js';
import { SubscribeRequest } from 'rabbitmq-stream-js-client/dist/requests/subscribe_request.js';
import { decodeFormatCode, readUTF8String } from 'rabbitmq-stream-js-client/dist/response_decoder.js';
import type { ConsumerUpdateQuery } from 'rabbitmq-stream-js-client/dist/responses/consumer_update_query.js';
import type { DataReader } from 'rabbitmq-stream-js-client/dist/responses/raw_response.js';
import type { SubscribeResponse } from 'rabbitmq-stream-js-client/dist/responses/subscribe_response.js';
import { EventStoreUnsupportedError } from 'snodra-messaging';

/** The client's consumer parameters, plus the subscribe properties the patch merges. */
export type PatchedDeclareConsumerParams = DeclareConsumerParams & {
  /**
   * Subscribe properties the client does not build itself, merged into the ones it does; a name
   * given here wins over the one the client sets.
   */
  readonly properties?: Readonly<Record<string, string>>;
};

/** What the add-on sees of one consumer update, before the client answers the broker. */
export interface ConsumerUpdate {
  /** The connection the consumer sits on. */
  readonly connectionId: string;
  /** The consumer's subscription id, the consumer's own id on its connection. */
  readonly subscriptionId: number;
  /** Whether the broker just activated this consumer (`true`) or deactivated it (`false`). */
  readonly active: boolean;
}

/** The observer a store registers for its client's consumer updates. */
export type ConsumerUpdateObserver = (update: ConsumerUpdate) => void;

/** The one client version the vendored functions are a copy of. */
export const PINNED_CLIENT = '1.1.0';

const require = createRequire(import.meta.url);
const observers = new WeakMap<Client, ConsumerUpdateObserver>();
let installed = false;

/**
 * Installs the patch on the client's prototype, once per process. Every store calls it before its
 * first connection; a second call does nothing.
 */
export function installClientPatch(): void {
  if (installed) {
    return;
  }
  const version = installedClientVersion();
  const prototype = Client.prototype as unknown as Record<string, unknown>;
  const encoder = require('rabbitmq-stream-js-client/dist/amqp10/encoder.js') as Record<string, unknown>;
  const present =
    typeof prototype.declareConsumerOnConnection === 'function' &&
    typeof prototype.getConsumerUpdateCallback === 'function' &&
    typeof (ApplicationProperties as unknown as Record<string, unknown>).parse === 'function' &&
    typeof (Properties as unknown as Record<string, unknown>).parse === 'function' &&
    typeof encoder.amqpEncode === 'function' &&
    typeof encoder.messageSize === 'function';
  if (version !== PINNED_CLIENT || !present) {
    throw new EventStoreUnsupportedError(
      `rabbitmq-stream-js-client ${PINNED_CLIENT} (installed: ${version ?? 'unknown'}, ` +
        `patched members ${present ? 'present' : 'missing'})`,
    );
  }
  installed = true;
  prototype.declareConsumerOnConnection = declareConsumerOnConnection;

  const original = prototype.getConsumerUpdateCallback as (
    this: Client,
    connectionId: string,
  ) => (update: ConsumerUpdateQuery) => Promise<void>;
  prototype.getConsumerUpdateCallback = function patchedGetConsumerUpdateCallback(
    this: Client,
    connectionId: string,
  ): (update: ConsumerUpdateQuery) => Promise<void> {
    const inner = original.call(this, connectionId);
    return async (update: ConsumerUpdateQuery): Promise<void> => {
      try {
        observers.get(this)?.({ connectionId, subscriptionId: update.subscriptionId, active: update.active === 1 });
      } catch {
        // An observer never fails the broker's answer: the client's own callback still runs.
      }
      await inner(update);
    };
  };

  // The two readers are static: the client's decoder calls them on their classes.
  (ApplicationProperties as unknown as Record<string, unknown>).parse = parseApplicationProperties;
  (Properties as unknown as Record<string, unknown>).parse = parseProperties;
  // The publisher calls the encoder through its module's exports.
  encoder.amqpEncode = amqpEncode;
  encoder.messageSize = amqpMessageSize;
}

/** The version of the installed client, from its own manifest, or undefined when it cannot be read. */
function installedClientVersion(): string | undefined {
  try {
    const manifest = require('rabbitmq-stream-js-client/package.json') as { version?: unknown };
    return typeof manifest.version === 'string' ? manifest.version : undefined;
  } catch {
    return undefined;
  }
}

/** Registers the store's observer for `client`'s consumer updates; one per client. */
export function observeConsumerUpdates(client: Client, observer: ConsumerUpdateObserver): void {
  observers.set(client, observer);
}

/** The AMQP 1.0 type codes the reader below names. */
const AMQP_NULL = 0x40;
const AMQP_VBIN8 = 0xa0;
const AMQP_VBIN32 = 0xb0;

/**
 * The client's `ApplicationProperties.parse`, which reads an empty value instead of refusing it: a
 * null (what older clients write for an empty string) and an empty string (what the other
 * libraries write) are both the empty value the header means.
 */
function parseApplicationProperties(dataReader: DataReader, elementsLength: number): Record<string, string | number> {
  const entries = elementsLength / 2;
  const properties: Record<string, string | number> = {};
  for (let index = 0; index < entries; index += 1) {
    const name = readUTF8String(dataReader);
    const type = dataReader.readUInt8();
    if (type === AMQP_NULL) {
      properties[name] = '';
      continue;
    }
    const value = decodeFormatCode(dataReader, type);
    if (value === undefined || value === null) {
      throw new Error(`invalid nextByteType 0x${type.toString(16)}`);
    }
    properties[name] = value as string | number;
  }
  return properties;
}

/**
 * The client's `Properties.parse`, which reads every field by its own format code: `userId` is the
 * one binary field (the client's decoder returns only a binary's length), the two timestamps are
 * dates and the group sequence a number. A field the list omits is an AMQP null and is skipped, as
 * the client reads it.
 */
function parseProperties(dataReader: DataReader, fields: number): MessageProperties {
  const properties: MessageProperties = {};
  for (let index = 0; index < fields; index += 1) {
    if (dataReader.isAtEnd()) {
      break;
    }
    const type = dataReader.readUInt8();
    if (type === AMQP_NULL) {
      continue;
    }
    switch (index) {
      case 0:
        properties.messageId = text(decodeFormatCode(dataReader, type));
        break;
      case 1:
        if (type === AMQP_VBIN8) {
          properties.userId = dataReader.readBufferOf(dataReader.readUInt8());
        } else if (type === AMQP_VBIN32) {
          properties.userId = dataReader.readBufferOf(dataReader.readUInt32());
        } else {
          properties.userId = Buffer.from(text(decodeFormatCode(dataReader, type)));
        }
        break;
      case 2:
        properties.to = text(decodeFormatCode(dataReader, type));
        break;
      case 3:
        properties.subject = text(decodeFormatCode(dataReader, type));
        break;
      case 4:
        properties.replyTo = text(decodeFormatCode(dataReader, type));
        break;
      case 5:
        properties.correlationId = text(decodeFormatCode(dataReader, type));
        break;
      case 6:
        properties.contentType = text(decodeFormatCode(dataReader, type));
        break;
      case 7:
        properties.contentEncoding = text(decodeFormatCode(dataReader, type));
        break;
      case 8:
        properties.absoluteExpiryTime = new Date(Number(decodeFormatCode(dataReader, type)));
        break;
      case 9:
        properties.creationTime = new Date(Number(decodeFormatCode(dataReader, type)));
        break;
      case 10:
        properties.groupId = text(decodeFormatCode(dataReader, type));
        break;
      case 11:
        properties.groupSequence = Number(decodeFormatCode(dataReader, type));
        break;
      case 12:
        properties.replyToGroupId = text(decodeFormatCode(dataReader, type));
        break;
      default:
        throw new Error('PropertiesError');
    }
  }
  return properties;
}

/** A decoded AMQP simple value as the text a property holds. */
function text(value: unknown): string {
  return typeof value === 'string' ? value : String(value);
}

/** The AMQP 1.0 type codes the patched encoder below writes, as the client's own encoder does. */
const FormatCode = {
  Described: 0x00,
  Vbin8: 0xa0,
  Str8: 0xa1,
  Sym8: 0xa3,
  Vbin32: 0xb0,
  Str32: 0xb1,
  Sym32: 0xb3,
  List32: 0xd0,
  Map32: 0xd1,
  Null: 0x40,
  SmallUlong: 0x53,
  Uint: 0x70,
  Ubyte: 0x50,
  Int: 0x71,
  Timestamp: 0x83,
} as const;

const FormatCodeType = {
  Annotations: 0x72,
  MessageProperties: 0x73,
  ApplicationProperties: 0x74,
  ApplicationData: 0x75,
} as const;

/** `3` bytes described code, `1` format code, two `4`-byte list lengths, as the client counts it. */
const PROPERTY_SIZE_DESCRIPTION = 3 + 1 + 4 + 4;

interface EncodedEntry {
  readonly key: string;
  readonly value: string | number | AmqpByte | undefined;
}

interface EncodedMessage {
  readonly content: Buffer;
  readonly messageProperties?: MessageProperties;
  readonly applicationProperties?: MessageApplicationProperties;
  readonly messageAnnotations?: MessageAnnotations;
}

function toEntries(record: Record<string, unknown> | undefined): EncodedEntry[] {
  if (record === undefined) {
    return [];
  }
  return Object.entries(record).map(([key, value]) => ({ key, value: value as EncodedEntry['value'] }));
}

function getSizeOf(value: unknown): number {
  if (typeof value === 'string') {
    const count = Buffer.from(value).length;
    return count <= 255 ? 1 + 1 + count : 1 + 4 + count;
  }
  if (!value) {
    return 1;
  }
  if (value instanceof AmqpByte) {
    return 1 + 1;
  }
  if (value instanceof Date) {
    return 1 + 8;
  }
  if (typeof value === 'number') {
    return 1 + 4;
  }
  if (Buffer.isBuffer(value)) {
    return value.length <= 255 ? 1 + 1 + value.length : 1 + 4 + value.length;
  }
  throw new Error(`Unsupported type: ${String(value)}`);
}

function getListSize(list: readonly EncodedEntry[]): number {
  return list.reduce((sum, entry) => sum + getSizeOf(entry.key) + getSizeOf(entry.value), 0);
}

function getPropertySize(properties: MessageProperties): number {
  return (
    getSizeOf(properties.messageId) +
    getSizeOf(properties.userId) +
    getSizeOf(properties.to) +
    getSizeOf(properties.subject) +
    getSizeOf(properties.replyTo) +
    getSizeOf(properties.correlationId) +
    getSizeOf(properties.contentType) +
    getSizeOf(properties.contentEncoding) +
    getSizeOf(properties.absoluteExpiryTime) +
    getSizeOf(properties.creationTime) +
    getSizeOf(properties.groupId) +
    getSizeOf(properties.groupSequence) +
    getSizeOf(properties.replyToGroupId)
  );
}

function lengthOfContent(content: Buffer): number {
  return content.length + 3 + (content.length <= 255 ? 2 : 5);
}

function lengthOfProperties(properties: MessageProperties | undefined): number {
  if (!properties) return 0;
  return PROPERTY_SIZE_DESCRIPTION + getPropertySize(properties);
}

function lengthOfMap(list: EncodedEntry[]): number {
  if (list.length === 0) return 0;
  return PROPERTY_SIZE_DESCRIPTION + getListSize(list);
}

function amqpMessageSize(message: EncodedMessage): number {
  return (
    lengthOfContent(message.content) +
    lengthOfProperties(message.messageProperties) +
    lengthOfMap(toEntries(message.applicationProperties as Record<string, unknown> | undefined)) +
    lengthOfMap(toEntries(message.messageAnnotations as Record<string, unknown> | undefined))
  );
}

function amqpWriteNull(writer: DataWriter): void {
  writer.writeByte(FormatCode.Null);
}

function amqpWriteString(writer: DataWriter, data: string | undefined): void {
  if (data === undefined) {
    amqpWriteNull(writer);
    return;
  }
  const content = Buffer.from(data);
  if (content.length <= 255) {
    writer.writeByte(FormatCode.Str8);
    writer.writeByte(content.length);
  } else {
    writer.writeByte(FormatCode.Str32);
    writer.writeInt32(content.length);
  }
  writer.writeData(data);
}

function amqpWriteSymbol(writer: DataWriter, data: string | undefined): void {
  if (!data) {
    amqpWriteNull(writer);
    return;
  }
  const content = Buffer.from(data);
  if (content.length <= 255) {
    writer.writeByte(FormatCode.Sym8);
    writer.writeByte(content.length);
  } else {
    writer.writeByte(FormatCode.Sym32);
    writer.writeInt32(content.length);
  }
  writer.writeData(data);
}

function amqpWriteNumber(writer: DataWriter, data: number | undefined): void {
  if (!data) {
    amqpWriteNull(writer);
    return;
  }
  writer.writeByte(FormatCode.Uint);
  writer.writeUInt32(data);
}

function amqpWriteIntNumber(writer: DataWriter, data: number | undefined): void {
  if (!data) {
    amqpWriteNull(writer);
    return;
  }
  writer.writeByte(FormatCode.Int);
  writer.writeInt32(data);
}

function amqpWriteByte(writer: DataWriter, data: AmqpByte): void {
  writer.writeByte(FormatCode.Ubyte);
  writer.writeByte(data.byteValue);
}

function amqpWriteBuffer(writer: DataWriter, data: Buffer | undefined): void {
  if (!data || !data.length) {
    amqpWriteNull(writer);
    return;
  }
  if (data.length < 256) {
    writer.writeByte(FormatCode.Vbin8);
    writer.writeByte(data.length);
  } else {
    writer.writeByte(FormatCode.Vbin32);
    writer.writeUInt32(data.length);
  }
  writer.writeData(data);
}

function amqpWriteDate(writer: DataWriter, date: Date | undefined): void {
  if (!date) {
    amqpWriteNull(writer);
    return;
  }
  writer.writeByte(FormatCode.Timestamp);
  writer.writeUInt64(BigInt(date.getTime()));
}

function writeMap(writer: DataWriter, code: number, list: readonly EncodedEntry[], symbolKeys: boolean): void {
  if (list.length === 0) {
    return;
  }
  writer.writeByte(FormatCode.Described);
  writer.writeByte(FormatCode.SmallUlong);
  writer.writeByte(code);
  writer.writeByte(FormatCode.Map32);
  writer.writeUInt32(getListSize(list) + 3 + 1);
  writer.writeUInt32(list.length * 2);
  for (const entry of list.filter((one) => one.key)) {
    if (symbolKeys) {
      amqpWriteSymbol(writer, entry.key);
    } else {
      amqpWriteString(writer, entry.key);
    }
    if (entry.value instanceof AmqpByte) {
      amqpWriteByte(writer, entry.value);
    } else if (typeof entry.value === 'string') {
      amqpWriteString(writer, entry.value);
    } else {
      amqpWriteIntNumber(writer, entry.value);
    }
  }
}

function writeMessageProperties(writer: DataWriter, properties: MessageProperties | undefined): void {
  if (!properties) {
    return;
  }
  writer.writeByte(FormatCode.Described);
  writer.writeByte(FormatCode.SmallUlong);
  writer.writeByte(FormatCodeType.MessageProperties);
  writer.writeByte(FormatCode.List32);
  writer.writeUInt32(getPropertySize(properties) + 3 + 1);
  writer.writeUInt32(13);
  amqpWriteString(writer, properties.messageId);
  amqpWriteBuffer(writer, properties.userId);
  amqpWriteString(writer, properties.to);
  amqpWriteString(writer, properties.subject);
  amqpWriteString(writer, properties.replyTo);
  amqpWriteString(writer, properties.correlationId);
  amqpWriteSymbol(writer, properties.contentType);
  amqpWriteSymbol(writer, properties.contentEncoding);
  amqpWriteDate(writer, properties.absoluteExpiryTime);
  amqpWriteDate(writer, properties.creationTime);
  amqpWriteString(writer, properties.groupId);
  amqpWriteNumber(writer, properties.groupSequence);
  amqpWriteString(writer, properties.replyToGroupId);
}

/** The client's `amqpEncode`, with an empty string written as an empty AMQP string, not null. */
function amqpEncode(writer: DataWriter, message: EncodedMessage): void {
  writer.writeUInt32(amqpMessageSize(message));
  writeMap(
    writer,
    FormatCodeType.Annotations,
    toEntries(message.messageAnnotations as Record<string, unknown> | undefined),
    true,
  );
  writeMessageProperties(writer, message.messageProperties);
  writeMap(
    writer,
    FormatCodeType.ApplicationProperties,
    toEntries(message.applicationProperties as Record<string, unknown> | undefined),
    false,
  );
  writer.writeByte(FormatCode.Described);
  writer.writeByte(FormatCode.SmallUlong);
  writer.writeByte(FormatCodeType.ApplicationData);
  if (message.content.length <= 255) {
    writer.writeByte(FormatCode.Vbin8);
    writer.writeByte(message.content.length);
  } else {
    writer.writeByte(FormatCode.Vbin32);
    writer.writeUInt32(message.content.length);
  }
  writer.writeData(message.content);
}

/**
 * The client's `declareConsumerOnConnection`, with one line added: the `properties` a caller passes
 * are merged into the subscribe properties the client builds.
 */
async function declareConsumerOnConnection(
  this: Client,
  params: PatchedDeclareConsumerParams,
  consumerId: number,
  connection: Connection,
  superStream?: string,
): Promise<void> {
  const properties: Record<string, string> = {};
  if (params.singleActive && !params.consumerRef) {
    throw new Error('consumerRef is mandatory when declaring a single active consumer');
  }
  if (params.singleActive) {
    properties['single-active-consumer'] = 'true';
    properties.name = params.consumerRef as string;
  }
  if (superStream) {
    properties['super-stream'] = superStream;
  }
  if (params.filter) {
    for (let index = 0; index < params.filter.values.length; index += 1) {
      properties[`filter.${index}`] = params.filter.values[index] as string;
    }
    properties['match-unfiltered'] = `${params.filter.matchUnfiltered}`;
  }
  if (params.consumerTag) {
    properties.identifier = params.consumerTag;
  }
  // The patch: the caller's own subscribe properties, which the client has no parameter for.
  if (params.properties) {
    Object.assign(properties, params.properties);
  }

  const creditPolicy = params.creditPolicy ?? defaultCreditPolicy;

  const res = await connection.sendAndWait<SubscribeResponse>(
    new SubscribeRequest({
      ...params,
      subscriptionId: consumerId,
      credit: creditPolicy.onSubscription(),
      properties,
    }),
  );

  if (!res.ok) {
    const consumers = (this as unknown as { consumers: Map<string, unknown> }).consumers;
    consumers.delete(computeExtendedConsumerId(consumerId, connection.connectionId));
    throw new Error(`Declare Consumer command returned error with code ${res.code} - ${errorMessageOf(res.code)}`);
  }
}
