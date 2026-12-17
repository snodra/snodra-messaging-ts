import assert from 'node:assert/strict';
import { rmSync, writeFileSync } from 'node:fs';
import test from 'node:test';
import { EventStoreInvalidError } from 'snodra-messaging';
import { kafka, kafkaConfigFromEnv } from '../dist/index.js';
import {
  committedOffset,
  comparePositions,
  murmur2,
  parsePosition,
  parseSegment,
  partitionFor,
  positionOf,
  segmentOf,
} from '../dist/offsets.js';

// The Kafka wire rules that need no broker: murmur2 and the partition rule, the decimal segments
// and positions, and the configuration. The pinned partitions are the ones the wire rules list
// (https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules).

const PINNED = { 'order-1': 4, 'order-2': 3, 'order-42': 0, 'customer-7': 1, '': 3 };

const bytes = (text) => new TextEncoder().encode(text);

test('murmur2 reproduces the Java client vectors, as the unsigned 32 bits', () => {
  // Kafka's UtilsTest.testMurmur2 returns these as signed ints; murmur2 hands back the same
  // 32 bits unsigned, and the partition rule masks them positive.
  const vectors = [
    ['21', -973932308],
    ['foobar', -790332482],
    ['a-little-bit-long-string', -985981536],
    ['a-little-bit-longer-string', -1486304829],
    ['lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8', -58897971],
  ];
  for (const [text, signed] of vectors) {
    assert.equal(murmur2(bytes(text)), signed >>> 0, text);
    assert.equal(murmur2(bytes(text)) | 0, signed, `${text} as the Java int`);
  }
});

test('a key lands on the partition the wire rules pin, and an empty key is a key', () => {
  for (const [key, partition] of Object.entries(PINNED)) {
    assert.equal(partitionFor(key, 6), partition, key);
  }
  assert.equal(partitionFor('', 1), 0);
  assert.equal(partitionFor(undefined, 6), undefined, 'an event without a key has no placement rule');
  assert.throws(() => partitionFor('x', 0), EventStoreInvalidError);
  assert.throws(() => partitionFor('x', 1.5), EventStoreInvalidError);
});

test('positions are canonical decimal offsets up to 2^63-1 and segments decimal partitions', () => {
  assert.equal(parseSegment('0'), 0);
  assert.equal(parseSegment('007'), 7);
  assert.equal(parseSegment('+7'), 7);
  assert.equal(parsePosition('0'), 0n);
  assert.equal(parsePosition('9223372036854775807'), 9223372036854775807n);
  for (const refused of ['', '-1', '1.0', ' 1', '1 ', 'x', '１２']) {
    assert.throws(() => parseSegment(refused), EventStoreInvalidError, refused);
    assert.throws(() => parsePosition(refused), EventStoreInvalidError, refused);
  }
  for (const refused of ['007', '+5', '-0', '00', '9223372036854775808', '1e3']) {
    assert.throws(() => parsePosition(refused), EventStoreInvalidError, refused);
  }
  assert.throws(() => parseSegment(String(2 ** 31)), EventStoreInvalidError);

  assert.equal(committedOffset('0'), 1n);
  assert.equal(committedOffset('41'), 42n);
  assert.throws(() => committedOffset('9223372036854775807'), EventStoreInvalidError);
  assert.equal(segmentOf(10), '10');
  assert.equal(positionOf(42n), '42');

  assert.ok(comparePositions('9', '10') < 0);
  assert.ok(comparePositions('10', '9') > 0);
  assert.equal(comparePositions('10', '10'), 0);
  assert.ok(comparePositions('9223372036854775807', '9223372036854775806') > 0);
  for (const bad of ['', 'x', '007', '+5', '9223372036854775808']) {
    assert.throws(() => comparePositions(bad, '7'), EventStoreInvalidError, bad);
    assert.throws(() => comparePositions('7', bad), EventStoreInvalidError, bad);
  }
});

test('the configuration defaults, comes from the environment and refuses a bad value', () => {
  assert.deepEqual(kafkaConfigFromEnv({}), { bootstrapServers: 'broker:19092' });
  assert.deepEqual(kafkaConfigFromEnv({ SNODRA_KAFKA_BOOTSTRAP_SERVERS: ' k1:9092,k2:9092 ' }), {
    bootstrapServers: 'k1:9092,k2:9092',
  });
  assert.deepEqual(kafkaConfigFromEnv({ SNODRA_KAFKA_BOOTSTRAP_SERVERS: '  ' }), {
    bootstrapServers: 'broker:19092',
  });
  assert.throws(
    () => kafkaConfigFromEnv({ SNODRA_KAFKA_BOOTSTRAP: 'k1:9092' }),
    (error) =>
      error instanceof EventStoreInvalidError &&
      /SNODRA_KAFKA_BOOTSTRAP/.test(error.message) &&
      /SNODRA_KAFKA_BOOTSTRAP_SERVERS/.test(error.message),
  );
  assert.throws(
    () =>
      kafkaConfigFromEnv({
        SNODRA_KAFKA_BOOTSTRAP: 'k1:9092',
        SNODRA_KAFKA_BOOTSTRAP_SERVERS: 'k1:9092',
      }),
    (error) =>
      error instanceof EventStoreInvalidError &&
      /SNODRA_KAFKA_BOOTSTRAP/.test(error.message) &&
      /SNODRA_KAFKA_BOOTSTRAP_SERVERS/.test(error.message),
  );
  assert.deepEqual(
    kafkaConfigFromEnv({
      SNODRA_KAFKA_BOOTSTRAP_SERVERS: 'k1:9092',
      SNODRA_KAFKA_SECURITY_PROTOCOL: 'sasl_ssl',
      SNODRA_KAFKA_SASL_MECHANISM: 'scram-sha-512',
      SNODRA_KAFKA_SASL_USERNAME: 'orders',
      SNODRA_KAFKA_SASL_PASSWORD: 'secret',
      SNODRA_KAFKA_TLS_CA_FILE: '/ca.pem',
      SNODRA_KAFKA_ADMIN_TIMEOUT: '2s',
      SNODRA_KAFKA_STATUS_REFRESH_MS: '2500',
      SNODRA_KAFKA_MAX_POLL_RECORDS: '7',
    }),
    {
      bootstrapServers: 'k1:9092',
      securityProtocol: 'SASL_SSL',
      saslMechanism: 'SCRAM-SHA-512',
      saslUsername: 'orders',
      saslPassword: 'secret',
      tlsCaFile: '/ca.pem',
      adminTimeout: 2000,
      statusRefresh: 2500,
      maxPollRecords: 7,
    },
  );
  // The shared subset, the three settings and their checks.
  for (const [env, pattern] of [
    [{ SNODRA_KAFKA_SECURITY_PROTOCOL: 'none' }, /SNODRA_KAFKA_SECURITY_PROTOCOL/],
    [{ SNODRA_KAFKA_SASL_MECHANISM: 'GSSAPI' }, /SNODRA_KAFKA_SASL_MECHANISM/],
    [{ SNODRA_KAFKA_SASL_USERNAME: 'orders' }, /SNODRA_KAFKA_SASL_PASSWORD/],
    [{ SNODRA_KAFKA_SASL_USERNAME: 'orders', SNODRA_KAFKA_SASL_PASSWORD: 'p' }, /MECHANISM/],
    [{ SNODRA_KAFKA_SASL_PASSWORD: 'p' }, /SNODRA_KAFKA_SASL_USERNAME/],
    [{ SNODRA_KAFKA_SASL_PASSWORD_FILE: '/p' }, /SNODRA_KAFKA_SASL_USERNAME/],
    [{ SNODRA_KAFKA_SASL_MECHANISM: 'PLAIN', SNODRA_KAFKA_SASL_PASSWORD: 'p' }, /USERNAME/],
    [{ SNODRA_KAFKA_TLS_CLIENT_CERT_FILE: '/c.pem' }, /SNODRA_KAFKA_TLS_CLIENT_KEY_FILE/],
    [{ SNODRA_KAFKA_TLS_CLIENT_KEY_FILE: '/k.pem' }, /SNODRA_KAFKA_TLS_CLIENT_CERT_FILE/],
    [{ SNODRA_KAFKA_ADMIN_TIMEOUT_MS: '200', SNODRA_KAFKA_ADMIN_TIMEOUT: '200ms' }, /both set/],
    [{ SNODRA_KAFKA_STATUS_REFRESH: 'PT5S' }, /SNODRA_KAFKA_STATUS_REFRESH/],
    [{ SNODRA_KAFKA_MAX_POLL_RECORDS: '0' }, /SNODRA_KAFKA_MAX_POLL_RECORDS/],
    [{ SNODRA_KAFKA_ADMIN_TIMEOUT_MS: '0' }, /SNODRA_KAFKA_ADMIN_TIMEOUT_MS/],
  ]) {
    assert.throws(() => kafkaConfigFromEnv(env), pattern, JSON.stringify(env));
    assert.throws(() => kafka(kafkaConfigFromEnv(env)), pattern, JSON.stringify(env));
  }
  // A mechanism alone and a CA file alone are complete; a user needs the mechanism, password and a
  // complete pair; the password file wins and is read trimmed.
  assert.equal(kafka({ saslMechanism: 'PLAIN' }).clientConfig()['sasl.mechanism'], 'PLAIN');
  assert.equal(kafka({ tlsCaFile: import.meta.filename }).clientConfig()['security.protocol'], undefined);
  const passwordFile = `${process.env.TMPDIR ?? '/tmp'}/snodra-kafka-password-${process.pid}`;
  writeFileSync(passwordFile, '  from-file  \n');
  try {
    assert.equal(
      kafka({
        saslMechanism: 'PLAIN',
        saslUsername: 'orders',
        saslPassword: 'from-value',
        saslPasswordFile: passwordFile,
      }).clientConfig()['sasl.password'],
      'from-file',
    );
  } finally {
    rmSync(passwordFile, { force: true });
  }

  const store = kafka({});
  assert.equal(store.name, 'kafka');
  assert.deepEqual([...store.capabilities].sort(), ['browse', 'lag', 'native-dead-letter', 'replay']);
  assert.equal(store.supports('lag'), true);
  assert.equal(store.supports('native-dead-letter'), true);
  assert.equal(store.supports('browse'), true);
  assert.equal(store.supports('replay'), true);
  assert.equal(store.compare('9', '10'), -1);
  assert.throws(() => store.compare('007', '7'), EventStoreInvalidError);
  assert.throws(() => store.compare('9223372036854775808', '7'), EventStoreInvalidError);

  for (const config of [
    { bootstrapServers: ' ' },
    { clientId: ' ' },
    { clientId: 'x'.repeat(256) },
    { requestTimeoutMs: 0 },
    { sessionTimeoutMs: 0 },
    { requestTimeoutMs: 5_000, sessionTimeoutMs: 10_000 },
    { maxPollRecords: 0 },
    { statusRefresh: 0 },
    { adminTimeout: 0 },
    { securityProtocol: 'none' },
    { saslUsername: 'orders' },
    { saslMechanism: 'PLAIN', saslUsername: 'orders' },
    { tlsClientCertFile: '/c' },
  ]) {
    assert.throws(() => kafka(config), EventStoreInvalidError, JSON.stringify(config));
  }
});

test('a subset setting and the same client setting in options are both refused, naming both', () => {
  const cases = [
    [
      { securityProtocol: 'SSL', options: { 'security.protocol': 'SSL' } },
      'SNODRA_KAFKA_SECURITY_PROTOCOL',
      'security.protocol',
    ],
    [
      { saslMechanism: 'PLAIN', options: { 'sasl.mechanisms': 'PLAIN' } },
      'SNODRA_KAFKA_SASL_MECHANISM',
      'sasl.mechanisms',
    ],
    [
      {
        saslMechanism: 'PLAIN',
        saslUsername: 'orders',
        saslPassword: 'p',
        options: { 'sasl.username': 'orders' },
      },
      'SNODRA_KAFKA_SASL_USERNAME',
      'sasl.username',
    ],
    [
      {
        saslMechanism: 'PLAIN',
        saslUsername: 'orders',
        saslPassword: 'p',
        options: { 'sasl.password': 'p' },
      },
      'SNODRA_KAFKA_SASL_PASSWORD',
      'sasl.password',
    ],
    [{ tlsCaFile: import.meta.filename, options: { 'ssl.ca.pem': 'x' } }, 'SNODRA_KAFKA_TLS_CA_FILE', 'ssl.ca.pem'],
    [
      {
        tlsClientCertFile: import.meta.filename,
        tlsClientKeyFile: import.meta.filename,
        options: { 'ssl.certificate.location': 'x' },
      },
      'SNODRA_KAFKA_TLS_CLIENT_CERT_FILE',
      'ssl.certificate.location',
    ],
  ];
  for (const [config, variable, key] of cases) {
    const error = thrownConfig(config);
    assert.ok(error instanceof EventStoreInvalidError, `${variable}: ${error}`);
    assert.ok(error.message.includes(variable), `${variable}: ${error.message}`);
    assert.ok(error.message.includes(key), `${key}: ${error.message}`);
  }
});

function thrownConfig(config) {
  try {
    kafka(config);
  } catch (error) {
    return error;
  }
  throw new Error('expected a refusal');
}

test('an empty source or subscription name is invalid', async () => {
  const store = kafka({});
  try {
    const event = {
      source: '',
      id: 'e-1',
      type: 'conformance.Happened',
      key: undefined,
      headers: {},
      payload: new TextEncoder().encode('{}'),
    };
    await assert.rejects(store.publish(event), (error) => {
      assert.ok(error instanceof EventStoreInvalidError);
      assert.equal(error.message, 'invalid: the event has no source');
      return true;
    });
    for (const spec of [
      { name: '', source: 'snodra.events' },
      { name: 'orders-service.p', source: '' },
    ]) {
      await assert.rejects(store.subscribe(spec), { message: 'invalid: a subscription needs a name and a source' });
      assert.throws(() => store.admin(spec), { message: 'invalid: a subscription needs a name and a source' });
    }
  } finally {
    await store.close();
  }
});
