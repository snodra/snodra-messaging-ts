/**
 * The add-on's AMQP 1.0 reader: the properties of a message another library publishes and the
 * application properties of an empty header value. No Docker, no broker.
 */

import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';
import { ApplicationProperties } from 'rabbitmq-stream-js-client/dist/amqp10/applicationProperties.js';
import { Properties } from 'rabbitmq-stream-js-client/dist/amqp10/properties.js';
import { BufferDataWriter } from 'rabbitmq-stream-js-client/dist/requests/buffer_data_writer.js';
import { BufferDataReader } from 'rabbitmq-stream-js-client/dist/response_decoder.js';
import { EVENT_HEADERS } from 'snodra-messaging';
import { installClientPatch } from '../dist/client-patch.js';

installClientPatch();

/**
 * The `properties` section of the message a Go client writes for the probe's event: message-id,
 * content-type as a symbol, and `group-sequence` in the compact `uint0` form (the one the stock
 * reader misreads). Captured from `rabbitmq-stream-go-client` 1.10.0.
 */
const GO_PROPERTIES = '005373d0000000270000000ca1056576742d314040404040a3106170706c69636174696f6e2f6a736f6e4040404043';

/** Reads a section's descriptor and list header, and returns the list's field count. */
function fieldsOf(reader) {
  reader.forward(3); // 0x00 0x53 and the descriptor code
  assert.equal(reader.readUInt8(), 0xd0, 'a List32 properties section');
  reader.forward(4); // the list's size in bytes
  return reader.readUInt32();
}

test('the properties of a Go-published message are read by their own format codes', () => {
  const section = Buffer.from(GO_PROPERTIES, 'hex');
  const reader = new BufferDataReader(section);
  const properties = Properties.parse(reader, fieldsOf(reader));
  assert.equal(properties.messageId, 'evt-1');
  assert.equal(properties.contentType, 'application/json');
  assert.equal(properties.groupSequence, 0);
  assert.equal(reader.position(), section.length, 'the whole section is consumed');
});

test('a group-sequence of zero leaves the next section where it starts', () => {
  const next = Buffer.from('005374', 'hex');
  const reader = new BufferDataReader(Buffer.concat([Buffer.from(GO_PROPERTIES, 'hex'), next]));
  Properties.parse(reader, fieldsOf(reader));
  assert.deepEqual(reader.readTo(3).data, next, 'the application-properties descriptor follows');
});

test('an empty header value is read as an empty string, a null too', () => {
  // map32: id=xyz, empty="", nul=null — what this library and the other libraries write.
  const map = Buffer.from('d10000001700000006a1026964a10378797aa105656d707479a100a1036e756c40', 'hex');
  const reader = new BufferDataReader(map);
  const format = reader.readUInt8();
  assert.equal(format, 0xd1, 'a Map32');
  reader.forward(4);
  const elements = reader.readUInt32();
  assert.deepEqual(ApplicationProperties.parse(reader, elements), { id: 'xyz', empty: '', nul: '' });
  assert.equal(reader.position(), map.length);
});

test('the patched encoder writes an empty header and an empty annotation as an empty AMQP string', () => {
  const encoder = createRequire(import.meta.url)('rabbitmq-stream-js-client/dist/amqp10/encoder.js');
  const writer = new BufferDataWriter(Buffer.alloc(1024), 0);
  encoder.amqpEncode(writer, {
    content: Buffer.from('{}'),
    messageAnnotations: { 'x-routing-key': '' },
    applicationProperties: { [EVENT_HEADERS.userId]: '', other: 'x' },
  });
  const encoded = writer.toBuffer();
  const reader = new BufferDataReader(encoded);
  assert.equal(reader.readUInt32(), encoded.length - 4, 'the size prefix counts every byte after it');
  reader.forward(3);
  assert.equal(reader.readUInt8(), 0xd1, 'the annotations map');
  reader.forward(4);
  const annotations = reader.readUInt32();
  assert.deepEqual(ApplicationProperties.parse(reader, annotations), { 'x-routing-key': '' });
  reader.forward(3);
  assert.equal(reader.readUInt8(), 0xd1, 'the application properties map');
  reader.forward(4);
  const properties = reader.readUInt32();
  assert.deepEqual(ApplicationProperties.parse(reader, properties), { userId: '', other: 'x' });
  assert.equal(reader.position(), encoded.length - 7, 'the data section follows');
  assert.ok(encoded.includes(Buffer.from([0xa1, 0x00])), 'an empty value is a Str8 of length zero');
  // AMQP 1.0 map keys: message-annotation keys are symbols (Sym8 0xa3), application-property keys strings (Str8 0xa1).
  const annotationKey = Buffer.from('x-routing-key');
  assert.ok(
    encoded.includes(Buffer.concat([Buffer.from([0xa3, annotationKey.length]), annotationKey])),
    'an annotation key is written as an AMQP symbol',
  );
  assert.ok(
    !encoded.includes(Buffer.concat([Buffer.from([0xa1, annotationKey.length]), annotationKey])),
    'an annotation key is never written as an AMQP string',
  );
  assert.ok(encoded.includes(Buffer.from([0xa1, 6])), 'an application-property key stays an AMQP string');
  assert.ok(encoded.includes(Buffer.from('userId')), 'the application property key is userId');
});
