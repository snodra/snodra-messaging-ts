import assert from 'node:assert/strict';
import test from 'node:test';
import { ContractKind } from '../dist/hubpb/hub.js';
import { App, InvalidContractError, message, t } from '../dist/index.js';
import { canonicalJson } from '../dist/schema.js';
import { scriptedHub } from './scripted-hub.mjs';

const appTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const encoder = new TextEncoder();
const decoder = new TextDecoder();

const resources = [];
function track(app, hub) {
  resources.push({ app, hub });
  return app;
}
test.afterEach(async () => {
  for (const { app, hub } of resources) {
    const stopping = app.shutdown();
    void hub.halfClosed.then(() => hub.end());
    try {
      await stopping;
    } catch {
      // A test that already failed must not fail again in its cleanup.
    }
  }
  resources.length = 0;
});

function newApp(hub, overrides = {}) {
  return track(
    new App(
      { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
      { dial: () => hub.client },
    ),
    hub,
  );
}

async function flush() {
  await new Promise((resolve) => setImmediate(resolve));
}

async function stopApp(app, hub) {
  const stopping = app.shutdown();
  await hub.halfClosed;
  hub.end();
  await stopping;
}

const PlaceOrder = message('fixtures.PlaceOrder', {
  version: 2,
  shape: t.object({
    orderId: t.string(),
    quantity: t.integer(),
    price: t.number(),
    express: t.optional(t.boolean()),
    note: t.nullable(t.string()),
    tags: t.array(t.string()),
    attributes: t.map(t.string()),
    placedAt: t.timestamp(),
    address: t.object({ street: t.string(), city: t.string(), zip: t.nullable(t.string()) }),
    extra: t.anyJson(),
  }),
});
const OrderPlaced = message('fixtures.OrderPlaced', { shape: t.object({ orderId: t.string() }) });
const GetOrder = message('fixtures.GetOrder', { shape: t.object({ orderId: t.string() }) });
const Order = message('fixtures.Order', { shape: t.object({ orderId: t.string(), total: t.integer() }) });

const goldenPayload = {
  $schema: 'https://json-schema.org/draft/2020-12/schema',
  title: 'fixtures.PlaceOrder',
  type: 'object',
  properties: {
    orderId: { type: 'string' },
    quantity: { type: 'integer' },
    price: { type: 'number' },
    express: { anyOf: [{ type: 'boolean' }, { type: 'null' }] },
    note: { anyOf: [{ type: 'string' }, { type: 'null' }] },
    tags: { type: 'array', items: { type: 'string' } },
    attributes: { type: 'object', additionalProperties: { type: 'string' } },
    placedAt: { type: 'string', format: 'date-time' },
    address: {
      type: 'object',
      properties: {
        street: { type: 'string' },
        city: { type: 'string' },
        zip: { anyOf: [{ type: 'string' }, { type: 'null' }] },
      },
      required: ['city', 'street'],
    },
    extra: {},
  },
  required: ['address', 'attributes', 'extra', 'orderId', 'placedAt', 'price', 'quantity', 'tags'],
};
const goldenReply = {
  $schema: 'https://json-schema.org/draft/2020-12/schema',
  title: 'fixtures.OrderPlaced',
  type: 'object',
  properties: { orderId: { type: 'string' } },
  required: ['orderId'],
};

/** A definition built by hand, as a JavaScript caller could, to reach the contract checks. */
function handBuilt(type, { version = 1, schema = '{"$schema":"x"}', schemaBytes = encoder.encode(schema) } = {}) {
  const build = (value) => value;
  Object.defineProperties(build, {
    type: { value: type },
    version: { value: version },
    shape: { value: t.object({}) },
    schema: { value: schema },
    schemaBytes: { value: schemaBytes },
    schemaOverride: { value: false },
  });
  return build;
}

// ---- Register.contracts ---------------------------------------------------------------------

appTest('the Register carries one contract per handled type, sorted, with the kinds and flags', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  // Registered out of order: the contracts come out sorted by type, as the references send them.
  app.commandHandler(PlaceOrder, OrderPlaced, () => ({ orderId: 'o-1' }));
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }), { shared: true });

  await app.start();
  await flush();
  const register = hub.registers[0];
  assert.deepEqual(
    register.contracts.map((contract) => contract.type),
    ['fixtures.GetOrder', 'fixtures.PlaceOrder'],
  );

  const place = register.contracts[1];
  assert.equal(place.kind, ContractKind.CONTRACT_KIND_COMMAND);
  assert.equal(place.shared, false);
  assert.equal(place.subscription, false);
  assert.equal(place.payloadVersion, 2);
  assert.equal(place.responseVersion, 1);
  assert.deepEqual(place.payloadSchema, PlaceOrder.schemaBytes);
  assert.deepEqual(place.responseSchema, OrderPlaced.schemaBytes);
  assert.equal(place.schemaOverride, false);

  const get = register.contracts[0];
  assert.equal(get.kind, ContractKind.CONTRACT_KIND_QUERY);
  assert.equal(get.shared, true);
  assert.equal(get.subscription, false);

  assert.deepEqual(register.eventContracts, []);
  await stopApp(app, hub);
});

appTest('a checked-in schema is declared byte for byte on either side and flags schema_override', async () => {
  const payloadText = '{ "title" : "orders.Checked",\n  "type" : "object" }';
  const replyText = '{ "title" : "orders.CheckedAnswer" }';
  const Checked = message('orders.Checked', { shape: t.object({}), schema: payloadText });
  const PlainReply = message('orders.PlainReply', { shape: t.object({ ok: t.boolean() }) });
  const Plain = message('orders.Plain', { shape: t.object({ n: t.integer() }) });
  const CheckedAnswer = message('orders.CheckedAnswer', {
    shape: t.object({ ok: t.boolean() }),
    schema: replyText,
  });
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(Checked, PlainReply, () => ({ ok: true }));
  app.commandHandler(Plain, CheckedAnswer, () => ({ ok: true }));

  await app.start();
  await flush();
  const [checked, plain] = hub.registers[0].contracts;

  // The payload override: exact bytes, and the generated reply is not flagged on its own.
  assert.equal(checked.type, 'orders.Checked');
  assert.deepEqual(checked.payloadSchema, encoder.encode(payloadText));
  assert.equal(decoder.decode(checked.payloadSchema), payloadText);
  assert.deepEqual(checked.responseSchema, PlainReply.schemaBytes);
  assert.equal(checked.schemaOverride, true);

  // The reply override: the flag is set by either side, and the bytes stay as written.
  assert.equal(plain.type, 'orders.Plain');
  assert.deepEqual(plain.payloadSchema, Plain.schemaBytes);
  assert.deepEqual(plain.responseSchema, encoder.encode(replyText));
  assert.equal(decoder.decode(plain.responseSchema), replyText);
  assert.equal(plain.schemaOverride, true);
  await stopApp(app, hub);
});

appTest('a response override on the request is declared byte for byte on the response side', async () => {
  const answerText = '{ "title" : "orders.Plain.Response",\n  "type" : "object" }';
  const Plain = message('orders.Plain', {
    shape: t.object({ n: t.integer() }),
    responseSchema: answerText,
  });
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(Plain, OrderPlaced, () => ({ orderId: 'o-1' }));

  await app.start();
  await flush();
  const contract = hub.registers[0].contracts[0];
  assert.deepEqual(contract.payloadSchema, Plain.schemaBytes);
  assert.deepEqual(contract.responseSchema, encoder.encode(answerText));
  assert.equal(decoder.decode(contract.responseSchema), answerText);
  assert.equal(contract.schemaOverride, true);
  await stopApp(app, hub);
});

appTest('a reply override and a response override cannot describe the same document', () => {
  const Plain = message('orders.Plain', {
    shape: t.object({ n: t.integer() }),
    responseSchema: '{"title":"orders.Plain.Response","type":"object"}',
  });
  const CheckedReply = message('orders.CheckedReply', {
    shape: t.object({ ok: t.boolean() }),
    schema: '{"title":"orders.CheckedReply","type":"object"}',
  });
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(Plain, CheckedReply, () => ({ ok: true }));
  assert.throws(
    () => app.contracts(),
    (error) => error instanceof InvalidContractError && /carries its own checked-in schema/.test(error.message),
  );
});

appTest('a subscription declares its response override as the pair document', async () => {
  const pairText = '{"title":"fixtures.WatchOrder.Response","type":"object","$defs":{"initial":{},"update":{}}}';
  const Watch = message('fixtures.WatchOrder', {
    shape: t.object({ orderId: t.string() }),
    responseSchema: pairText,
  });
  const hub = scriptedHub();
  const app = newApp(hub);
  app.subscriptionQueryHandler(Watch, { initial: Order, update: Order }, () => ({ orderId: 'o-1', total: 1 }));

  await app.start();
  await flush();
  const contract = hub.registers[0].contracts[0];
  assert.equal(contract.subscription, true);
  assert.deepEqual(contract.responseSchema, encoder.encode(pairText));
  assert.equal(decoder.decode(contract.responseSchema), pairText);
  assert.equal(contract.schemaOverride, true);
  await stopApp(app, hub);
});

// ---- app.contracts() ------------------------------------------------------------------------

appTest('contracts() answers before and after start, with copies of the documents', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderPlaced, () => ({ orderId: 'o-1' }));
  app.queryHandler(GetOrder, Order, () => ({ orderId: 'o-1', total: 1 }));

  const before = app.contracts();
  assert.deepEqual(
    before.messages.map((contract) => contract.type),
    ['fixtures.GetOrder', 'fixtures.PlaceOrder'],
  );
  assert.deepEqual(before.events, []);
  // No hub ever refused this instance.
  assert.equal(app.rejection(), undefined);
  const payloadBefore = before.messages[1].payloadSchema;
  assert.deepEqual(payloadBefore, PlaceOrder.schemaBytes);

  // The caller owns what it gets: mutating it changes nothing the app declares next time.
  payloadBefore[0] = 0;
  before.messages.pop();
  const again = app.contracts();
  assert.equal(again.messages.length, 2);
  assert.deepEqual(again.messages[1].payloadSchema, PlaceOrder.schemaBytes);

  await app.start();
  await flush();
  const after = app.contracts();
  assert.deepEqual(
    after.messages.map((contract) => contract.type),
    ['fixtures.GetOrder', 'fixtures.PlaceOrder'],
  );
  assert.deepEqual(after.messages[1].responseSchema, OrderPlaced.schemaBytes);
  assert.equal(app.rejection(), undefined);
  await stopApp(app, hub);
});

appTest('the contracts carry the specification golden documents', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.commandHandler(PlaceOrder, OrderPlaced, () => ({ orderId: 'o-1' }));

  const contract = app.contracts().messages[0];
  assert.equal(contract.type, 'fixtures.PlaceOrder');
  assert.equal(contract.payloadVersion, 2);
  assert.equal(contract.responseVersion, 1);
  assert.equal(decoder.decode(contract.payloadSchema), canonicalJson(goldenPayload));
  assert.deepEqual(JSON.parse(decoder.decode(contract.payloadSchema)), goldenPayload);
  assert.equal(decoder.decode(contract.responseSchema), canonicalJson(goldenReply));
  assert.deepEqual(JSON.parse(decoder.decode(contract.responseSchema)), goldenReply);
  await app.shutdown();
});

// ---- local refusals -------------------------------------------------------------------------

appTest('a missing, extra, oversized or versionless schema is refused before the stream opens', async () => {
  const cases = [
    {
      what: 'a missing document',
      definition: handBuilt('t.Missing', { schema: '', schemaBytes: new Uint8Array() }),
      message: /must be a JSON object/,
    },
    {
      what: 'no document at all',
      definition: handBuilt('t.Absent', { schemaBytes: null }),
      message: /has no JSON Schema document/,
    },
    {
      what: 'content after the document',
      definition: handBuilt('t.Extra', { schema: '{"$schema":"x"} {}' }),
      message: /not valid JSON/,
    },
    {
      what: 'a document over 64 KiB',
      definition: handBuilt('t.Big', { schema: `{"$schema":"x","padding":"${'a'.repeat(64 * 1024)}"}` }),
      message: /over the limit/,
    },
    {
      what: 'a version below 1',
      definition: handBuilt('t.Versionless', { version: 0 }),
      message: /positive 32-bit integer/,
    },
    {
      what: 'bytes that are not UTF-8',
      definition: handBuilt('t.Broken', { schema: '{"$schema":"x"}', schemaBytes: new Uint8Array([0x7b, 0xff, 0x7d]) }),
      message: /not valid UTF-8/,
    },
    {
      what: 'bytes that differ from the schema text',
      definition: handBuilt('t.Split', { schema: '{"$schema":"x"}', schemaBytes: encoder.encode('{"$schema":"y"}') }),
      message: /differ from its schema text/,
    },
  ];

  for (const { what, definition, message: pattern } of cases) {
    const hub = scriptedHub();
    const app = newApp(hub);
    app.commandHandler(definition, OrderPlaced, () => ({ orderId: 'o-1' }));

    assert.throws(
      () => app.contracts(),
      (error) => error instanceof InvalidContractError && pattern.test(error.message),
      what,
    );
    await assert.rejects(
      app.start(),
      (error) => error instanceof InvalidContractError && pattern.test(error.message),
      what,
    );
    // Nothing connected: the contract is checked before the dial.
    assert.equal(hub.received.length, 0, what);
  }
});

const WatchOrder = message('fixtures.WatchOrder', { shape: t.object({ orderId: t.string() }) });

appTest('a streaming query declares its item type as the response', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.streamingQueryHandler(GetOrder, Order, async function* () {
    yield { orderId: 'o-1', total: 1 };
  });

  await app.start();
  await flush();
  const contract = hub.registers[0].contracts[0];
  assert.equal(contract.type, 'fixtures.GetOrder');
  assert.equal(contract.kind, ContractKind.CONTRACT_KIND_QUERY);
  assert.equal(contract.subscription, false);
  assert.equal(contract.responseVersion, Order.version);
  assert.deepEqual(contract.responseSchema, Order.schemaBytes);
  assert.deepEqual(hub.registers[0].queryTypes, ['fixtures.GetOrder']);
  assert.deepEqual(hub.registers[0].subscriptionQueryTypes, []);
  await stopApp(app, hub);
});

appTest('a subscription declares the pair document and the subscription flag', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.subscriptionQueryHandler(WatchOrder, { initial: Order, update: Order }, () => ({ orderId: 'o-1', total: 1 }));

  await app.start();
  await flush();
  const register = hub.registers[0];
  assert.deepEqual(register.queryTypes, ['fixtures.WatchOrder']);
  assert.deepEqual(register.subscriptionQueryTypes, ['fixtures.WatchOrder']);
  const contract = register.contracts[0];
  assert.equal(contract.kind, ContractKind.CONTRACT_KIND_QUERY);
  assert.equal(contract.subscription, true);
  assert.equal(contract.responseVersion, Order.version);
  const response = JSON.parse(decoder.decode(contract.responseSchema));
  assert.equal(response.$schema, 'https://json-schema.org/draft/2020-12/schema');
  assert.equal(response.title, 'fixtures.WatchOrder.Response');
  assert.equal(response.type, 'object');
  assert.deepEqual(Object.keys(response.$defs), ['initial', 'update']);
  assert.deepEqual(response.$defs.initial, {
    type: 'object',
    properties: { orderId: { type: 'string' }, total: { type: 'integer' } },
    required: ['orderId', 'total'],
  });
  assert.deepEqual(response.$defs.update, response.$defs.initial);
  assert.equal(contract.schemaOverride, false);
  await stopApp(app, hub);
});

appTest('a subscription whose initial or update type carries a checked-in schema is refused', () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  const Checked = message('fixtures.CheckedInitial', {
    shape: t.object({ orderId: t.string() }),
    schema: '{"title":"fixtures.CheckedInitial","type":"object"}',
  });
  app.subscriptionQueryHandler(WatchOrder, { initial: Checked, update: Order }, () => ({ orderId: 'o-1' }));

  assert.throws(
    () => app.contracts(),
    (error) =>
      error instanceof InvalidContractError &&
      /fixtures\.WatchOrder.*pair titled 'fixtures\.WatchOrder\.Response'/.test(error.message),
  );
});
