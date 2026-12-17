import assert from 'node:assert/strict';
import test from 'node:test';
import {
  App,
  ConfigurationError,
  InvalidContractError,
  MemoryEventStore,
  MemoryStore,
  message,
  RegistrationClosedError,
  SagaCommandFailed,
  saga,
  t,
} from '../dist/index.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { scriptedHub } from './scripted-hub.mjs';

const contractsTest = (name, fn) => test(name, { timeout: 5000 }, fn);

const encoder = new TextEncoder();

const OrderPlaced = message('orders.OrderPlaced', { shape: t.object({ orderId: t.string() }) });
const OrderShipped = message('orders.OrderShipped', {
  version: 2,
  shape: t.object({ orderId: t.string() }),
});

contractsTest(
  'Register includes saga event contracts but excludes the local failure notice, even with an ordinary handler',
  async () => {
    const hub = scriptedHub();
    const app = newApp(hub);
    app.saga(
      saga('orders.Shipping', { state: t.object({}) })
        .initial(() => ({}))
        .start(OrderShipped, { association: 'orderId' }, () => {})
        .commandFailed({}, () => {}),
    );
    app.eventHandler(OrderPlaced, () => {});
    app.eventHandler(SagaCommandFailed, () => {});
    try {
      await app.start();
      await flush();
      assert.deepEqual(
        hub.registers[0].eventContracts.map((contract) => [contract.type, contract.payloadVersion]),
        [
          [OrderPlaced.type, 1],
          [OrderShipped.type, 2],
        ],
      );
      assert.deepEqual(
        app.contracts().events.map((contract) => contract.type),
        [OrderPlaced.type, OrderShipped.type],
      );
      assert.throws(() => app.saga(undefined), RegistrationClosedError);
    } finally {
      await stopApp(app, hub);
    }
  },
);

contractsTest('a saga contract cannot disagree with an ordinary handler’s document', () => {
  const app = newApp(scriptedHub());
  app.saga(
    saga('orders.Shipping', { state: t.object({}) })
      .initial(() => ({}))
      .start(OrderPlaced, { association: 'orderId' }, () => {}),
  );
  app.eventHandler(message(OrderPlaced.type, { shape: t.object({ tracking: t.string() }) }), () => {});
  assert.throws(() => app.contracts(), {
    name: 'InvalidContractError',
    message: /orders\.Shipping.*different schemas/,
  });
});

function newApp(hub, overrides = {}) {
  return new App(
    { serviceName: 'orders-service', instanceId: 'instance-1', hubAddress: 'static://hub:7000', ...overrides },
    { dial: () => hub.client, store: new MemoryStore(), eventStore: new MemoryEventStore() },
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

/** A definition that did not come from `message()`, as a third-party or a test may hand-build one. */
function handBuilt(type, schema) {
  const definition = (value) => value;
  Object.defineProperties(definition, {
    type: { value: type, enumerable: true },
    version: { value: 1, enumerable: true },
    shape: { value: t.object({ id: t.string() }), enumerable: true },
    schema: { value: schema, enumerable: true },
    schemaBytes: { value: encoder.encode(schema), enumerable: true },
    schemaOverride: { value: true, enumerable: true },
  });
  return definition;
}

contractsTest('Register.event_contracts carries one contract per consumed type, sorted, with its version', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.eventHandler(OrderShipped, function shipHandler() {});
  app.eventHandler(OrderPlaced, function placeHandler() {});
  try {
    await app.start();
    await flush();
    const [register] = hub.registers;
    assert.ok(register);
    assert.deepEqual(
      register.eventContracts.map((contract) => contract.type),
      ['orders.OrderPlaced', 'orders.OrderShipped'],
    );
    const [placed, shipped] = register.eventContracts;
    assert.ok(placed && shipped);
    assert.equal(placed.payloadVersion, 1);
    assert.deepEqual(Buffer.from(placed.payloadSchema), Buffer.from(OrderPlaced.schemaBytes));
    assert.equal(placed.schemaOverride, false);
    assert.equal(shipped.payloadVersion, 2);
    assert.deepEqual(Buffer.from(shipped.payloadSchema), Buffer.from(OrderShipped.schemaBytes));
    assert.deepEqual(
      app.contracts().events.map((contract) => contract.type),
      ['orders.OrderPlaced', 'orders.OrderShipped'],
    );
  } finally {
    await stopApp(app, hub);
  }
});

contractsTest('a checked-in schema is the contract, byte for byte, and marks the override', async () => {
  const hub = scriptedHub();
  const override =
    '{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"orders.Special","type":"object"}';
  const Special = message('orders.Special', { shape: t.object({ id: t.string() }), schema: override });
  const app = newApp(hub);
  app.eventHandler(Special, function specialHandler() {});
  try {
    await app.start();
    await flush();
    const [contract] = hub.registers[0].eventContracts;
    assert.ok(contract);
    assert.equal(contract.type, 'orders.Special');
    assert.equal(contract.schemaOverride, true);
    assert.deepEqual(Buffer.from(contract.payloadSchema), Buffer.from(override));
    assert.deepEqual(Buffer.from(app.contracts().events[0].schema), Buffer.from(override));
  } finally {
    await stopApp(app, hub);
  }
});

contractsTest('a type handled in two processors with one version and one schema is one contract', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.eventHandler(OrderPlaced, function defaultHandler() {});
  app.eventHandler(OrderPlaced, function billingHandler() {}, { processingGroup: 'billing' });
  try {
    await app.start();
    await flush();
    assert.deepEqual(
      hub.registers[0].eventContracts.map((contract) => contract.type),
      ['orders.OrderPlaced'],
    );
  } finally {
    await stopApp(app, hub);
  }
});

contractsTest('two versions of one type across processors are refused, naming both handlers', () => {
  const hub = scriptedHub();
  const first = message('orders.Placed', { shape: t.object({ id: t.string() }) });
  const second = message('orders.Placed', { version: 2, shape: t.object({ id: t.string() }) });
  const app = newApp(hub);
  app.eventHandler(first, function firstHandler() {});

  assert.throws(
    () => app.eventHandler(second, function secondHandler() {}, { processingGroup: 'billing' }),
    (error) => {
      assert.ok(error instanceof InvalidContractError);
      assert.match(error.message, /firstHandler in processor 'default' \(version 1\)/);
      assert.match(error.message, /secondHandler in processor 'billing' \(version 2\)/);
      assert.match(error.message, /different versions/);
      return true;
    },
  );
});

contractsTest('two schemas of one type across processors are refused at start, naming both handlers', async () => {
  const hub = scriptedHub();
  const first = message('orders.Placed', { shape: t.object({ id: t.string() }) });
  const second = message('orders.Placed', { shape: t.object({ id: t.string(), note: t.string() }) });
  const app = newApp(hub);
  app.eventHandler(first, function firstHandler() {});
  app.eventHandler(second, function secondHandler() {}, { processingGroup: 'billing' });

  await assert.rejects(app.start(), (error) => {
    assert.ok(error instanceof InvalidContractError);
    assert.match(error.message, /firstHandler in processor 'default'/);
    assert.match(error.message, /secondHandler in processor 'billing'/);
    assert.match(error.message, /different schemas/);
    return true;
  });
  await app.shutdown();
});

contractsTest('an event schema over the hub limit fails start locally', async () => {
  const hub = scriptedHub();
  const huge = `{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"orders.Huge","type":"object","description":"${'x'.repeat(70_000)}"}`;
  const Huge = handBuilt('orders.Huge', huge);
  const app = newApp(hub);
  app.eventHandler(Huge, function hugeHandler() {});

  await assert.rejects(app.start(), (error) => {
    assert.ok(error instanceof InvalidContractError);
    assert.match(error.message, /orders\.Huge/);
    return true;
  });
  await app.shutdown();
});

contractsTest('registration closes at start, and a processor name outside the pattern is refused', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  app.eventHandler(OrderPlaced, function placeHandler() {});
  assert.throws(
    () => app.eventHandler(OrderPlaced, function badHandler() {}, { processingGroup: 'Billing' }),
    ConfigurationError,
  );
  try {
    await app.start();
    await flush();
    assert.throws(() => app.eventHandler(OrderPlaced, function lateHandler() {}), RegistrationClosedError);
  } finally {
    await stopApp(app, hub);
  }
});

contractsTest('a service that only publishes declares no event contract', async () => {
  const hub = scriptedHub();
  const app = newApp(hub);
  try {
    await app.start();
    await flush();
    assert.deepEqual(hub.registers[0].eventContracts, []);
    assert.deepEqual(app.contracts().events, []);
  } finally {
    await stopApp(app, hub);
  }
});

contractsTest('the registry lists default first, then the other processors by name', () => {
  const registry = new EventRegistry();
  registry.add(OrderPlaced, function zetaHandler() {}, { processingGroup: 'zeta' });
  registry.add(OrderPlaced, function alphaHandler() {}, { processingGroup: 'alpha' });
  registry.add(OrderPlaced, function defaultHandler() {});
  assert.deepEqual(registry.processors(), ['default', 'alpha', 'zeta']);
  assert.deepEqual(registry.types('default'), ['orders.OrderPlaced']);
  assert.equal(registry.version('alpha', 'orders.OrderPlaced'), 1);
});
