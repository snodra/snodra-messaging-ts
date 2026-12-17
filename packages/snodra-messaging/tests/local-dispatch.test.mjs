import assert from 'node:assert/strict';
import test from 'node:test';
import { MemoryStore, message, NoTelemetry, SagaCommandFailed, saga, t } from '../dist/index.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { SagaRegistry } from '../dist/internal/saga-registry.js';
import { SagaStage } from '../dist/internal/saga-stage.js';
import { encodeMessageValue } from '../dist/message.js';
import { currentTransaction } from '../dist/store.js';
import { fakeClock } from './fake-clock.mjs';

const Order = message('orders.OrderPlaced', { shape: t.object({ id: t.string() }) });
const VersionTwo = message('orders.OtherOrder', { version: 2, shape: t.object({}) });

async function setup(definition) {
  const { LocalDispatcher } = await import('../dist/internal/local-dispatch.js').catch(() => ({}));
  assert.ok(LocalDispatcher, 'the local dispatcher is available');
  const store = new MemoryStore();
  const clock = fakeClock(10);
  const sagas = new SagaRegistry();
  if (definition) sagas.add(definition);
  const registry = new EventRegistry(sagas);
  const stage = new SagaStage({ store, registry: sagas, clock, maxAttempts: 1, telemetry: new NoTelemetry() });
  const dispatcher = new LocalDispatcher({ store, registry, clock, sagaStage: stage });
  return {
    store,
    registry,
    dispatch: (id, definition, value, headers) =>
      dispatcher.dispatch(id, definition.type, encodeMessageValue(definition, value), headers),
  };
}

test('ordinary local handlers have independent, positionless processor markers; a repeat is duplicate', async () => {
  const { store, registry, dispatch } = await setup();
  const seen = [];
  const record = store.processed.record.bind(store.processed);
  store.processed.record = async (marker, tx) => {
    assert.deepEqual(Object.keys(marker).sort(), ['id', 'processedAtMs', 'type']);
    return record(marker, tx);
  };
  for (const processor of ['reports', 'default']) {
    registry.add(Order, (order, context) => seen.push([processor, order.id, context.correlationId, context.caller]), {
      processingGroup: processor,
    });
  }
  const deliver = () => dispatch('partner:one', Order, Order({ id: 'one' }), { correlationId: 'original' });
  assert.equal(await deliver(), 'handled');
  assert.equal(await deliver(), 'duplicate');
  assert.deepEqual(seen, [
    ['default', 'one', 'original', undefined],
    ['reports', 'one', 'original', undefined],
  ]);
  for (const processor of ['default', 'reports']) {
    assert.equal(await store.processed.exists(`processor:${processor}:partner:one`), true);
  }
});

test('no interest and a skipped version run nothing and leave no processor marker', async () => {
  const { store, registry, dispatch } = await setup();
  assert.equal(await dispatch('absent', Order, Order({ id: 'one' })), 'no-interest');
  registry.add(VersionTwo, () => assert.fail('version 2 handler received version 1'));
  assert.equal(await dispatch('version-one', VersionTwo, VersionTwo({})), 'skipped');
  assert.equal(await store.processed.exists('processor:default:absent'), false);
  assert.equal(await store.processed.exists('processor:default:version-one'), false);
  await assert.rejects(dispatch('bad', VersionTwo, VersionTwo({}), { 'snodra-schema-version': '01' }), {
    code: 'INVALID_REQUEST',
  });
});

test('handled notices stay handled on duplicate after ending, and repeated unclaimed notices stay unclaimed', async () => {
  let sagaId;
  let applied = 0;
  const definition = saga('orders.Payment', { state: t.object({}) })
    .initial(() => ({}))
    .start(Order, { association: 'id' }, (_state, _event, context) => {
      sagaId = context.sagaId;
    })
    .commandFailed({ end: true }, () => {
      applied += 1;
    });
  const { store, dispatch } = await setup(definition);
  assert.equal(await dispatch('start', Order, Order({ id: 'one' })), 'handled');
  const notice = SagaCommandFailed({
    sagaId,
    commandType: 'orders.Charge',
    idempotencyKey: `${sagaId}:0`,
    reason: 'FAILED',
    message: 'refused',
  });
  const deliver = (id) => dispatch(id, SagaCommandFailed, notice);
  assert.equal(await deliver('failed:first'), 'handled');
  assert.equal(await deliver('failed:first'), 'handled');
  assert.equal(await deliver('failed:second'), 'unclaimed');
  assert.equal(await deliver('failed:second'), 'unclaimed');
  assert.equal(applied, 1);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:failed:second'), false);
});

test('local stage 1 owns its transaction under an ambient caller and still runs other processors and stage 2 on failure', async () => {
  let sagaRan = false;
  const definition = saga('orders.Payment', { state: t.object({}) })
    .initial(() => ({}))
    .start(Order, { association: 'id' }, () => {
      sagaRan = true;
    });
  const { store, registry, dispatch } = await setup(definition);
  const failed = new Error('ordinary handler failed');
  const rollback = new Error('ambient caller rolled back');
  let ambient;
  registry.add(Order, async () => {
    assert.notEqual(currentTransaction(), ambient);
    await store.processed.record({ id: 'body-rolled-back', type: Order.type, processedAtMs: 10 });
    throw failed;
  });
  registry.add(
    Order,
    async () => {
      assert.notEqual(currentTransaction(), ambient);
      await store.processed.record({ id: 'body-committed', type: Order.type, processedAtMs: 10 });
    },
    { processingGroup: 'reports' },
  );
  await assert.rejects(
    store.transaction(async (tx) => {
      ambient = tx;
      await assert.rejects(dispatch('under-caller', Order, Order({ id: 'one' })), failed);
      throw rollback;
    }),
    rollback,
  );
  assert.equal(sagaRan, true);
  assert.equal(await store.sagas.markers.exists('saga:orders.Payment:under-caller'), true);
  assert.equal(await store.processed.exists('processor:default:under-caller'), false);
  assert.equal(await store.processed.exists('body-rolled-back'), false);
  assert.equal(await store.processed.exists('processor:reports:under-caller'), true);
  assert.equal(await store.processed.exists('body-committed'), true);
});
