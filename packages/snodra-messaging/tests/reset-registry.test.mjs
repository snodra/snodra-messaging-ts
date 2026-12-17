import assert from 'node:assert/strict';
import test from 'node:test';
import { ConfigurationError, message, RegistrationClosedError, t } from '../dist/index.js';
import { EventRegistry } from '../dist/internal/event-registry.js';
import { ResetRegistry } from '../dist/internal/reset-registry.js';

const OrderPlaced = message('orders.OrderPlaced', {
  shape: t.object({ orderId: t.string(), quantity: t.integer() }),
});
const OrderShipped = message('orders.OrderShipped', { shape: t.object({ orderId: t.string() }) });

/** An event registry holding the event handlers a reset handler needs in its processor. */
function events({ projections = true, notifications = false } = {}) {
  const registry = new EventRegistry();
  if (projections) {
    registry.add(OrderPlaced, () => {}, { processingGroup: 'projections' });
  }
  if (notifications) {
    registry.add(OrderShipped, () => {}, { processingGroup: 'notifications' });
  }
  registry.add(OrderPlaced, () => {}, { processingGroup: 'default' });
  return registry;
}

test('a reset handler is kept per processor in registration order', () => {
  const registry = new ResetRegistry(events());
  const first = () => {};
  const second = () => {};
  const another = () => {};

  registry.add('projections', first);
  registry.add('projections', second);
  registry.add('default', another);

  assert.deepEqual(registry.handlers('projections'), [first, second]);
  assert.deepEqual(registry.handlers('default'), [another]);
  assert.deepEqual(registry.handlers('notifications'), []);
  assert.deepEqual(registry.processors(), ['default', 'projections']);
});

test('a reset handler needs a processor with an event handler, and a valid name', () => {
  const registry = new ResetRegistry(events());

  registry.add('notifications', () => {});
  assert.throws(
    () => registry.validate((processor) => processor === 'projections', false),
    (error) =>
      error instanceof ConfigurationError && /notifications/.test(error.message) && /event handler/.test(error.message),
  );
  assert.throws(
    () => registry.add('Projections!', () => {}),
    (error) => error instanceof ConfigurationError && /processor name/.test(error.message),
  );
  assert.throws(() => registry.add('projections', undefined), TypeError);
});

test('a reset handler can no longer be registered once the registry is closed', () => {
  const registry = new ResetRegistry(events());
  registry.add('default', () => {});
  registry.close();

  assert.throws(() => registry.add('default', () => {}), RegistrationClosedError);
  assert.throws(() => registry.add('projections', () => {}), RegistrationClosedError);
});
