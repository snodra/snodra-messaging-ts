import assert from 'node:assert/strict';
import test from 'node:test';
import { ErrorCode } from '../dist/hubpb/hub.js';
import * as snodra from '../dist/index.js';
import { errorFromWire, errorToWire } from '../dist/internal/error-wire.js';

const sagaModule = new URL('../dist/saga.js', import.meta.url);
const scopeModule = new URL('../dist/internal/saga-scope.js', import.meta.url);
const { saga, SagaError, ConfigurationError, message, t } = snodra;
const state = t.object({ step: t.enum(['charging', 'charged']) });
const Placed = message('orders.Placed', { shape: t.object({ orderId: t.string(), quantity: t.integer() }) });
const build = (factory = () => ({ step: 'charging' })) => saga('orders.Payment', { state }).initial(factory);
const handle = () => {};
const start = (definition) => definition.start(Placed, { association: 'orderId' }, handle);
const isSagaError = (error) =>
  typeof SagaError === 'function' &&
  error instanceof SagaError &&
  error instanceof ConfigurationError &&
  error.code === 'CONFIGURATION';

test('rejects blank, padded and colon-delimited saga names', () => {
  for (const name of ['', ' ', ' orders.Payment', 'orders.Payment ', 'orders:Payment']) {
    assert.throws(() => saga(name, { state }), isSagaError);
  }
});

test('rejects a non-object state shape and a non-function initial factory', () => {
  for (const invalid of [undefined, t.string(), { kind: 'object' }]) {
    assert.throws(() => saga('orders.Payment', { state: invalid }), isSagaError);
  }
  assert.throws(() => build(null), isSagaError);
});

test('rejects missing, mixed and invalid event routes', () => {
  const definition = build();
  for (const route of [
    null,
    {},
    { key: 'id' },
    { value: () => 'a' },
    { key: 'id', value: 'a' },
    { association: 'orderId', header: 'order-id' },
    { association: 'orderId', value: () => 'a' },
    { association: 'quantity' },
    { association: 'other' },
    { header: '' },
    { header: 'id', key: 42 },
  ]) {
    assert.throws(() => definition.start(Placed, route, handle), isSagaError);
    assert.throws(() => definition.on(Placed, route, handle), isSagaError);
  }
});

test('rejects duplicate deadlines and command-failure handlers within one definition', () => {
  const definition = build();
  const deadline = definition.deadline('expire', {}, handle);
  assert.throws(() => deadline.deadline('expire', {}, handle), isSagaError);
  const failure = definition.commandFailed({}, handle);
  assert.throws(() => failure.commandFailed({}, handle), isSagaError);
  assert.ok(definition.deadline('expire', {}, handle));
  assert.ok(definition.commandFailed({}, handle));
});

test('builder methods create frozen definitions and snapshot ordered routes', async () => {
  const { sagaDefinitionData } = await import(sagaModule);
  const original = build();
  const options = { association: 'orderId', end: true };
  const started = original.start(Placed, options, handle);
  options.association = 'quantity';
  options.end = false;
  const handled = started
    .on(Placed, { header: 'partner-id' }, handle)
    .on(Placed, { key: 'derived', value: (event) => event.orderId }, handle);
  const deadline = handled.deadline('expire', {}, handle);
  const failure = deadline.commandFailed({}, handle);
  const definitions = [original, started, handled, deadline, failure];
  assert.equal(new Set(definitions).size, definitions.length);
  assert.ok(definitions.every(Object.isFrozen));
  assert.equal(sagaDefinitionData(original).events.length, 0);
  assert.equal(sagaDefinitionData(started).events.length, 1);
  const event = Placed({ orderId: 'o-1', quantity: 1 });
  const routes = sagaDefinitionData(handled).events;
  assert.deepEqual(
    routes.map((route) => route.key),
    ['orderId', 'partner-id', 'derived'],
  );
  assert.deepEqual(
    routes.map((route) => route.value(event, { 'partner-id': 'p-1' })),
    ['o-1', 'p-1', 'o-1'],
  );
  assert.equal(routes[0].end, true);
  assert.equal(routes[1].value(event, { 'partner-id': '   ' }), undefined);
  assert.equal(routes[1].value(event, {}), undefined);
});

test('registration validation checks initial encoding without running a handler', async () => {
  const { validateSagaDefinition } = await import(sagaModule);
  let calls = 0;
  const definition = build(() => {
    calls += 1;
    return { step: 'charging' };
  });
  assert.equal(calls, 0);
  assert.throws(() => validateSagaDefinition(definition), isSagaError);
  validateSagaDefinition(start(definition));
  assert.equal(calls, 1);
  assert.throws(() => validateSagaDefinition(start(build(() => ({ step: 'invalid' })))), isSagaError);

  // The message codec writes explicit null for a nullable integer but refuses that token on read.
  const nullable = saga('orders.Nullable', { state: t.object({ count: t.nullable(t.integer()) }) }).initial(() => ({
    count: null,
  }));
  assert.throws(() => validateSagaDefinition(start(nullable)), isSagaError);

  const typed = saga('orders.Typed', {
    state: t.object({ at: t.timestamp(), labels: t.set(t.string()), data: t.bytes() }),
  }).initial(() => ({ at: new Date(0), labels: new Set(['first']), data: Uint8Array.of(42) }));
  validateSagaDefinition(start(typed));
});

test('a string-map event can route by one of its keys', async () => {
  const { sagaDefinitionData } = await import(sagaModule);
  const Labels = message('orders.Labels', { shape: t.map(t.string()) });
  const definition = build().on(Labels, { association: 'orderId' }, handle);
  const route = sagaDefinitionData(definition).events[0];
  assert.equal(route.value(Labels({ orderId: 'o-1' }), {}), 'o-1');
  assert.equal(route.value(Labels({}), {}), undefined);
});

test('start keys escape each part and forceNew starts have no key', async () => {
  const { sagaStartKey } = await import(sagaModule);
  assert.equal(sagaStartKey('a%|=', 'b%|=', 'c%|='), 'a%25%7C%3D|b%25%7C%3D=c%25%7C%3D');
  assert.equal(sagaStartKey('orders.Payment', 'id', 'a', true), undefined);
});

test('saga handler scope survives awaits and unwinds on failure', async () => {
  const { inSagaHandler, runInSagaHandler } = await import(scopeModule);
  assert.equal(inSagaHandler(), false);
  const running = runInSagaHandler(async () => {
    await Promise.resolve();
    assert.equal(inSagaHandler(), true);
    throw new Error('handler failure');
  });
  assert.equal(inSagaHandler(), false);
  await assert.rejects(running, /handler failure/);
  assert.equal(inSagaHandler(), false);
});

test('the failure notice is a version-one message with the store reasons', () => {
  const { SagaCommandFailed, SAGA_COMMAND_FAILED_TYPE } = snodra;
  assert.equal(SAGA_COMMAND_FAILED_TYPE, 'snodra.SagaCommandFailed');
  assert.equal(SagaCommandFailed.type, SAGA_COMMAND_FAILED_TYPE);
  assert.equal(SagaCommandFailed.version, 1);
  const value = { sagaId: 'id', commandType: 'orders.Charge', idempotencyKey: 'key', message: 'failed' };
  for (const reason of ['NO_HANDLER', 'DENIED', 'INVALID', 'FAILED', 'UNKNOWN_OUTCOME', 'EXHAUSTED']) {
    assert.deepEqual(SagaCommandFailed({ ...value, reason }), { ...value, reason });
  }
  assert.throws(() => SagaCommandFailed({ ...value, reason: 'OTHER' }), /reason/);
});

test('local external failure markers preserve their cause and use the exact wire bytes', () => {
  const {
    HandlerError,
    RetryableError,
    UnknownOutcomeError,
    retryable,
    unknownOutcome,
    isRetryable,
    isUnknownOutcome,
  } = snodra;
  assert.equal(snodra.IDEMPOTENCY_KEY_HEADER, 'idempotency-key');
  const cause = new Error('partner failed');
  const transient = retryable(cause);
  const ambiguous = unknownOutcome(cause);
  for (const [error, Class, marker] of [
    [transient, RetryableError, 'retryable'],
    [ambiguous, UnknownOutcomeError, 'unknown-outcome'],
  ]) {
    assert.ok(error instanceof Class);
    assert.ok(error instanceof HandlerError);
    assert.equal(error.cause, cause);
    assert.equal(error.code, 'HANDLER_ERROR');
    assert.equal(Buffer.from(errorToWire('request', error).details).toString(), `{"snodra":"${marker}"}`);
  }
  assert.ok(isRetryable(transient));
  assert.ok(isUnknownOutcome(ambiguous));
  assert.ok(!isRetryable(ambiguous));
  assert.ok(!isUnknownOutcome(transient));
  assert.ok(isRetryable(new HandlerError('local', { details: { snodra: 'retryable' } })));
  assert.ok(!isRetryable(new HandlerError('local', { code: 'INVALID_REQUEST', details: { snodra: 'retryable' } })));
  assert.ok(!isRetryable(new Error('plain error')));
});

for (const [marker, classifier] of [
  ['retryable', snodra.isRetryable],
  ['unknown-outcome', snodra.isUnknownOutcome],
]) {
  test(`received ${marker} classification uses raw details with only surrounding whitespace ignored`, () => {
    assert.equal(typeof classifier, 'function');
    for (const [text, expected] of [
      [`{"snodra":"${marker}"}`, true],
      [`  {"snodra":"${marker}"}\n`, true],
      [`{ "snodra" : "${marker}" }`, false],
      [`{"snodra":"other","snodra":"${marker}"}`, false],
      [`\uFEFF{"snodra":"${marker}"}`, false],
      ['not JSON', false],
      ['', false],
    ]) {
      const details = Buffer.from(text);
      const received = errorFromWire('orders.Charge', { code: ErrorCode.HANDLER_ERROR, message: 'failed', details });
      details.fill(0);
      assert.equal(classifier(received), expected, JSON.stringify(text));
    }
  });
}
