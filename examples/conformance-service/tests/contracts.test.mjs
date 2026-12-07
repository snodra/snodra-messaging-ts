import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { App } from 'snodra-messaging';
import { envFrom } from '../dist/env.js';
import { registerHandlers } from '../dist/handlers.js';

const base = {
  CONFORMANCE_SERVICE_NAME: 'conformance-typescript',
  CONFORMANCE_INSTANCE_ID: 'instance-7',
  CONFORMANCE_HUBS: '127.0.0.1:7000',
  CONFORMANCE_JWKS_URL: 'http://127.0.0.1:9000/jwks',
  CONFORMANCE_ISSUER: 'https://issuer.test',
};

function bytes(name) {
  return new Uint8Array(readFileSync(new URL(`../schemas/${name}.schema.json`, import.meta.url)));
}

function contracts(environ) {
  const env = envFrom(environ);
  const app = new App(env.settings);
  registerHandlers(app, env);
  return app.contracts().messages;
}

test('every handled type declares the shared payload and response documents', () => {
  const messages = contracts(base);
  const byType = new Map(messages.map((contract) => [contract.type, contract]));
  const expected = {
    'conformance.Echo': ['conformance.Echo.v1', 'conformance.Echo.Response.v1'],
    'conformance.EchoQuery': ['conformance.EchoQuery.v1', 'conformance.EchoQuery.Response.v1'],
    'conformance.Done': ['conformance.Done.v1', 'conformance.Done.Response.v1'],
    'conformance.Versioned': ['conformance.Versioned.v2', 'conformance.VersionedAnswer.v3'],
    'conformance.Sleep': ['conformance.Sleep.v1', 'conformance.Sleep.Response.v1'],
    'conformance.SleepQuery': ['conformance.SleepQuery.v1', 'conformance.SleepQuery.Response.v1'],
    'conformance.SharedQuery': ['conformance.SharedQuery.v1', 'conformance.SharedQuery.Response.v1'],
    'conformance.Stream': ['conformance.Stream.v1', 'conformance.Stream.Response.v1'],
    'conformance.Watch': ['conformance.Watch.v1', 'conformance.Watch.Response.v1'],
    'conformance.Emit': ['conformance.Emit.v1', 'conformance.Emit.Response.v1'],
    'conformance.Send': ['conformance.Send.v1', 'conformance.Send.Response.v1'],
    'conformance.Outcome': ['conformance.Outcome.v1', 'conformance.Outcome.Response.v1'],
    'conformance.View': ['conformance.View.v1', 'conformance.View.Response.v1'],
    'conformance.Relay': ['conformance.Relay.v1', 'conformance.Relay.Response.v1'],
    'conformance.Fail': ['conformance.Fail.v1', 'conformance.Fail.Response.v1'],
    'conformance.Strict': ['conformance.Strict.v1', 'conformance.Strict.Response.v1'],
    'conformance.Guarded': ['conformance.Guarded.v1', 'conformance.Guarded.Response.v1'],
  };
  assert.equal(messages.length, Object.keys(expected).length);
  for (const [type, [payload, response]] of Object.entries(expected)) {
    const contract = byType.get(type);
    assert.ok(contract, `${type} is declared`);
    assert.deepEqual(contract.payloadSchema, bytes(payload), `${type} payload`);
    assert.deepEqual(contract.responseSchema, bytes(response), `${type} response`);
    assert.equal(contract.schemaOverride, true);
  }
});

test('the versions, flags and kinds follow the contract', () => {
  const byType = new Map(contracts(base).map((contract) => [contract.type, contract]));
  assert.equal(byType.get('conformance.Versioned').payloadVersion, 2);
  assert.equal(byType.get('conformance.Versioned').responseVersion, 3);
  assert.equal(byType.get('conformance.Echo').responseVersion, 1);
  assert.equal(byType.get('conformance.Watch').subscription, true);
  assert.equal(byType.get('conformance.Watch').kind, 'query');
  assert.equal(byType.get('conformance.SharedQuery').shared, true);
  assert.equal(byType.get('conformance.SharedQuery').kind, 'query');
  assert.equal(byType.get('conformance.Echo').kind, 'command');
  assert.equal(byType.get('conformance.EchoQuery').kind, 'query');
});

test('conformance.Guarded is served only with a JWKS', () => {
  const without = contracts({
    ...base,
    CONFORMANCE_JWKS_URL: undefined,
    CONFORMANCE_ISSUER: undefined,
  });
  assert.equal(
    without.some((contract) => contract.type === 'conformance.Guarded'),
    false,
  );
  assert.equal(without.length, 16);
});
