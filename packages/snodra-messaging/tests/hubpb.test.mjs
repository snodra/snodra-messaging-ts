import assert from 'node:assert/strict';
import test from 'node:test';
import { ClientMessage, HubClient, HubService, ProcessorStatus, Register } from '../dist/hubpb/hub.js';

test('imports the generated bindings under ESM and round-trips a client message', () => {
  const register = Register.create({
    serviceName: 'orders-service',
    instanceId: 'i-1',
    commandTypes: ['orders.PlaceOrder'],
    queryTypes: ['orders.GetOrder'],
    initialPermits: 10,
    loadFactor: 100,
    tags: { zone: 'eu-1' },
    clientVersion: 'snodra-messaging/0.1.0',
  });
  const message = ClientMessage.create({ message: { $case: 'register', register } });

  const decoded = ClientMessage.decode(ClientMessage.encode(message).finish());

  assert.deepEqual(decoded, message);
  assert.equal(decoded.message?.$case, 'register');
  assert.equal(decoded.message?.register.serviceName, 'orders-service');
});

test('round-trips a generated 64-bit field as bigint', () => {
  const status = ProcessorStatus.create({ processedTotal: 9007199254740993n });
  const decoded = ProcessorStatus.decode(ProcessorStatus.encode(status).finish());

  assert.equal(decoded.processedTotal, 9007199254740993n);
});

test('exposes the generated grpc-js service definition', () => {
  assert.equal(HubService.connect.path, '/snodra.hub.v1.Hub/Connect');
  assert.equal(HubService.connect.requestStream, true);
  assert.equal(HubService.connect.responseStream, true);
  assert.equal(typeof HubClient, 'function');
});
