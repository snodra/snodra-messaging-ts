import assert from 'node:assert/strict';
import test from 'node:test';
import { t } from '../dist/shape.js';

test('the builder returns frozen shapes and copies an object field record', () => {
  const fields = { id: t.string() };
  const shape = t.object(fields);
  fields.id = t.integer();
  assert.equal(shape.kind, 'object');
  assert.equal(shape.fields.id.kind, 'string');
  assert.ok(Object.isFrozen(shape));
  assert.ok(Object.isFrozen(shape.fields));
  assert.ok(Object.isFrozen(t.string()));
});

test('the builder wraps and nests every shape', () => {
  assert.equal(t.array(t.integer()).item.kind, 'integer');
  assert.equal(t.set(t.string()).item.kind, 'string');
  assert.equal(t.map(t.boolean()).value.kind, 'boolean');
  assert.equal(t.nullable(t.timestamp()).inner.kind, 'timestamp');
  assert.equal(t.optional(t.uuid()).inner.kind, 'uuid');
  assert.equal(t.object({ nested: t.object({ any: t.anyJson() }) }).fields.nested.kind, 'object');
});

test('the builder refuses a non-shape and an invalid enum', () => {
  assert.throws(() => t.array({}), /needs a shape/);
  assert.throws(() => t.set(null), /needs a shape/);
  assert.throws(() => t.map('x'), /needs a shape/);
  assert.throws(() => t.nullable(3), /needs a shape/);
  assert.throws(() => t.optional(undefined), /needs a shape/);
  assert.throws(() => t.object(null), /needs a field record/);
  assert.throws(() => t.object([]), /needs a field record/);
  assert.throws(() => t.object({ id: 1 }), /needs a shape/);
  assert.throws(() => t.enum([]), /at least one value/);
  assert.throws(() => t.enum(['a', 'a']), /repeated/);
  assert.throws(() => t.enum(['a', 1]), /must be strings/);
});

test('an enum keeps its declaration order and is frozen', () => {
  const shape = t.enum(['high', 'low']);
  assert.deepEqual(shape.values, ['high', 'low']);
  assert.ok(Object.isFrozen(shape.values));
});
