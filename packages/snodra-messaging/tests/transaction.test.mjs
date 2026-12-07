import assert from 'node:assert/strict';
import test from 'node:test';
import { currentTransaction, NO_TRANSACTION, runInTransaction } from '../dist/index.js';

// The transaction seam: one AsyncLocalStorage holding the transaction bound to the current
// context, so a store operation called without a `tx` joins what a handler or a store's own
// `transaction()` bound, across an await, without a parameter.

const tick = () => new Promise((resolve) => setImmediate(resolve));

function transaction(id) {
  return { inner: { id }, isNone: false };
}

/**
 * A store's transactions, as an add-on implements them: `transaction()` joins the bound one or
 * begins its own, commits on a clean exit and rolls back on an exception.
 */
class StubStore {
  begins = 0;
  commits = 0;
  rollbacks = 0;

  async begin() {
    this.begins += 1;
    return transaction(`tx-${this.begins}`);
  }

  async commit() {
    this.commits += 1;
  }

  async rollback() {
    this.rollbacks += 1;
  }

  plain() {
    return NO_TRANSACTION;
  }

  async transaction(body) {
    const bound = currentTransaction();
    if (bound !== undefined) {
      return body(bound);
    }
    const tx = await this.begin();
    try {
      const result = await runInTransaction(tx, () => body(tx));
      await this.commit(tx);
      return result;
    } catch (error) {
      await this.rollback(tx);
      throw error;
    }
  }
}

test('outside any transaction there is none, and NO_TRANSACTION is it', () => {
  assert.equal(currentTransaction(), undefined);
  assert.equal(NO_TRANSACTION.isNone, true);
  assert.equal(NO_TRANSACTION.inner, undefined);
  // One shared value every plain() hands out: a caller that mutates it would bind nothing.
  assert.equal(Object.isFrozen(NO_TRANSACTION), true);
});

test('runInTransaction binds the transaction across an await, and unbinds it after', async () => {
  const tx = transaction('outer');
  const seen = await runInTransaction(tx, async () => {
    assert.equal(currentTransaction(), tx);
    await tick();
    assert.equal(currentTransaction(), tx);
    await tick();
    return currentTransaction();
  });
  assert.equal(seen, tx);
  assert.equal(currentTransaction(), undefined);
});

test('runInTransaction returns what the callback returns and lets its failure through', async () => {
  const tx = transaction('sync');
  assert.equal(
    runInTransaction(tx, () => 42),
    42,
  );
  const failure = new Error('the body failed');
  assert.throws(
    () =>
      runInTransaction(tx, () => {
        throw failure;
      }),
    failure,
  );
  assert.equal(currentTransaction(), undefined);
});

test('a nested runInTransaction restores the transaction it replaced', () => {
  const outer = transaction('outer');
  const inner = transaction('inner');
  runInTransaction(outer, () => {
    assert.equal(currentTransaction(), outer);
    runInTransaction(inner, () => {
      assert.equal(currentTransaction(), inner);
    });
    assert.equal(currentTransaction(), outer);
  });
  assert.equal(currentTransaction(), undefined);
});

test('two concurrent tasks each see their own transaction', async () => {
  const first = transaction('first');
  const second = transaction('second');
  const seen = [];
  const task = (tx, delay) =>
    runInTransaction(tx, async () => {
      for (let step = 0; step < 3; step += 1) {
        seen.push([tx.inner.id, currentTransaction()?.inner?.id]);
        await new Promise((resolve) => setTimeout(resolve, delay));
      }
    });
  await Promise.all([task(first, 2), task(second, 1)]);
  assert.equal(seen.length, 6);
  for (const [own, bound] of seen) {
    assert.equal(bound, own);
  }
});

test('a store commits its own transaction once the body resolved', async () => {
  const store = new StubStore();
  const seen = await store.transaction(async (tx) => {
    assert.equal(currentTransaction(), tx);
    return 'result';
  });
  assert.equal(seen, 'result');
  assert.equal(store.begins, 1);
  assert.equal(store.commits, 1);
  assert.equal(store.rollbacks, 0);
  assert.equal(currentTransaction(), undefined);
});

test('a store rolls its transaction back when the body throws, and rebinds nothing', async () => {
  const store = new StubStore();
  const failure = new Error('the handler failed');
  await assert.rejects(
    store.transaction(async () => {
      await tick();
      throw failure;
    }),
    failure,
  );
  assert.equal(store.begins, 1);
  assert.equal(store.commits, 0);
  assert.equal(store.rollbacks, 1);
  assert.equal(currentTransaction(), undefined);
});

test('a nested transaction() on a store joins the bound one rather than opening a second', async () => {
  const store = new StubStore();
  const seen = await store.transaction(async (outer) => {
    const inner = await store.transaction(async (joined) => {
      assert.equal(joined, outer);
      await tick();
      assert.equal(currentTransaction(), outer);
      return joined;
    });
    assert.equal(inner, outer);
    return currentTransaction();
  });
  assert.equal(seen.inner.id, 'tx-1');
  assert.equal(store.begins, 1, 'one transaction, not two');
  assert.equal(store.commits, 1);
  assert.equal(store.rollbacks, 0);
});

test('a nested transaction() that throws rolls back the outer one, once', async () => {
  const store = new StubStore();
  await assert.rejects(
    store.transaction(async () => {
      await store.transaction(async () => {
        throw new Error('the inner body failed');
      });
    }),
    /the inner body failed/,
  );
  assert.equal(store.begins, 1);
  assert.equal(store.commits, 0);
  assert.equal(store.rollbacks, 1);
  assert.equal(currentTransaction(), undefined);
});

test('two concurrent store transactions are two, each committed on its own', async () => {
  const store = new StubStore();
  const byName = new Map();
  const task = (name) =>
    store.transaction(async (tx) => {
      const ids = [tx.inner.id];
      byName.set(name, ids);
      await tick();
      assert.equal(currentTransaction(), tx);
      ids.push(currentTransaction().inner.id);
    });
  await Promise.all([task('a'), task('b')]);
  assert.equal(store.begins, 2);
  assert.equal(store.commits, 2);
  const a = byName.get('a');
  const b = byName.get('b');
  assert.deepEqual(a, [a[0], a[0]], 'one task sees one transaction');
  assert.deepEqual(b, [b[0], b[0]], 'the other task sees its own');
  assert.notEqual(a[0], b[0], 'each task began its own');
  assert.equal(currentTransaction(), undefined);
});
