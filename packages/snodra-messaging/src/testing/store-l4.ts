import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { MAX_PAYLOAD_DEPTH } from '../internal/outbox-payload.js';
import {
  type DeadlineDocument,
  type DispatchKind,
  type ExternalCall,
  type MessageStore,
  MessageStoreConflictError,
  MessageStoreInvalidMessageError,
  type SagaDispatchDocument,
  type SagaDocument,
  type SagaFailureDocument,
  type Tx,
} from '../store.js';
import { firstClaimsBarrier } from './barrier.js';
import { bounded, inTransaction, nested, rolledBackTransaction, type StoreCheck } from './store.js';

/** Every additional check a level-4 message store passes, in store-checks-l4.txt order. */
export const MESSAGE_STORE_L4_CHECKS: readonly StoreCheck[] = Object.freeze([
  { id: 'external_call_idempotency_returns_first_result', run: externalCallIdempotencyReturnsFirstResult },
  { id: 'saga_ports_round_trip', run: sagaPortsRoundTrip },
  { id: 'two_transactions_starting_one_saga_key_leave_one_live_saga', run: concurrentSagaStarts },
  { id: 'two_transactions_updating_one_saga_version_commit_once', run: concurrentSagaUpdates },
  { id: 'saga_dispatch_store_refuses_an_event_the_outbox_would_refuse', run: refusesInvalidSagaEvent },
  { id: 'an_empty_claim_owner_is_refused', run: anEmptyClaimOwnerIsRefused },
  { id: 'due_deadline_is_claimed_once_until_its_lease_passes', run: dueDeadlineLease },
  { id: 'an_empty_deadline_correlation_id_reads_as_absent', run: emptyDeadlineCorrelationId },
  { id: 'two_schedulers_claim_each_due_deadline_once', run: concurrentDeadlineClaims },
  { id: 'dispatch_hands_out_each_saga_in_seq_order', run: dispatchOrder },
  { id: 'two_relays_never_hold_one_saga_lease', run: concurrentSagaLeases },
  { id: 'concurrent_notice_claims_return_each_notice_once', run: concurrentNoticeClaims },
]);

const encoder = new TextEncoder();
const FIXED_TIME = 1_800_000_000_000;
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

async function externalCallIdempotencyReturnsFirstResult(store: MessageStore): Promise<void> {
  const calls = store.external;
  const now = FIXED_TIME;
  const newKey = () => `conformance-${randomUUID()}`;
  const first: ExternalCall = {
    key: newKey(),
    status: 'IN_PROGRESS',
    reply: undefined,
    error: undefined,
    attempts: 1,
    updatedAtMs: now,
    leaseUntilMs: now + MINUTE,
    owner: 'owner-1',
  };
  const insert = (call: ExternalCall) => bounded('external.insert', calls.insert(call));
  const find = (key: string) => bounded('external.find', calls.find(key));
  const succeed = (owner: string, reply: string, at: number) =>
    bounded('external.succeed', calls.succeed(first.key, owner, reply, at));

  assert.equal(await insert(first), true, 'the first insert wins');
  assert.equal(await insert({ ...first, attempts: 0, owner: 'owner-2' }), false, 'the key is taken');
  assert.deepEqual(await find(first.key), first, 'the first record');
  assert.equal(await succeed('owner-2', '{"n":2}', now + 1_000), false, 'only the owner settles it');
  assert.equal(await succeed('owner-1', '{"n":1}', now + 2_000), true, 'the owner succeeds');
  assert.equal(await succeed('owner-1', '{"n":3}', now + 3_000), false, 'settled once');
  assert.equal(await insert(first), false, 'a repeat finds the first result');
  assert.deepEqual(
    await find(first.key),
    {
      ...first,
      status: 'SUCCEEDED',
      reply: '{"n":1}',
      owner: undefined,
      leaseUntilMs: undefined,
      updatedAtMs: now + 2_000,
    },
    'the settled record',
  );

  const lapsed = { ...first, key: newKey(), leaseUntilMs: now + 10 };
  assert.equal(await insert(lapsed), true);
  const taken = await bounded('external.takeOver', calls.takeOver(lapsed, 'owner-2', now + MINUTE, now + 20));
  assert.ok(taken, 'take over the lapsed call');
  assert.equal(taken.attempts, 2);
  assert.equal(taken.owner, 'owner-2');
  assert.equal(taken.leaseUntilMs, now + MINUTE);
  assert.equal(
    await bounded('external.takeOver again', calls.takeOver(lapsed, 'owner-3', now + MINUTE, now + 21)),
    undefined,
  );
  assert.equal(await bounded('external.expire after takeover', calls.expire(lapsed, now + 21)), false);
  assert.equal(
    await bounded('external.markUnknown by old owner', calls.markUnknown(lapsed.key, 'owner-1', now + 22)),
    false,
  );
  assert.equal(
    await bounded('external.fail by old owner', calls.fail(lapsed.key, 'owner-1', '{"code":"X"}', now + 22)),
    false,
  );
  const error = '{"code":"HANDLER_ERROR","message":"m"}';
  assert.equal(await bounded('external.fail', calls.fail(lapsed.key, 'owner-2', error, now + 23)), true);
  const failed = await find(lapsed.key);
  assert.ok(failed);
  assert.equal(failed.status, 'FAILED');
  assert.equal(failed.error, error);
  assert.equal(failed.owner, undefined);
  assert.equal(failed.leaseUntilMs, undefined);

  const stale = { ...lapsed, key: newKey(), attempts: 0 };
  assert.equal(await insert(stale), true);
  assert.equal(
    await bounded('external.expire changed record', calls.expire({ ...stale, owner: 'someone-else' }, now + 20)),
    false,
  );
  assert.equal(await bounded('external.expire', calls.expire(stale, now + 20)), true);
  const unknown = await find(stale.key);
  assert.ok(unknown);
  assert.equal(unknown.status, 'UNKNOWN');
  assert.equal(unknown.owner, undefined);
  assert.equal(unknown.leaseUntilMs, undefined);

  // A take-over or expiry matches the record as it was read: key, status, owner and lease only,
  // never its attempts or update time.
  const lookalike = { ...first, key: newKey(), owner: 'owner-9', leaseUntilMs: now + 10 };
  assert.equal(await insert(lookalike), true);
  assert.equal(
    await bounded(
      'external.expire ignoring attempts and updatedAt',
      calls.expire({ ...lookalike, attempts: 7, updatedAtMs: now + 123 }, now + 20),
    ),
    true,
    'the as-read match compares only key, status, owner and lease',
  );
  assert.equal((await find(lookalike.key))?.status, 'UNKNOWN');

  const owned = { ...first, key: newKey(), attempts: 0 };
  assert.equal(await insert(owned), true);
  assert.equal(
    await bounded('external.markUnknown by non-owner', calls.markUnknown(owned.key, 'owner-2', now + 1_000)),
    false,
  );
  assert.equal(await bounded('external.markUnknown', calls.markUnknown(owned.key, 'owner-1', now + 1_000)), true);
  assert.equal((await find(owned.key))?.status, 'UNKNOWN');

  const retryable = { ...owned, key: newKey() };
  assert.equal(await insert(retryable), true);
  assert.equal(await bounded('external.reset by non-owner', calls.reset(retryable.key, 'owner-2')), false);
  assert.equal(await bounded('external.reset', calls.reset(retryable.key, 'owner-1')), true);
  assert.equal(await find(retryable.key), undefined);
  assert.equal(await insert({ ...retryable, owner: 'owner-2' }), true, 'a reset key starts afresh');
}

async function sagaPortsRoundTrip(store: MessageStore): Promise<void> {
  const { sagas, dispatch, deadlines, failures, markers } = store.sagas;
  const now = Date.now();
  const later = now + 1_000;
  const type = `conformance.Saga${randomUUID()}`;
  const saga: SagaDocument = { ...sagaDocument(type, '{"step":1}', now), startKey: `${type}|orderId=o-1` };
  const insert = (doc: SagaDocument) => bounded('sagas.insert', sagas.insert(doc));
  const find = (id: string) => bounded('sagas.findById', sagas.findById(id));
  const live = (value: string) => bounded('sagas.findLive', sagas.findLive(type, 'orderId', value));
  const update = (doc: SagaDocument, version: number) => bounded('sagas.update', sagas.update(doc, version));
  await inTransaction(store, () => insert(saga));
  assert.deepEqual(await find(saga.id), saga, 'the inserted saga');
  assert.deepEqual(await live('o-1'), [saga], 'the live saga');
  assert.deepEqual(await live('o-2'), [], 'no saga for another value');
  assert.deepEqual(await bounded('sagas.findLive another type', sagas.findLive(`${type}-other`, 'orderId', 'o-1')), []);
  const updated = { ...saga, state: '{"step":2}', version: 1 };
  await inTransaction(store, async () => assert.equal(await update(updated, 0), true));
  assert.deepEqual(await find(saga.id), updated, 'the updated saga');
  assert.equal((await bounded('sagas.countLiveByType', sagas.countLiveByType()))[type], 1);
  await rolledBackTransaction(store, async () => assert.equal(await update(updated, 0), false, 'a stale update'));
  const twin = { ...saga, id: randomUUID() };
  await assert.rejects(
    inTransaction(store, () => insert(twin)),
    MessageStoreConflictError,
    'a twin start key',
  );
  await verifyLiveSagaOrder(store, `${type}-order`, now);

  const charge: SagaDispatchDocument = {
    ...dispatchDocument(saga.id, 1000, 'COMMAND', '{"amount":42}', now),
    type: 'conformance.Charge',
    headers: {
      'correlation-id': 'c-1',
      traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01',
    },
    routingKey: 'o-1',
  };
  const deadline = (name: string): DeadlineDocument => ({
    ...deadlineDocument(saga.id, type, name, now + MINUTE),
    payload: '{"why":"timeout"}',
    payloadType: 'conformance.Timeout',
    correlationId: 'c-1',
  });
  const fired = deadline('fired');
  const byId = deadline('by-id');
  const byName = { ...deadline('by-name'), payload: undefined, payloadType: undefined };
  const rest = deadline('rest');
  const findScheduled = (id: string) => bounded('deadlines.findScheduled', deadlines.findScheduled(id));
  await inTransaction(store, async () => {
    await bounded('dispatch.record', dispatch.record([charge]));
    await bounded('dispatch.record empty', dispatch.record([]));
    for (const doc of [fired, byId, byName, rest]) {
      await bounded('deadlines.insert', deadlines.insert(doc));
    }
  });
  assert.deepEqual(await bounded('dispatch.nextPending', dispatch.nextPending(saga.id)), charge);
  await inTransaction(store, async () => {
    assert.deepEqual(await findScheduled(fired.id), fired);
    assert.deepEqual(await findScheduled(byName.id), byName);
    assert.equal(await bounded('deadlines.markFired', deadlines.markFired(fired.id, later)), true);
    assert.equal(await bounded('deadlines.markFired again', deadlines.markFired(fired.id, later)), false);
    await bounded('deadlines.cancel for another saga', deadlines.cancel(twin.id, byId.id, later));
    assert.deepEqual(await findScheduled(byId.id), byId, 'another saga cannot cancel the deadline');
    await bounded('deadlines.cancel', deadlines.cancel(saga.id, byId.id, later));
    await bounded('deadlines.cancelByName', deadlines.cancelByName(saga.id, byName.name, later));
    assert.equal(await findScheduled(byId.id), undefined, 'cancelled by id');
    assert.equal(await findScheduled(byName.id), undefined, 'cancelled by name');
    assert.equal(await bounded('deadlines.markFired after cancellation', deadlines.markFired(byId.id, later)), false);
    assert.deepEqual(await findScheduled(rest.id), rest, 'the untouched deadline');
    await bounded('deadlines.cancelAll', deadlines.cancelAll(saga.id, later));
  });
  for (const doc of [fired, byId, byName, rest]) {
    assert.equal(await findScheduled(doc.id), undefined, `${doc.name} is no longer scheduled`);
  }

  const eventId = randomUUID();
  const failure: SagaFailureDocument = {
    id: `${type}:${eventId}`,
    sagaType: type,
    eventId,
    eventType: 'conformance.Happened',
    payload: '{"x":1}',
    headers: { correlationId: 'c-1' },
    error: 'boom',
    attempts: 3,
    firstFailedAtMs: now,
    lastFailedAtMs: now,
  };
  const findFailure = (id: string) => bounded('failures.find', failures.find(id));
  const listFailures = () => bounded('failures.list', failures.list(type));
  const deleteFailure = () => bounded('failures.delete', failures.delete(failure.id));
  const failedAgain = (message: string, count: number) =>
    bounded('failures.failedAgain', failures.failedAgain(failure.id, message, count, later));
  await inTransaction(store, () => bounded('failures.save', failures.save(failure)));
  assert.deepEqual(await findFailure(failure.id), failure);
  assert.equal(await failedAgain('boom again', 2), true);
  const again = { ...failure, attempts: 5, error: 'boom again', lastFailedAtMs: later };
  assert.deepEqual(await findFailure(failure.id), again);
  assert.deepEqual(await listFailures(), [again]);
  await bounded('failures.save replacement', failures.save(failure));
  assert.deepEqual(await findFailure(failure.id), failure, 'save replaces a failure');
  assert.equal(await deleteFailure(), true);
  assert.equal(await deleteFailure(), false);
  assert.equal(await failedAgain('x', 1), false, 'a failed retry never recreates a deleted failure');
  assert.deepEqual(await listFailures(), []);

  const markerId = `saga:${type}:${eventId}`;
  const markerExists = (id: string) => bounded('markers.exists', markers.exists(id));
  const insertMarker = (id: string) => bounded('markers.insert', markers.insert(id, failure.eventType, now));
  await inTransaction(store, async () => {
    assert.equal(await markerExists(markerId), false);
    await insertMarker(markerId);
  });
  assert.equal(await markerExists(markerId), true);
  await assert.rejects(
    inTransaction(store, () => insertMarker(markerId)),
    MessageStoreConflictError,
    'a duplicate marker',
  );

  const aborted = { ...saga, id: randomUUID(), startKey: undefined };
  const abortedCharge = dispatchDocument(aborted.id, 1000, 'COMMAND', charge.payload, now);
  const abortedDeadline = { ...deadline('aborted'), sagaId: aborted.id };
  const abortedFailure = { ...failure, id: `${type}:${randomUUID()}` };
  const abortedMarker = `saga:${type}:${randomUUID()}`;
  await rolledBackTransaction(store, async () => {
    await insert(aborted);
    await bounded('dispatch.record', dispatch.record([abortedCharge]));
    await bounded('deadlines.insert', deadlines.insert(abortedDeadline));
    await bounded('failures.save', failures.save(abortedFailure));
    await insertMarker(abortedMarker);
  });
  assert.equal(await find(aborted.id), undefined, 'the saga rolled back');
  assert.equal(
    await bounded('dispatch.nextPending', dispatch.nextPending(aborted.id)),
    undefined,
    'the dispatch rolled back',
  );
  assert.equal(await findScheduled(abortedDeadline.id), undefined, 'the deadline rolled back');
  assert.equal(await findFailure(abortedFailure.id), undefined, 'the failure rolled back');
  assert.equal(await markerExists(abortedMarker), false, 'the marker rolled back');

  const ended = { ...updated, ended: true, endedAtMs: later, version: 2, updatedAtMs: later };
  await inTransaction(store, async () => {
    assert.equal(await update(ended, 1), true);
    await bounded('dispatch.markDispatched', dispatch.markDispatched(charge.id, later));
  });
  assert.deepEqual(await find(saga.id), ended, 'the ended saga');
  assert.deepEqual(await live('o-1'), [], 'an ended saga is not live');
  assert.equal((await bounded('sagas.countLiveByType', sagas.countLiveByType()))[type], undefined);
  await inTransaction(store, () => insert(twin));
  assert.deepEqual(await live('o-1'), [twin], 'the ended saga freed its start key');
}

async function verifyLiveSagaOrder(store: MessageStore, type: string, now: number): Promise<void> {
  const { sagas } = store.sagas;
  const value = `c-${randomUUID()}`;
  const instance = (prefix: string, at: number): SagaDocument => ({
    ...sagaDocument(type, '{}', at),
    id: `${prefix}-${randomUUID()}`,
    associations: [{ key: 'customerId', value }],
  });
  const newest = instance('a', now);
  const oldest = instance('z', now - 2_000);
  const tiedLater = instance('m', now - 1_000);
  const tiedFirst = instance('b', now - 1_000);
  await inTransaction(store, async () => {
    for (const saga of [newest, tiedLater, oldest, tiedFirst]) {
      await bounded('sagas.insert', sagas.insert(saga));
    }
  });
  const live = () => bounded('sagas.findLive', sagas.findLive(type, 'customerId', value));
  const order = [oldest.id, tiedFirst.id, tiedLater.id, newest.id];
  assert.deepEqual(
    (await live()).map(({ id }) => id),
    order,
    'oldest first by (createdAtMs, id)',
  );
  const updated = { ...oldest, state: '{"n":1}', version: 1, updatedAtMs: now + 10 };
  assert.equal(await bounded('sagas.update oldest', sagas.update(updated, 0)), true);
  assert.deepEqual(
    (await live()).map(({ id }) => id),
    order,
    'an update leaves creation order alone',
  );
}

async function concurrentSagaStarts(store: MessageStore): Promise<void> {
  const { sagas } = store.sagas;
  const type = `conformance.Race${randomUUID()}`;
  const start = () => {
    const id = randomUUID();
    return { ...sagaDocument(type, `{"by":"${id}"}`, Date.now()), id, startKey: `${type}|orderId=o-1` };
  };
  const winner = await oneSagaWriteCommits(store, [start(), start()], (saga, tx) =>
    bounded('sagas.insert contender', sagas.insert(saga, tx)),
  );
  const live = await bounded('sagas.findLive', sagas.findLive(type, 'orderId', 'o-1'));
  assert.deepEqual(
    live.map(({ id }) => id),
    [winner.id],
    'only the winner is live',
  );
}

async function concurrentSagaUpdates(store: MessageStore): Promise<void> {
  const { sagas } = store.sagas;
  const saga = sagaDocument(`conformance.Race${randomUUID()}`, '{"step":0}', Date.now());
  await inTransaction(store, () => bounded('sagas.insert', sagas.insert(saga)));
  const versions = ['a', 'b'].map((step) => ({ ...saga, state: `{"step":"${step}"}`, version: 1 }));
  const winner = await oneSagaWriteCommits(store, versions, async (updated, tx) => {
    const wrote = await bounded('sagas.update contender', sagas.update(updated, 0, tx));
    assert.equal(wrote, true, 'an update of version 0 either writes or raises a conflict');
  });
  assert.deepEqual(await bounded('sagas.findById', sagas.findById(saga.id)), winner, "the winner's version is stored");
}

/** Both writes are attempted before any commit; a conflict can surface at either step. */
async function oneSagaWriteCommits(
  store: MessageStore,
  sagas: readonly SagaDocument[],
  write: (saga: SagaDocument, tx: Tx) => Promise<void>,
): Promise<SagaDocument> {
  const contenders: { saga: SagaDocument; tx: Tx; written: boolean; ended: boolean }[] = [];
  const winners: SagaDocument[] = [];
  try {
    for (const saga of sagas) {
      contenders.push({ saga, tx: await bounded('begin contender', store.begin()), written: false, ended: false });
    }
    for (const contender of contenders) {
      try {
        await write(contender.saga, contender.tx);
        contender.written = true;
      } catch (error) {
        if (!(error instanceof MessageStoreConflictError)) throw error;
      }
    }
    for (const contender of contenders) {
      if (!contender.written) continue;
      try {
        await bounded('commit contender', store.commit(contender.tx));
        winners.push(contender.saga);
        contender.ended = true;
      } catch (error) {
        if (!(error instanceof MessageStoreConflictError)) throw error;
        contender.ended = true; // A commit conflict ends the transaction too.
      }
    }
  } finally {
    for (const { tx, ended } of contenders) {
      if (!ended) await bounded('rollback contender', store.rollback(tx));
    }
  }
  const [winner] = winners;
  assert.ok(winners.length === 1 && winner, `exactly one transaction commits; got ${winners.length}`);
  return winner;
}

async function refusesInvalidSagaEvent(store: MessageStore): Promise<void> {
  const queue = store.sagas.dispatch;
  const now = Date.now();
  const refused = [
    '[1]',
    'null',
    '42',
    'true',
    '"text"',
    '{not json',
    '\uFEFF{}',
    '{"n":9223372036854775808}',
    '{"n":-9223372036854775809}',
    '{"n":18446744073709551615}',
    '{"n":123456789012345678901234567890}',
    '{"n":1e400}',
    '{"n":-1e400}',
    '{"s":"\\ud800"}',
    '{"s":"x\\udc00"}',
    '{"\\udc00":1}',
    nested(MAX_PAYLOAD_DEPTH + 1),
  ];
  for (const payload of refused) {
    for (const inCallerTransaction of [true, false]) {
      const sagaId = randomUUID();
      const fine = dispatchDocument(sagaId, 1000, 'EVENT', '{"ok":true}', now);
      const invalid = dispatchDocument(sagaId, 1001, 'EVENT', payload, now);
      const record = async () => bounded('dispatch.record event', queue.record([fine, invalid]));
      const context = inCallerTransaction ? 'in a caller transaction' : 'without a caller transaction';
      const shown = `${JSON.stringify(payload)} ${context}`;
      await assert.rejects(
        inCallerTransaction ? inTransaction(store, record) : record(),
        MessageStoreInvalidMessageError,
        shown,
      );
      assert.equal(
        await bounded('dispatch.nextPending', queue.nextPending(sagaId)),
        undefined,
        `nothing recorded for ${shown}`,
      );
    }
  }
  const command = dispatchDocument(randomUUID(), 1000, 'COMMAND', 'null', now);
  await inTransaction(store, () => bounded('dispatch.record command', queue.record([command])));
  await bounded('dispatch.markDispatched', queue.markDispatched(command.id, now));
}

/**
 * An empty owner is invalid for an outbox claim, a saga dispatch lease's claim, renewal and release,
 * and a deadline's claim, and nothing is held.
 */
async function anEmptyClaimOwnerIsRefused(store: MessageStore): Promise<void> {
  const outbox = store.outbox;
  const { dispatch, deadlines } = store.sagas;
  const now = Date.now();
  const entry = {
    id: randomUUID(),
    type: 'conformance.Owned',
    key: undefined,
    headers: {},
    payload: encoder.encode('{}'),
    createdAtMs: now,
    seq: 1,
    attempts: 0,
  };
  await bounded('outbox.appendNow', outbox.appendNow(entry));
  const sagaId = randomUUID();
  const deadline = deadlineDocument(sagaId, 'conformance.Owned', `owned-${randomUUID()}`, now - 5_000);
  await inTransaction(store, () => bounded('deadlines.insert', deadlines.insert(deadline)));
  const refused = async (what: string, call: Promise<unknown>): Promise<void> => {
    let caught: unknown;
    try {
      await bounded(what, call);
    } catch (error) {
      caught = error;
    }
    assert.ok(caught instanceof MessageStoreInvalidMessageError, `${what} with an empty owner was accepted`);
    assert.match(caught.message, /owner/, `${what} with an empty owner: ${caught.message}`);
  };
  await refused('outbox claim', outbox.claim('', 60_000, 10));
  await refused('dispatch lease claim', dispatch.claimLease(sagaId, '', now, now + 30_000));
  await refused('dispatch lease renewal', dispatch.renewLease(sagaId, '', now + 30_000));
  await refused('dispatch lease release', dispatch.releaseLease(sagaId, ''));
  await refused('deadline claim', deadlines.claimDue('', now, now + 30_000));
  const claimed = await bounded('outbox claim', outbox.claim('relay', 60_000, 1_000));
  assert.ok(
    claimed.some((one) => one.id === entry.id),
    'nothing was held by the refused claim',
  );
  assert.equal(await bounded('dispatch lease claim', dispatch.claimLease(sagaId, 'relay', now, now + 30_000)), true);
  await bounded('dispatch lease release', dispatch.releaseLease(sagaId, 'relay'));
  let found: DeadlineDocument | undefined;
  for (let attempt = 0; attempt < 10_000 && found === undefined; attempt += 1) {
    const due = await bounded('deadline claim', deadlines.claimDue('scheduler', now, now + 30_000));
    if (due === undefined) break;
    if (due.id === deadline.id) found = due;
  }
  assert.ok(found !== undefined, 'the deadline is free after the refused claim');
  await inTransaction(store, () => bounded('deadlines.cancelAll', deadlines.cancelAll(sagaId, now)));
  for (const one of claimed) {
    // Leave nothing pending for the checks after this one.
    if (one.id === entry.id) {
      await bounded('outbox markSent', outbox.markSent([one.id]));
    }
  }
}

/** Count all returned ids, including those outside the fixture, before asking for another claim. */
function trackClaim(seen: Set<string>, id: string, limit: number, step: string): void {
  assert.ok(!seen.has(id), `${step}: claimed ${id} twice`);
  seen.add(id);
  assert.ok(seen.size <= limit, `${step}: exceeded the ${limit} claim limit`);
}

/** Stop the peer on the first failure, and let its current bounded call settle before returning. */
async function runClaimWorkers<Result>(
  first: (signal: AbortSignal) => Promise<Result>,
  second: (signal: AbortSignal) => Promise<Result>,
): Promise<[Result, Result]> {
  const stop = new AbortController();
  let firstFailure: unknown;
  const run = async (work: typeof first) => {
    try {
      return await work(stop.signal);
    } catch (error) {
      if (!stop.signal.aborted) {
        firstFailure = error;
        stop.abort();
      }
      throw error;
    }
  };
  const [a, b] = await Promise.allSettled([run(first), run(second)]);
  if (a.status === 'fulfilled' && b.status === 'fulfilled') return [a.value, b.value];
  throw firstFailure;
}

async function dueDeadlineLease(store: MessageStore): Promise<void> {
  const { deadlines } = store.sagas;
  const now = FIXED_TIME;
  const sagaId = randomUUID();
  const firstName = `first-${randomUUID()}`;
  const secondName = `second-${randomUUID()}`;
  const deadline = (name: string, at: number) => deadlineDocument(sagaId, 'conformance.Deadlines', name, at);
  const first = deadline(firstName, now - 2_000);
  const second = deadline(secondName, now - 1_000);
  const later = deadline(firstName, now + MINUTE);
  const overdue = (at: number) => bounded('deadlines.countOverdueByName', deadlines.countOverdueByName(at));
  const claim = async (owner: string, at: number, until: number) => {
    const seen = new Set<string>();
    for (;;) {
      const doc = await bounded('deadlines.claimDue', deadlines.claimDue(owner, at, until));
      if (!doc) return undefined;
      trackClaim(seen, doc.id, 3, 'deadlines.claimDue'); // Three fixture rows; earlier checks leave no due rows.
      if (doc.sagaId === sagaId) return doc;
    }
  };
  await inTransaction(store, async () => {
    for (const doc of [second, later, first]) await bounded('deadlines.insert', deadlines.insert(doc));
  });
  let counts = await overdue(now);
  assert.equal(counts[firstName], 1);
  assert.equal(counts[secondName], 1);
  const until = now + 30_000;
  assert.deepEqual(await claim('scheduler-a', now, until), {
    ...first,
    claimedBy: 'scheduler-a',
    claimedUntilMs: until,
  });
  assert.equal((await claim('scheduler-b', now, until))?.id, second.id, 'the next deadline is due');
  assert.equal(await claim('scheduler-a', now, until), undefined, 'both due deadlines are held');
  counts = await overdue(now);
  assert.equal(counts[firstName], 1, 'a claimed deadline is still overdue');
  assert.equal(counts[secondName], 1);

  const past = until + 1;
  assert.equal((await claim('scheduler-b', past, past + 30_000))?.id, first.id, 'a passed lease can be reclaimed');
  await inTransaction(store, async () => {
    assert.equal(await bounded('deadlines.markFired', deadlines.markFired(first.id, past)), true);
    await bounded('deadlines.cancel', deadlines.cancel(sagaId, second.id, past));
  });
  const far = now + HOUR;
  assert.equal((await claim('scheduler-a', far, far + 30_000))?.id, later.id, 'the later deadline is now due');
  assert.equal(await claim('scheduler-a', far, far + 30_000), undefined, 'fired and cancelled deadlines never claim');
  counts = await overdue(far);
  assert.equal(counts[firstName], 1);
  assert.equal(counts[secondName], undefined, 'a name without overdue deadlines is absent');
  await inTransaction(store, () => bounded('deadlines.cancelAll', deadlines.cancelAll(sagaId, far)));
}

async function emptyDeadlineCorrelationId(store: MessageStore): Promise<void> {
  const { deadlines } = store.sagas;
  const now = FIXED_TIME;
  const deadline = {
    ...deadlineDocument(randomUUID(), 'conformance.Deadlines', `empty-${randomUUID()}`, now - 1_000),
    correlationId: '',
  };
  await inTransaction(store, () => bounded('deadlines.insert', deadlines.insert(deadline)));
  const found = await bounded('deadlines.findScheduled', deadlines.findScheduled(deadline.id));
  assert.equal(found?.id, deadline.id, 'the scheduled deadline is found');
  assert.equal(found.correlationId, undefined, 'the lookup omits the empty correlation id');
  const claimed = await bounded('deadlines.claimDue', deadlines.claimDue('scheduler-empty', now, now + 30_000));
  assert.equal(claimed?.id, deadline.id, 'the due deadline is claimed');
  assert.equal(claimed.correlationId, undefined, 'the claim omits the empty correlation id');
  await inTransaction(store, () => bounded('deadlines.cancelAll', deadlines.cancelAll(deadline.sagaId, now)));
}

async function concurrentDeadlineClaims(store: MessageStore): Promise<void> {
  const { deadlines } = store.sagas;
  const now = FIXED_TIME;
  const sagaId = randomUUID();
  const documents = Array.from({ length: 40 }, (_, index) =>
    deadlineDocument(sagaId, 'conformance.Raced', 'raced', now - 10_000 + index),
  );
  await inTransaction(store, async () => {
    for (const doc of documents) await bounded('deadlines.insert', deadlines.insert(doc));
  });

  const { promise: start, resolve: release } = Promise.withResolvers<void>();
  const bothFirstClaims = firstClaimsBarrier();
  const seen = new Set<string>();
  const scheduler = async (owner: string, signal: AbortSignal): Promise<Set<string>> => {
    await start;
    const claimed = new Set<string>();
    const claim = () => bounded(`deadlines.claimDue ${owner}`, deadlines.claimDue(owner, now, now + MINUTE));
    let doc = await claim();
    await bothFirstClaims(signal);
    while (doc && !signal.aborted) {
      trackClaim(seen, doc.id, documents.length, `deadlines.claimDue ${owner}`);
      if (doc.sagaId === sagaId) claimed.add(doc.id);
      doc = await claim();
    }
    return claimed;
  };
  const claims = runClaimWorkers(
    (signal) => scheduler('scheduler-a', signal),
    (signal) => scheduler('scheduler-b', signal),
  );
  release();
  const [a, b] = await claims;
  assert.deepEqual(new Set([...a, ...b]), new Set(documents.map(({ id }) => id)), 'every due deadline is claimed');
  assert.ok(a.size > 0 && b.size > 0, 'both schedulers claimed a deadline');
  await inTransaction(store, () => bounded('deadlines.cancelAll', deadlines.cancelAll(sagaId, now)));
}

async function dispatchOrder(store: MessageStore): Promise<void> {
  const queue = store.sagas.dispatch;
  const now = FIXED_TIME;
  const pending = () => bounded('dispatch.pending', queue.pending());
  const before = await pending();
  const older = randomUUID();
  const newer = randomUUID();
  const command = { ...dispatchDocument(newer, 1000, 'COMMAND', '{"amount":42}', now - 1_000), routingKey: 'o-1' };
  const event = dispatchDocument(newer, 1001, 'EVENT', '{"amount":42}', now - 1_000);
  // Keep a second command behind the event to check that retrying the head blocks later work.
  const tail = dispatchDocument(newer, 1002, 'COMMAND', '{"amount":42}', now - 1_000);
  const old = dispatchDocument(older, 0, 'EVENT', '{"amount":42}', now - 5_000);
  const next = (id: string) => bounded('dispatch.nextPending', queue.nextPending(id));
  const due = (at: number, except: readonly string[] = [], limit = 10_000) =>
    bounded('dispatch.dueSagas', queue.dueSagas(at, except, limit));
  const markDispatched = (id: string) => bounded('dispatch.markDispatched', queue.markDispatched(id, now));
  await inTransaction(store, async () => {
    await bounded('dispatch.record newer', queue.record([tail, event, command]));
    await bounded('dispatch.record older', queue.record([old]));
  });
  assert.equal(await pending(), before + 4);
  assert.deepEqual(
    (await due(now)).filter((id) => id === older || id === newer),
    [older, newer],
    'the due sagas are oldest first',
  );
  assert.deepEqual(await due(now, [], 1), [older], 'the due saga limit');
  assert.ok(!(await due(now, [older])).includes(older), 'an excluded saga is not due');
  assert.deepEqual(await next(newer), command, 'the lowest seq is first');

  const until = now + MINUTE;
  const claimLease = (id: string, owner: string, at = now, leaseUntil = until) =>
    bounded('dispatch.claimLease', queue.claimLease(id, owner, at, leaseUntil));
  const renewLease = (owner: string, leaseUntil: number) =>
    bounded('dispatch.renewLease', queue.renewLease(newer, owner, leaseUntil));
  const releaseLease = (id: string, owner: string) => bounded('dispatch.releaseLease', queue.releaseLease(id, owner));
  assert.equal(await claimLease(newer, 'relay-a'), true);
  assert.equal(await claimLease(newer, 'relay-b'), false, 'another relay cannot claim a held lease');
  assert.equal(await claimLease(newer, 'relay-a'), false, 'claim does not renew a held lease');
  assert.equal(await renewLease('relay-b', until), false);
  assert.equal(await renewLease('relay-a', now + 2 * MINUTE), true);
  assert.equal(await claimLease(newer, 'relay-b', now + 61_000, now + 121_000), false, 'the renewed lease is held');
  await releaseLease(newer, 'relay-b');
  assert.equal(await claimLease(newer, 'relay-b'), false, 'the non-owner did not release it');
  await releaseLease(newer, 'relay-a');
  assert.equal(await claimLease(newer, 'relay-b'), true, 'the released lease is free');
  await releaseLease(newer, 'relay-b');
  assert.equal(await claimLease(older, 'relay-a', now, now + 1_000), true);
  assert.equal(await claimLease(older, 'relay-b', now + 2_000, now + 5_000), true, 'the expired lease is free');
  await releaseLease(older, 'relay-b');

  await rolledBackTransaction(store, () => markDispatched(command.id));
  assert.deepEqual(await next(newer), command, 'a rolled-back dispatch stays pending');
  await inTransaction(store, () => markDispatched(command.id));
  assert.deepEqual(await next(newer), event, 'the next entry in seq order');
  await bounded('dispatch.scheduleRetry', queue.scheduleRetry(event.id, 1, until));
  const retried = { ...event, attempts: 1, nextAttemptAtMs: until };
  assert.deepEqual(await next(newer), retried, 'the first pending entry even when it is not due');
  assert.ok(!(await due(now)).includes(newer), 'the head blocks later entries until its retry');
  assert.ok((await due(until)).includes(newer), 'the saga is due at the retry time');
  await inTransaction(store, () => markDispatched(event.id));
  assert.deepEqual(await next(newer), tail);
  await bounded('dispatch.scheduleRetry', queue.scheduleRetry(tail.id, 1, until));

  const noticeAt = now + 30_000;
  await bounded(
    'dispatch.markFailed',
    queue.markFailed(tail.id, {
      attempts: 2,
      reason: 'EXHAUSTED',
      message: 'gave up',
      failedAtMs: now,
      noticeAtMs: noticeAt,
    }),
  );
  assert.equal(await next(newer), undefined, 'a failed entry is not pending');
  const claimNotice = async (at: number, reserve: number, id: string) => {
    const seen = new Set<string>();
    for (;;) {
      const entry = await bounded('dispatch.claimDueNotice', queue.claimDueNotice(at, reserve));
      if (!entry) return undefined;
      trackClaim(seen, entry.id, 1, 'dispatch.claimDueNotice'); // One notice fixture; no earlier check schedules notices.
      if (entry.id === id) return entry;
    }
  };
  const reserve = now + 90_000;
  assert.equal(await claimNotice(now, reserve, tail.id), undefined, 'the notice is not due yet');
  const failed = {
    ...tail,
    attempts: 2,
    nextAttemptAtMs: until,
    failedAtMs: now,
    failureReason: 'EXHAUSTED',
    failureMessage: 'gave up',
    noticePending: true,
    noticeAttempts: 0,
    noticeNextAtMs: reserve,
  };
  assert.deepEqual(await claimNotice(noticeAt, reserve, tail.id), failed, 'the failure outcome and reserved notice');
  assert.equal(await claimNotice(noticeAt, reserve, tail.id), undefined, 'the reserved notice is not due');
  await bounded('dispatch.scheduleNoticeRetry', queue.scheduleNoticeRetry(tail.id, 1, now + 100_000));
  assert.deepEqual(
    await claimNotice(now + 100_000, now + 160_000, tail.id),
    {
      ...failed,
      noticeAttempts: 1,
      noticeNextAtMs: now + 160_000,
    },
    'the retried notice',
  );
  await bounded('dispatch.clearNotice', queue.clearNotice(tail.id));
  assert.equal(
    await claimNotice(now + HOUR, now + HOUR + MINUTE, tail.id),
    undefined,
    'a cleared notice is never claimed',
  );
  assert.equal(await next(newer), undefined, 'settling the notice does not make its entry pending');
  await bounded(
    'dispatch.markFailed event',
    queue.markFailed(old.id, {
      attempts: undefined,
      reason: 'INVALID',
      message: 'not a JSON object',
      failedAtMs: now,
      noticeAtMs: undefined,
    }),
  );
  assert.equal(await next(older), undefined, 'a failed event is not pending');
  assert.equal(await claimNotice(now + HOUR, now + HOUR + MINUTE, old.id), undefined, 'the failed event has no notice');
  assert.equal(await pending(), before);
}

async function concurrentSagaLeases(store: MessageStore): Promise<void> {
  const queue = store.sagas.dispatch;
  const now = FIXED_TIME;
  const shared = randomUUID();
  const remaining = Array.from({ length: 39 }, () => randomUUID());
  const ids = [shared, ...remaining];
  const relay = async (owner: string, order: readonly string[], signal: AbortSignal): Promise<Set<string>> => {
    const held = new Set<string>();
    for (const id of order) {
      if (signal.aborted) break;
      if (await bounded(`dispatch.claimLease ${owner}`, queue.claimLease(id, owner, now, now + MINUTE))) held.add(id);
      await Promise.resolve();
    }
    return held;
  };
  // Both relays contend for a fresh lease before taking opposite paths through the rest.
  const [a, b] = await runClaimWorkers(
    (signal) => relay('relay-a', ids, signal),
    (signal) => relay('relay-b', [shared, ...remaining.toReversed()], signal),
  );
  assert.ok(
    [...a].every((id) => !b.has(id)),
    'no lease is held by both relays',
  );
  assert.equal(a.size + b.size, ids.length, 'all 40 leases are held');
  for (const id of ids) {
    await bounded('dispatch.releaseLease', queue.releaseLease(id, a.has(id) ? 'relay-a' : 'relay-b'));
  }
}

async function concurrentNoticeClaims(store: MessageStore): Promise<void> {
  const queue = store.sagas.dispatch;
  const now = FIXED_TIME;
  const entries = Array.from({ length: 40 }, () =>
    dispatchDocument(randomUUID(), 1000, 'COMMAND', '{"ok":true}', now - 1_000),
  );
  await inTransaction(store, () => bounded('dispatch.record', queue.record(entries)));
  for (const { id } of entries) {
    await bounded(
      'dispatch.markFailed',
      queue.markFailed(id, {
        attempts: 1,
        reason: 'NO_HANDLER',
        message: 'nobody',
        failedAtMs: now,
        noticeAtMs: now,
      }),
    );
  }
  const ids = new Set(entries.map(({ id }) => id));
  const seen = new Set<string>();
  const relay = async (signal: AbortSignal): Promise<Set<string>> => {
    const claimed = new Set<string>();
    while (!signal.aborted) {
      const entry = await bounded('dispatch.claimDueNotice', queue.claimDueNotice(now, now + MINUTE));
      if (!entry || signal.aborted) break;
      trackClaim(seen, entry.id, ids.size, 'dispatch.claimDueNotice');
      if (ids.has(entry.id)) claimed.add(entry.id);
    }
    return claimed;
  };
  const [a, b] = await runClaimWorkers(relay, relay);
  assert.equal(a.size + b.size, ids.size, 'every notice from this check was claimed');
  for (const id of ids) await bounded('dispatch.clearNotice', queue.clearNotice(id));
}

function sagaDocument(type: string, state: string, at: number): SagaDocument {
  return {
    id: randomUUID(),
    type,
    state,
    associations: [{ key: 'orderId', value: 'o-1' }],
    startKey: undefined,
    ended: false,
    endedAtMs: undefined,
    version: 0,
    createdAtMs: at,
    updatedAtMs: at,
  };
}

function dispatchDocument(
  sagaId: string,
  seq: number,
  kind: DispatchKind,
  payload: string,
  at: number,
): SagaDispatchDocument {
  return {
    id: `${sagaId}:${seq}`,
    sagaId,
    seq,
    kind,
    type: 'conformance.Dispatched',
    payload,
    headers: { 'correlation-id': 'c-1' },
    routingKey: undefined,
    createdAtMs: at,
    dispatchedAtMs: undefined,
    attempts: 0,
    nextAttemptAtMs: undefined,
    failedAtMs: undefined,
    failureReason: undefined,
    failureMessage: undefined,
    noticePending: undefined,
    noticeAttempts: undefined,
    noticeNextAtMs: undefined,
  };
}

function deadlineDocument(sagaId: string, sagaType: string, name: string, dueAtMs: number): DeadlineDocument {
  return {
    id: randomUUID(),
    sagaId,
    sagaType,
    name,
    dueAtMs,
    payload: undefined,
    payloadType: undefined,
    status: 'SCHEDULED',
    claimedBy: undefined,
    claimedUntilMs: undefined,
    finishedAtMs: undefined,
    correlationId: undefined,
  };
}
