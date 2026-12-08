/**
 * One MongoDB single-node replica set for this package's tests, and one fresh database per test.
 *
 * The container helper of the workspace has no `exec`, so the replica set is initiated through the
 * driver itself: `replSetInitiate` on the direct connection, then `hello` until the member reports
 * itself the writable primary. The member's own address is the container's `localhost:27017`, which
 * the client never uses: it connects to the mapped port directly, so a transaction still runs on the
 * primary (Docker Desktop's host cannot reach the address a container advertises).
 *
 * The image is pinned by digest, every database name carries a fresh random suffix, and a run only
 * ever stops the container it started.
 */

import { randomUUID } from 'node:crypto';
import { MongoClient } from 'mongodb';
import { startContainer } from '../../../tests/support/containers.mjs';

/** MongoDB 8.0.15, the digest every Snodra MongoDB add-on pins. */
export const MONGO_IMAGE = 'mongo@sha256:f4d54619262ae3bc6a0a8efbebcef970b87b8ad70697479a75ce308a6f400158';

const REPLICA_SET = 'rs0';
const PRIMARY_WAIT_MS = 60_000;
const SERVER_SELECTION_MS = 5_000;

/**
 * Starts the run's single-node replica set and returns it: the container (to stop), the direct
 * connection string, a fresh database name, and clients for the test harness.
 */
export async function startMongo() {
  const container = await startContainer({
    image: MONGO_IMAGE,
    ports: { mongo: 27017 },
    command: ['mongod', '--replSet', REPLICA_SET, '--bind_ip_all'],
    waitFor: { log: /Waiting for connections/ },
  });
  const uri = `mongodb://${container.host}:${container.port('mongo')}/?directConnection=true`;
  try {
    await initiate(uri);
  } catch (error) {
    await container.stop();
    throw error;
  }
  return {
    container,
    uri,
    /** A fresh, uniquely named database: the service's own database of one test. */
    database() {
      return `snodra_test_${randomUUID().replaceAll('-', '')}`;
    },
    /** A client for the harness, outside the store (the caller closes it). */
    async client(options = {}) {
      const client = new MongoClient(uri, { serverSelectionTimeoutMS: SERVER_SELECTION_MS, ...options });
      await client.connect();
      return client;
    },
    /** Drops a database the test created, through a client of its own. */
    async drop(database) {
      const client = new MongoClient(uri, { serverSelectionTimeoutMS: SERVER_SELECTION_MS });
      try {
        await client.connect();
        await client.db(database).dropDatabase();
      } finally {
        await client.close();
      }
    },
  };
}

/** Starts the replica set (idempotently) and waits until it is the writable primary. */
async function initiate(uri) {
  const client = new MongoClient(uri, { serverSelectionTimeoutMS: SERVER_SELECTION_MS });
  await client.connect();
  try {
    await client
      .db('admin')
      .command({ replSetInitiate: { _id: REPLICA_SET, members: [{ _id: 0, host: 'localhost:27017' }] } })
      .catch(() => undefined);
    const deadline = Date.now() + PRIMARY_WAIT_MS;
    let last;
    while (Date.now() < deadline) {
      try {
        const hello = await client.db('admin').command({ hello: 1 });
        if (hello.isWritablePrimary === true) {
          return;
        }
      } catch (error) {
        last = error;
      }
      await sleep(200);
    }
    throw new Error(`the replica set never became the writable primary: ${last?.message ?? 'no answer'}`);
  } finally {
    await client.close();
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
