/**
 * The seam between the SQL message store and the port modules it hands out (the outbox, the
 * processed markers, the dead letters, the processor control): one statement's outcome, a session
 * as those modules write through it, and the store's own transaction starters, so a port never
 * reaches the pool itself and every write commits where the store says it does.
 *
 * Internal to the package: it is not part of the entry point's surface.
 */

import type { Tx } from 'snodra-messaging';
import type { Row } from './values.js';

/** What one statement did: its rows, and how many it wrote. */
export interface StatementResult {
  readonly rows: readonly Row[];
  readonly affected: number;
}

/** One connection of the store's pool, as the store's own modules see it. */
export interface PortSession {
  run(text: string, values?: readonly unknown[]): Promise<StatementResult>;
}

/** The database the store runs on, as the modules of its ports name it. */
export type Dialect = 'postgres' | 'mysql';

/**
 * What a port module may ask of its store: the dialect (for the one statement each engine spells
 * differently), the application's clock, the column type a JSON value is cast to, and the two
 * transaction starters — `own` for a write (or read) of the store's own, `with` for one that joins
 * the caller's transaction when it has one (`joined` tells `body` which it got).
 */
export interface PortSeam {
  readonly driver: Dialect;
  /** The column type a JSON value is cast to: `jsonb` on PostgreSQL, `JSON` on MySQL. */
  jsonType(): string;
  /** The application's clock, in epoch milliseconds. */
  now(): number;
  own<Result>(body: (session: PortSession) => Promise<Result>): Promise<Result>;
  with<Result>(tx: Tx | undefined, body: (session: PortSession, joined: boolean) => Promise<Result>): Promise<Result>;
}
