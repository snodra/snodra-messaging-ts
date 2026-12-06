import { status } from '@grpc/grpc-js';
import type { Credentials, ServerMessage } from '../hubpb/hub.js';
import { jitterMs, nextBackoff, RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MIN_MS } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';
import {
  connectRegister,
  HandshakeTimeoutError,
  isAccessRefusal,
  isRegisterRefusal,
  type RegisteredConnection,
  RegisterHandshakeError,
  type RegisterInput,
  RegisterRejectedError,
  type RegisterRejection,
  rejectionFrom,
} from './connection.js';
import type { CredentialProvider } from './credentials.js';
import type { HubDial, HubStream, HubStreamEnd } from './transport.js';

/**
 * Why the owner of a [`ReconnectingConnection`] stopped trying:
 *
 * - `refused`: the hub refused the `Register`; `lastRejection` holds its code, details and
 *   metadata. Terminal: nothing is retried and no timer is left behind.
 * - `shutdown`: `shutdown()` stopped the loop.
 * - `aborted`: `abort()` stopped the loop.
 * - `failed`: a programming error (a throwing `Clock`, a dial that hands back a stream that
 *   already has a reader) ended the loop rather than being retried forever.
 */
export type ReconnectStop =
  | { readonly kind: 'refused'; readonly rejection: RegisterRejection }
  | { readonly kind: 'shutdown' }
  | { readonly kind: 'aborted' }
  | { readonly kind: 'failed'; readonly error: Error };

/** The seams and policy a reconnecting connection takes. Everything is internal. */
export interface ReconnectOptions {
  /** Opens one fresh `Hub.Connect` stream per attempt; a reconnect calls it again. */
  readonly dial: HubDial;
  /** The clock for every backoff wait (and for the handshake and heartbeat inside each attempt). */
  readonly clock: Clock;
  /** The `Register` fields every attempt sends, unchanged. */
  readonly input: RegisterInput;
  /**
   * The instance's credential. It answers before every dial (a stream is never opened without its
   * credential), so a token file is re-read and a JWT fetched per attempt; the credential of each
   * attempt goes in its `Register`.
   */
  readonly credentials?: CredentialProvider;
  /** The consumer seam, as for `connectRegister`: every message of the current attempt. */
  readonly onMessage?: (message: ServerMessage) => void;
  /**
   * Called once per acknowledged attempt when its stream ends, with how it ended. A failure before
   * the ack never reaches the reader, so it is not reported here; the handshake error carries that
   * end reason instead.
   */
  readonly onEnd?: (end: HubStreamEnd) => void;
  /** Called when an attempt's empty `Register` was not acknowledged within the shutdown bound. */
  readonly onDeregisterTimeout?: (timeoutMs: number) => void;
  /** Called after every heartbeat of an acknowledged attempt (the app re-reads a token file there). */
  readonly onTick?: () => void;
  /**
   * Diagnostic seam: the jittered wait before the next attempt, in milliseconds, and one plus the
   * number of consecutive attempts that have failed since the last ack. A test uses it to read the
   * schedule; no decision is made here.
   */
  readonly onBackoff?: (delayMs: number, failures: number) => void;
  /** Diagnostic seam: called after every ack, with the fresh attempt and its 1-based dial number. */
  readonly onConnect?: (connection: RegisteredConnection, attempt: number) => void;
  /** A uniform value in [0, 1); defaults to `Math.random`. A test fixes it to pin the jitter. */
  readonly random?: () => number;
  /** Reconnect floor; defaults to the protocol's 500 ms. */
  readonly backoffMinMs?: number;
  /** Reconnect cap; defaults to the protocol's 5 s. */
  readonly backoffMaxMs?: number;
}

/**
 * One service instance's connection to one hub across stream failures: it dials, waits for the
 * ack, and when the stream ends it waits a jittered exponential backoff and dials again.
 *
 * The rules follow the reference libraries (`protocol.md`, "Reconnect and backoff"):
 *
 * - An ordinary closure — a clean `server-end`, a non-refusal `transport-error`, a handshake
 *   timeout, or the heartbeat loop's silent-hub close — reconnects. The wait starts at 500 ms,
 *   doubles per consecutive failure up to 5 s, and is jittered by ±20 % (at the cap, downward
 *   only over 80–100 %). Every wait is scheduled on the injected `Clock`.
 * - A stream that reached the ack resets the wait to 500 ms and the failure count to zero
 *   (`HubConnection.kt:1021-1027`, `connection.go:298-301`, `connection.rs:1288-1294`,
 *   `_connection.py:720-721`): the hub proved it is back.
 * - An access-control refusal (`UNAUTHENTICATED`, `PERMISSION_DENIED`) is retried at 80–100 % of
 *   the cap, as the reference libraries retry a refusal; an `UNAUTHENTICATED` one also retires the
 *   access token the attempt presented, so the next attempt fetches a new one. A catalogue refusal
 *   (`FAILED_PRECONDITION`, `ALREADY_EXISTS`, `INVALID_ARGUMENT`) is terminal: `lastRejection`
 *   keeps it and no attempt follows. `lastRejection` is never cleared.
 * - Every attempt is a **fresh stream to the same configured hub**: `dial` is called again, a new
 *   `Register` is built from `input` and sent with its own `Heartbeat`, a new reader starts at
 *   the ack, and a new heartbeat loop starts from the new ack. The previous duplex is left ended
 *   (the reader's claim keeps it unreadable); nothing queued for it leaks into the next stream.
 *   The library never re-targets: `hubDial(client)` dials the same `HubClient` every time, so a
 *   reconnect rebinds to the same hub address (a DNS answer may move it, case-wise as any gRPC
 *   channel); a `RegisterAck.hubId` may therefore differ between attempts and is read per
 *   attempt, never cached across one.
 * - The dial count (`attempts`) is monotonic for the connection's whole life and is **not** reset
 *   by an ack; the backoff base and the failure count are (see above). `lastRejection` is
 *   terminal, so it is never cleared by a later ack.
 *
 * What this module does not do: it does not serve requests, route messages, subscribe, end
 * served subscriptions, drain handlers or expose a public API. `onMessage` and `onEnd` are the
 * same consumer seams `connectRegister` takes.
 */
export interface ReconnectingConnection {
  /** Dials started so far, the first one included; monotonic for this connection's life. */
  readonly attempts: number;
  /** The attempt whose stream is registered now, or undefined between attempts. */
  readonly current: RegisteredConnection | undefined;
  /**
   * The latest refusal of this connection's registration, if any: an access refusal is retried at
   * the cap and does not end reconnection, a catalogue refusal is terminal. Never cleared.
   */
  readonly lastRejection: RegisterRejection | undefined;
  /** `RegisterAck.hub_id` of the latest acknowledged attempt, or undefined before the first ack. */
  readonly hubId: string | undefined;
  /**
   * Resolves with the first acknowledged attempt, or with undefined if the connection stopped
   * (refused, shut down, aborted or failed) before any stream registered. Never rejects.
   */
  readonly ready: Promise<RegisteredConnection | undefined>;
  /** Resolves once, when reconnecting stops and nothing is left scheduled or open. */
  readonly done: Promise<ReconnectStop>;
  /**
   * Stops reconnecting and, when a stream is live, deregisters it (`connectRegister`'s empty
   * `Register`, its `Heartbeat`, ≤1 s ack wait) while leaving the stream open for a handler drain.
   * A pending backoff timer is cleared and a handshake in flight is cancelled. The caller then
   * `shutdown()`s to half-close. Idempotent.
   */
  deregister(): Promise<void>;
  /**
   * Stops reconnecting and, when a stream is live, shuts it down in the ordered way (the empty
   * `Register`, its `Heartbeat`, ≤1 s ack wait, half-close, ≤2 s for the hub). A pending backoff
   * timer is cleared and a handshake in flight is cancelled, so the promise resolves only once no
   * timer, stream or read is left. Idempotent.
   */
  shutdown(): Promise<void>;
  /** Abrupt local stop: cancels a backoff wait or a handshake and closes a live stream; idempotent. */
  abort(): void;
}

type Stopping = 'shutdown' | 'abort';

class ReconnectLoop implements ReconnectingConnection {
  private readonly dial: HubDial;
  private readonly clock: Clock;
  private readonly input: RegisterInput;
  private readonly credentials: CredentialProvider | undefined;
  private readonly random: () => number;
  private readonly backoffMinMs: number;
  private readonly backoffMaxMs: number;
  private attemptsStarted = 0;
  private live: RegisteredConnection | undefined;
  private ackedHubId: string | undefined;
  private rejection: RegisterRejection | undefined;
  private stopping: Stopping | undefined;
  private finished = false;
  private dialled: HubStream | undefined;
  private timer: ClockTimer | undefined;
  private wake: (() => void) | undefined;
  private shutdownPromise: Promise<void> | undefined;
  private readySettled = false;
  private readonly options: ReconnectOptions;
  private resolveDone!: (stop: ReconnectStop) => void;
  private resolveReady!: (connection: RegisteredConnection | undefined) => void;
  readonly done: Promise<ReconnectStop>;
  readonly ready: Promise<RegisteredConnection | undefined>;

  constructor(options: ReconnectOptions) {
    this.options = options;
    this.dial = options.dial;
    this.clock = options.clock;
    this.input = options.input;
    this.credentials = options.credentials;
    this.random = options.random ?? Math.random;
    this.backoffMinMs = options.backoffMinMs ?? RECONNECT_BACKOFF_MIN_MS;
    this.backoffMaxMs = options.backoffMaxMs ?? RECONNECT_BACKOFF_MAX_MS;
    if (!(this.backoffMinMs > 0) || !(this.backoffMaxMs >= this.backoffMinMs)) {
      throw new RangeError(
        `reconnect backoff must be positive and min <= max, got ${this.backoffMinMs}..${this.backoffMaxMs} ms`,
      );
    }
    this.done = new Promise((resolve) => {
      this.resolveDone = resolve;
    });
    this.ready = new Promise((resolve) => {
      this.resolveReady = resolve;
    });
    void this.run();
  }

  get attempts(): number {
    return this.attemptsStarted;
  }

  get current(): RegisteredConnection | undefined {
    return this.live;
  }

  get lastRejection(): RegisterRejection | undefined {
    return this.rejection;
  }

  get hubId(): string | undefined {
    return this.ackedHubId;
  }

  async deregister(): Promise<void> {
    if (this.finished) {
      return;
    }
    // No attempt may follow this one: the empty Register is the last thing this connection says to
    // the hub, and a stream that ends during the caller's drain must not be re-dialled.
    this.stopping ??= 'shutdown';
    this.cancelWait();
    this.cancelDialled();
    const live = this.live;
    if (live !== undefined) {
      await live.deregister();
    }
  }

  shutdown(): Promise<void> {
    this.shutdownPromise ??= this.stop('shutdown');
    return this.shutdownPromise;
  }

  abort(): void {
    if (this.finished) {
      return;
    }
    this.stopping ??= 'abort';
    this.cancelWait();
    this.cancelDialled();
    this.live?.abort();
  }

  private async run(): Promise<void> {
    try {
      await this.connectLoop();
    } catch (error) {
      this.finish({ kind: 'failed', error: asError(error) });
    }
  }

  private async connectLoop(): Promise<void> {
    let backoff = this.backoffMinMs;
    let failures = 0;
    for (;;) {
      if (this.stopping !== undefined) {
        break;
      }
      this.attemptsStarted += 1;
      let presented: Credentials | undefined;
      try {
        // The credential answers first: a token endpoint that refuses opens no stream, and a token
        // file is read again for this attempt (a rotated secret applies without a restart).
        presented = await this.credentials?.forRegister();
      } catch {
        this.dialled = undefined;
        if (this.stopping !== undefined) {
          break;
        }
        failures += 1;
        backoff = await this.waitBeforeRetry(backoff, failures);
        continue;
      }
      if (this.stopping !== undefined) {
        break;
      }
      let connection: RegisteredConnection;
      try {
        connection = await connectRegister({
          dial: this.dialThrough,
          clock: this.clock,
          input: presented === undefined ? this.input : { ...this.input, credentials: presented },
          onMessage: this.options.onMessage,
          onEnd: this.options.onEnd,
          onDeregisterTimeout: this.options.onDeregisterTimeout,
          ...(this.options.onTick === undefined ? {} : { onTick: this.options.onTick }),
        });
      } catch (error) {
        this.dialled = undefined;
        if (this.stopping !== undefined) {
          break;
        }
        if (error instanceof RegisterRejectedError) {
          if (!isAccessRefusal(error.rejection.code)) {
            this.refuse(error.rejection);
            return;
          }
          // The hub's access control: retried at 80-100 % of the cap. An UNAUTHENTICATED stream
          // presented a token the hub does not take; the next attempt must fetch a new one.
          this.noteRejection(error.rejection);
          if (error.rejection.code === status.UNAUTHENTICATED) {
            this.credentials?.invalidate(presented);
          }
          failures += 1;
          backoff = await this.waitBeforeRetry(this.backoffMaxMs, failures);
          continue;
        }
        if (!isOrdinaryClosure(error)) {
          this.finish({ kind: 'failed', error: asError(error) });
          return;
        }
        failures += 1;
        backoff = await this.waitBeforeRetry(backoff, failures);
        continue;
      }
      this.dialled = undefined;
      // A stream that reached the ack proves the hub is back: the floor and the failure count
      // start over, as every reference does.
      backoff = this.backoffMinMs;
      failures = 0;
      this.live = connection;
      this.ackedHubId = connection.ack.hubId;
      this.settleReady(connection);
      try {
        this.options.onConnect?.(connection, this.attemptsStarted);
      } catch {
        // A diagnostic hook must not break the reconnect loop.
      }
      const end = await connection.reader.ended;
      this.live = undefined;
      if (this.stopping !== undefined) {
        break;
      }
      const refusal = refusalOf(end);
      if (refusal !== undefined) {
        if (!isAccessRefusal(refusal.code)) {
          this.refuse(refusal);
          return;
        }
        this.noteRejection(refusal);
        if (refusal.code === status.UNAUTHENTICATED) {
          this.credentials?.invalidate(presented);
        }
        failures += 1;
        backoff = await this.waitBeforeRetry(this.backoffMaxMs, failures);
        continue;
      }
      // An ordinary closure: a clean end, a non-refusal transport error, the heartbeat loop's
      // silent-hub close (a local close), or a shutdown of this attempt by the hub.
      failures += 1;
      backoff = await this.waitBeforeRetry(backoff, failures);
    }
    this.finish({ kind: this.stopping === 'abort' ? 'aborted' : 'shutdown' });
  }

  /** The dial seam with the raw stream kept while the attempt handshakes, so a stop can cancel it. */
  private readonly dialThrough: HubDial = () => {
    const stream = this.dial();
    this.dialled = stream;
    return stream;
  };

  /**
   * Jitters and schedules the next attempt on the clock seam. Returns the base for the attempt
   * after it (the caller replaces its `backoff` with it), so the schedule grows even if the wait
   * is cancelled by a stop.
   */
  private async waitBeforeRetry(backoff: number, failures: number): Promise<number> {
    const delay = jitterMs(backoff, this.backoffMaxMs, this.random());
    try {
      this.options.onBackoff?.(delay, failures);
    } catch {
      // A diagnostic hook must not break the reconnect loop.
    }
    await this.wait(delay);
    return nextBackoff(backoff, this.backoffMinMs, this.backoffMaxMs);
  }

  private wait(delayMs: number): Promise<void> {
    return new Promise((resolve, reject) => {
      this.wake = () => {
        this.wake = undefined;
        this.timer = undefined;
        resolve();
      };
      try {
        this.timer = this.clock.setTimeout(() => this.wake?.(), delayMs);
      } catch (error) {
        this.wake = undefined;
        reject(error);
      }
    });
  }

  private cancelWait(): void {
    if (this.timer !== undefined) {
      const timer = this.timer;
      this.timer = undefined;
      this.clock.clearTimeout(timer);
    }
    const wake = this.wake;
    this.wake = undefined;
    wake?.();
  }

  private cancelDialled(): void {
    const stream = this.dialled;
    this.dialled = undefined;
    if (stream === undefined) {
      return;
    }
    try {
      stream.cancel();
    } catch {
      // Already gone; destroy below is the second, equally optional, attempt.
    }
    try {
      stream.destroy();
    } catch {
      // Already destroyed.
    }
  }

  private async stop(stopping: Stopping): Promise<void> {
    if (this.finished) {
      return;
    }
    this.stopping ??= stopping;
    this.cancelWait();
    this.cancelDialled();
    const live = this.live;
    try {
      await live?.shutdown();
    } finally {
      // The loop sees the end of the live stream (or the cancelled handshake) and finishes, so
      // resolving here guarantees no timer, stream or read is left. A shutdown that rejected still
      // closed its stream, so `done` settles and must not be left unobserved.
      await this.done;
    }
  }

  /** Keeps the latest refusal for `lastRejection` without ending the loop (an access refusal). */
  private noteRejection(rejection: RegisterRejection): void {
    this.rejection = rejection;
  }

  private refuse(rejection: RegisterRejection): void {
    this.rejection = rejection;
    this.finish({ kind: 'refused', rejection });
  }

  private settleReady(connection: RegisteredConnection | undefined): void {
    if (this.readySettled) {
      return;
    }
    this.readySettled = true;
    this.resolveReady(connection);
  }

  private finish(stop: ReconnectStop): void {
    if (this.finished) {
      return;
    }
    this.finished = true;
    this.cancelWait();
    this.settleReady(undefined);
    this.resolveDone(stop);
  }
}

function isOrdinaryClosure(error: unknown): boolean {
  if (error instanceof HandshakeTimeoutError) {
    return true;
  }
  return error instanceof RegisterHandshakeError && error.rejection === undefined;
}

function refusalOf(end: HubStreamEnd): RegisterRejection | undefined {
  if (end.kind !== 'transport-error' || !isRegisterRefusal(end.error.code)) {
    return undefined;
  }
  return rejectionFrom(end.error);
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

/**
 * Starts a connection that keeps a stream registered to one hub: it dials at once, retries an
 * ordinary closure with the reference jittered exponential backoff on `options.clock`, and stops
 * for good on a hub refusal (`lastRejection`).
 */
export function reconnectHub(options: ReconnectOptions): ReconnectingConnection {
  return new ReconnectLoop(options);
}
