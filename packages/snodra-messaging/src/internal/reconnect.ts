import { Metadata, status } from '@grpc/grpc-js';
import type { Credentials, ServerMessage } from '../hubpb/hub.js';
import { jitterMs, nextBackoff, RECONNECT_BACKOFF_MAX_MS, RECONNECT_BACKOFF_MIN_MS } from './backoff.js';
import type { Clock, ClockTimer } from './clock.js';
import {
  connectRegister,
  HandshakeTimeoutError,
  isRegisterRefusal,
  type NoticeHook,
  type RegisteredConnection,
  RegisterHandshakeError,
  type RegisterInput,
  RegisterRejectedError,
  type RegisterRejection,
  rejectionFrom,
} from './connection.js';
import type { CredentialProvider } from './credentials.js';
import type { ClientCertificateInfo } from './tls.js';
import type { HubDial, HubStream, HubStreamEnd } from './transport.js';

/**
 * Why the owner of a [`ReconnectingConnection`] stopped trying:
 *
 * - `shutdown`: `shutdown()` stopped the loop.
 * - `aborted`: `abort()` stopped the loop.
 * - `failed`: a programming error (a throwing `Clock`, a dial that hands back a stream that
 *   already has a reader) ended the loop rather than being retried forever.
 *
 * A refused `Register` does not stop the loop: every refusal is retried at the cap and kept in
 * `lastRejection` (`protocol.md`, Refusals, L1-REJECTION).
 */
export type ReconnectStop =
  | { readonly kind: 'shutdown' }
  | { readonly kind: 'aborted' }
  | { readonly kind: 'failed'; readonly error: Error };

/** What one connection attempt presents of the client certificate, tracked per ack for rollover. */
export interface AttemptCertificate {
  /** The adopted pair's generation: 0 at build, one more per adopted pair. */
  readonly generation: number;
  readonly info: ClientCertificateInfo;
  /** True when the pair had expired before the attempt: the hub is not dialled. */
  readonly expired: boolean;
}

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
  /**
   * True when the instance presents a client certificate. The hub closes a certificate session at
   * the certificate's `notAfter` with `UNAUTHENTICATED` "certificate expired": that is an ordinary
   * reconnect at the backoff floor, not a refusal (`protocol.md`, Refusals; L1-MTLS).
   */
  readonly presentsCertificate?: boolean;
  /**
   * Reads the client certificate files before every attempt (when the instance presents one):
   * returns the current generation, its info and whether it has expired (a locally refused,
   * never-dialled attempt names the expiry as `UNAUTHENTICATED`).
   */
  readonly certificate?: () => AttemptCertificate | undefined;
  /** The consumer seam, as for `connectRegister`: every message of the current attempt. */
  readonly onMessage?: (message: ServerMessage) => void;
  /** A request, `Cancel` or `Flow` before the ack, served at once (as `connectRegister`). */
  readonly onPreAck?: (message: ServerMessage, connection: RegisteredConnection) => void;
  /** Every `Notice` of the current attempt, before its ack as after it (as `connectRegister`). */
  readonly onNotice?: NoticeHook;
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
 * - Every refusal of the `Register` — `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION`,
 *   `UNAUTHENTICATED`, `PERMISSION_DENIED` — is retried at 80–100 % of the cap, as the specification
 *   requires and the four references do (`protocol.md`, Refusals, L1-REJECTION; Kotlin
 *   `HubConnection.kt:1054-1073`, Rust `connection.rs:1347`, Go `connection.go:345-375`, Python
 *   `_connection.py:757-769`). `lastRejection` keeps the latest one (never cleared); an
 *   `UNAUTHENTICATED` one also retires the access token the attempt presented, so the next attempt
 *   fetches a new one, while `PERMISSION_DENIED` keeps it.
 * - Every attempt is a **fresh stream to the same configured hub**: `dial` is called again, a new
 *   `Register` is built from `input` and sent with its own `Heartbeat`, a new reader starts at
 *   the ack, and a new heartbeat loop starts from the new ack. The previous duplex is left ended
 *   (the reader's claim keeps it unreadable); nothing queued for it leaks into the next stream.
 *   The library never re-targets: `hubDial(client)` dials the same `HubClient` every time, so a
 *   reconnect rebinds to the same hub address (a DNS answer may move it, case-wise as any gRPC
 *   channel); a `RegisterAck.hubId` may therefore differ between attempts and is read per
 *   attempt, never cached across one.
 * - The dial count (`attempts`) is monotonic for the connection's whole life and is **not** reset
 *   by an ack; the backoff base and the failure count are (see above). `lastRejection` is never
 *   cleared by a later ack; `currentRejection` is (it describes a hub that has not answered
 *   since), and `ready()` reads it.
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
   * The latest refusal of this connection's registration, if any: every refusal is retried at the
   * cap. Never cleared (the public `rejection()` surface keeps the newest).
   */
  readonly lastRejection: RegisterRejection | undefined;
  /** The refusal of the attempts since the last ack; cleared by an ack. What `ready()` reads. */
  readonly currentRejection: RegisterRejection | undefined;
  /** The certificate the live acknowledged stream presents; undefined between attempts or without one. */
  readonly presentedCertificate: AttemptCertificate | undefined;
  /**
   * Resolves with the next refusal recorded, or never; `cancel()` removes the waiter. `ready()`
   * races it against the ack.
   */
  waitForRejection(): { readonly promise: Promise<RegisterRejection>; cancel(): void };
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
  /**
   * Half-closes the live stream for a certificate rollover and opens the next stream at once with
   * the renewed pair (no backoff); no-op when no stream is live. The caller accounts for the
   * drain before this closes the stream.
   */
  rollClose(): Promise<void>;
}

type Stopping = 'shutdown' | 'abort';

class ReconnectLoop implements ReconnectingConnection {
  private readonly dial: HubDial;
  private readonly clock: Clock;
  private readonly input: RegisterInput;
  private readonly credentials: CredentialProvider | undefined;
  private readonly presentsCertificate: boolean;
  private readonly random: () => number;
  private readonly backoffMinMs: number;
  private readonly backoffMaxMs: number;
  private attemptsStarted = 0;
  private live: RegisteredConnection | undefined;
  private ackedHubId: string | undefined;
  private rejection: RegisterRejection | undefined;
  private refusal: RegisterRejection | undefined;
  private refusalWaiters: ((rejection: RegisterRejection) => void)[] = [];
  private stopping: Stopping | undefined;
  private finished = false;
  private rollNext = false;
  private presented: AttemptCertificate | undefined;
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
    this.presentsCertificate = options.presentsCertificate === true;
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

  get currentRejection(): RegisterRejection | undefined {
    return this.refusal;
  }

  get presentedCertificate(): AttemptCertificate | undefined {
    return this.presented;
  }

  waitForRejection(): { readonly promise: Promise<RegisterRejection>; cancel(): void } {
    let resolve!: (rejection: RegisterRejection) => void;
    const promise = new Promise<RegisterRejection>((done) => {
      resolve = done;
    });
    this.refusalWaiters.push(resolve);
    return {
      promise,
      cancel: () => {
        this.refusalWaiters = this.refusalWaiters.filter((waiter) => waiter !== resolve);
      },
    };
  }

  get hubId(): string | undefined {
    return this.ackedHubId;
  }

  async rollClose(): Promise<void> {
    if (this.finished) {
      return;
    }
    const live = this.live;
    if (live === undefined) {
      return;
    }
    this.rollNext = true;
    await live.close();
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
      let attemptCertificate: AttemptCertificate | undefined;
      if (this.options.certificate !== undefined) {
        try {
          attemptCertificate = this.options.certificate();
        } catch {
          attemptCertificate = undefined;
        }
        if (attemptCertificate?.expired === true) {
          // Never present a certificate the library knows has expired: a local rejection the
          // backoff still retries until a renewed pair is adopted.
          const text = `client certificate ${attemptCertificate.info.fingerprint} of ${attemptCertificate.info.service} expired at ${new Date(attemptCertificate.info.notAfter).toISOString()}: renew the files`;
          this.noteRejection({
            code: status.UNAUTHENTICATED,
            details: text,
            message: text,
            metadata: new Metadata(),
          });
          this.dialled = undefined;
          failures += 1;
          backoff = await this.waitBeforeRetry(backoff, failures);
          continue;
        }
      }
      let presented: Credentials | undefined;
      try {
        // The credential answers first: a token endpoint that refuses opens no stream, and a token
        // file is read again for this attempt (a rotated secret applies without a restart).
        presented = await this.credentials?.forRegister();
      } catch (error) {
        this.dialled = undefined;
        if (this.stopping !== undefined) {
          break;
        }
        // protocol.md, Credentials: a token that cannot be had is kept as the connection's last
        // rejection (`UNAUTHENTICATED`, naming the access token) and retried at the ordinary
        // backoff, as Kotlin/Go/Rust/Python do.
        this.noteRejection(tokenRejection(error));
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
          ...(this.options.onPreAck === undefined ? {} : { onPreAck: this.options.onPreAck }),
          ...(this.options.onNotice === undefined ? {} : { onNotice: this.options.onNotice }),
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
          // Every refusal is retried at 80-100 % of the cap, as the specification requires and the
          // references do; an UNAUTHENTICATED one presented a token the hub does not take, so the
          // next attempt must fetch a new one.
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
      this.presented = attemptCertificate;
      this.ackedHubId = connection.ack.hubId;
      this.refusal = undefined; // a refusal no longer describes a hub that has answered since
      this.settleReady(connection);
      try {
        this.options.onConnect?.(connection, this.attemptsStarted);
      } catch {
        // A diagnostic hook must not break the reconnect loop.
      }
      const end = await connection.reader.ended;
      this.live = undefined;
      this.presented = undefined;
      if (this.stopping !== undefined) {
        break;
      }
      if (this.rollNext) {
        // A rollover closed this stream on purpose: reconnect at once with the renewed pair.
        this.rollNext = false;
        backoff = this.backoffMinMs;
        failures = 0;
        continue;
      }
      // The hub ends a certificate session at the certificate's notAfter ("certificate expired"):
      // an ordinary reconnect at the floor, not a refusal, and never in `lastRejection`.
      if (this.presentsCertificate && isCertificateExpiredClose(end)) {
        failures += 1;
        await this.waitBeforeRetry(this.backoffMinMs, failures);
        continue;
      }
      const refusal = refusalOf(end);
      if (refusal !== undefined) {
        // A stream the hub refused after its ack is a refusal too, retried at the cap. The token to
        // retire is the one the hub was told last: a renewal on the live stream replaced the
        // Register's, and retiring only that one would hand the refused session's token out again.
        this.noteRejection(refusal);
        if (refusal.code === status.UNAUTHENTICATED) {
          this.credentials?.invalidate(connection.credentials ?? presented);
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

  /** Keeps the refusal for `lastRejection`/`currentRejection`; the loop goes on retrying. */
  private noteRejection(rejection: RegisterRejection): void {
    this.rejection = rejection;
    this.refusal = rejection;
    const waiters = this.refusalWaiters;
    this.refusalWaiters = [];
    for (const waiter of waiters) {
      waiter(rejection);
    }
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

/** The rejection a token-endpoint failure is kept as: `UNAUTHENTICATED`, naming the token. */
function tokenRejection(error: unknown): RegisterRejection {
  const message = error instanceof Error ? error.message : String(error);
  const text = `no access token: ${message}`;
  return { code: status.UNAUTHENTICATED, details: text, message: text, metadata: new Metadata() };
}

function isOrdinaryClosure(error: unknown): boolean {
  if (error instanceof HandshakeTimeoutError) {
    return true;
  }
  return error instanceof RegisterHandshakeError && error.rejection === undefined;
}

/**
 * True for the hub's close of a certificate session at the certificate's `notAfter`:
 * `UNAUTHENTICATED` whose text says "certificate expired" (Kotlin `HubConnection.kt:1044-1052`,
 * Rust `connection.rs:1319-1332`, Go `connection.go:333-343`, Python `_connection.py:794-805`).
 */
function isCertificateExpiredClose(end: HubStreamEnd): boolean {
  if (end.kind !== 'transport-error' || end.error.code !== status.UNAUTHENTICATED) {
    return false;
  }
  const text = `${end.error.details} ${end.error.message}`.toLowerCase();
  return text.includes('certificate expired');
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
 * ordinary closure with the reference jittered exponential backoff on `options.clock`, and retries
 * a registration refusal at 80-100 % of the cap (`lastRejection`).
 */
export function reconnectHub(options: ReconnectOptions): ReconnectingConnection {
  return new ReconnectLoop(options);
}
