import { debuglog } from 'node:util';
import { type Notice as WireNotice, NoticeKind as WireNoticeKind } from '../hubpb/hub.js';
import type { Notice, NoticeKind } from '../notice.js';
import type { Clock, ClockTimer } from './clock.js';
import { durationText } from './duration.js';

/**
 * Hub notices, as the app handles them. A stream warns about each one once per (kind, type,
 * payload version, response version, event), before its `RegisterAck` as after it (the hub sends
 * one at most once per contract per session per hour), the app counts it
 * (`Telemetry.noticeReceived`) and queues it for `AppOptions.onNotice`. The callback runs off the
 * stream's read path, one notice at a time in arrival order over every hub, one per turn of the
 * event loop; one that throws (or returns a promise that rejects) is reported and the next notice
 * is delivered as usual. The shutdown waits at most `NOTICE_DRAIN_TIMEOUT_MS` for the queued
 * notices; past it no callback starts any more and the notices left are dropped, reported on the
 * `snodra` debug log (`NODE_DEBUG=snodra`) with their count.
 */

/** How long the shutdown waits for the callback of the queued notices. */
export const NOTICE_DRAIN_TIMEOUT_MS = 1000;

/** 9999-12-31T23:59:59.999Z in epoch milliseconds: a later `retire_at_ms` is no retirement date, as in every library. */
const MAX_RETIRE_AT_MS = 253_402_300_799_999n;

/** The warning code of the notice log lines and of a failed callback. */
export const NOTICE_WARNING_CODE = 'SNODRA_NOTICE';

/** The kind of the raw `Notice.kind`: a value this library does not know, UNSPECIFIED included, is `unknown`. */
export function noticeKindOf(kind: number): NoticeKind {
  switch (kind) {
    case WireNoticeKind.NOTICE_KIND_DEPRECATED:
      return 'deprecated';
    case WireNoticeKind.NOTICE_KIND_INCOMPATIBLE:
      return 'incompatible';
    default:
      return 'unknown';
  }
}

/**
 * The retirement date of a raw `retire_at_ms`: none for 0 or less, and none past
 * 9999-12-31T23:59:59.999Z (`MAX_RETIRE_AT_MS`).
 */
export function retireAtOf(ms: bigint | number): Date | null {
  const value = typeof ms === 'bigint' ? ms : Number.isSafeInteger(ms) ? BigInt(ms) : 0n;
  if (value <= 0n || value > MAX_RETIRE_AT_MS) {
    return null;
  }
  return new Date(Number(value));
}

/** The notice of the frame `notice` from the hub `hubId`. */
export function noticeOf(notice: WireNotice, hubId: string): Notice {
  return {
    kind: noticeKindOf(notice.kind),
    type: notice.type,
    payloadVersion: notice.payloadVersion,
    responseVersion: notice.responseVersion,
    event: notice.event,
    message: notice.message,
    retireAt: retireAtOf(notice.retireAtMs),
    hubId,
  };
}

/** The contract as the log line names it: `event <type> v<n>`, or `<type> v<n> (response v<m>)`. */
export function contractOf(notice: Notice): string {
  return notice.event
    ? `event ${notice.type} v${notice.payloadVersion}`
    : `${notice.type} v${notice.payloadVersion} (response v${notice.responseVersion})`;
}

/** What a stream warns about a notice once per: (kind, type, payload version, response version, event). */
export function noticeKey(notice: Notice): string {
  return JSON.stringify([notice.kind, notice.type, notice.payloadVersion, notice.responseVersion, notice.event]);
}

/** The warning of a notice: the hub, the kind, the contract, the hub's message and the retirement date (RFC 3339). */
export function noticeLine(notice: Notice): string {
  const article = notice.kind === 'incompatible' || notice.kind === 'unknown' ? 'an' : 'a';
  const retires = notice.retireAt === null ? '' : ` (retires at ${notice.retireAt.toISOString()})`;
  return `Hub ${notice.hubId} sent ${article} ${notice.kind} notice for ${contractOf(notice)}: ${notice.message}${retires}`;
}

/** A thrown value's text with its stack when it has one. */
export function failureText(failure: unknown): string {
  try {
    if (failure instanceof Error) {
      return failure.stack ?? `${failure.name}: ${failure.message}`;
    }
    return String(failure);
  } catch {
    return 'a value that cannot be printed';
  }
}

/** Warns under the notice code; a broken warning sink must not reach the caller. */
export function noticeWarning(message: string, detail?: string): void {
  try {
    process.emitWarning(message, { code: NOTICE_WARNING_CODE, ...(detail === undefined ? {} : { detail }) });
  } catch {
    // Reporting a notice is never worth failing the stream it arrived on.
  }
}

const snodraDebug = debuglog('snodra');

/** The seams of a lane: the clock of the shutdown's wait, and where the dropped notices are reported. */
export interface NoticeLaneOptions {
  readonly clock: Clock;
  /** Where a dropped count is reported; the `snodra` debug log (`NODE_DEBUG=snodra`) by default. */
  readonly debug?: (message: string) => void;
  /** Where a failed callback is reported; `process.emitWarning` under `SNODRA_NOTICE` by default. */
  readonly warn?: (message: string, detail: string) => void;
}

/** Delivers the notices to the callback, off the read path, one per turn of the event loop. */
export class NoticeLane {
  private readonly callback: ((notice: Notice) => unknown) | undefined;
  private readonly clock: Clock;
  private readonly debug: (message: string) => void;
  private readonly warn: (message: string, detail: string) => void;
  private readonly queue: Notice[] = [];
  private scheduled = false;
  /** Nothing is queued any more. */
  private closed = false;
  /** No callback starts any more. */
  private stopped = false;
  private idle: (() => void) | undefined;

  constructor(callback: ((notice: Notice) => unknown) | undefined, options: NoticeLaneOptions) {
    this.callback = callback;
    this.clock = options.clock;
    this.debug = options.debug ?? ((message) => snodraDebug('%s', message));
    this.warn = options.warn ?? noticeWarning;
  }

  /** Queues `notice` for the callback; never calls it here. Nothing is queued without a callback or once closed. */
  received(notice: Notice): void {
    if (this.callback === undefined || this.closed) {
      return;
    }
    this.queue.push(notice);
    this.schedule();
  }

  private schedule(): void {
    if (this.scheduled || this.stopped) {
      return;
    }
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.next();
    });
  }

  /** Delivers the oldest notice, then yields a turn before the next one (the shutdown's timer runs between them). */
  private next(): void {
    const callback = this.callback;
    // The stop is decided synchronously with the start of a callback: once `stopped` is set, none starts.
    if (this.stopped || callback === undefined) {
      return;
    }
    const notice = this.queue.shift();
    if (notice !== undefined) {
      this.call(callback, notice);
    }
    if (this.queue.length > 0) {
      this.schedule();
    } else if (this.closed) {
      this.idle?.();
    }
  }

  private call(callback: (notice: Notice) => unknown, notice: Notice): void {
    try {
      const result = callback(notice);
      if (
        result !== null &&
        typeof result === 'object' &&
        typeof (result as PromiseLike<unknown>).then === 'function'
      ) {
        Promise.resolve(result as PromiseLike<unknown>).then(undefined, (failure: unknown) =>
          this.failed(notice, failure),
        );
      }
    } catch (failure) {
      this.failed(notice, failure);
    }
  }

  private failed(notice: Notice, failure: unknown): void {
    try {
      this.warn(
        `a hub notice callback failed on the ${notice.kind} notice for ${contractOf(notice)}; the next notice is delivered as usual`,
        failureText(failure),
      );
    } catch {
      // The lane survives a broken warning sink too.
    }
  }

  /**
   * Queues nothing more and gives the queued notices at most `boundMs` to be delivered: past it no
   * callback starts any more and the rest are dropped, reported on the debug log with their count.
   * Once it resolves, no callback starts.
   */
  async close(boundMs: number = NOTICE_DRAIN_TIMEOUT_MS): Promise<void> {
    this.closed = true;
    if (this.queue.length === 0 || this.stopped) {
      return;
    }
    let timer: ClockTimer | undefined;
    const drained = await new Promise<boolean>((resolve) => {
      this.idle = () => resolve(true);
      try {
        timer = this.clock.setTimeout(() => resolve(false), boundMs);
      } catch {
        resolve(false);
      }
    });
    this.idle = undefined;
    if (timer !== undefined) {
      this.clock.clearTimeout(timer);
    }
    if (drained) {
      return;
    }
    this.stopped = true;
    const left = this.queue.length;
    this.queue.length = 0;
    try {
      this.debug(
        `hub notice callbacks not done within the shutdown's wait of ${durationText(boundMs)}: ${left} hub notice(s) dropped`,
      );
    } catch {
      // The shutdown goes on.
    }
  }
}
