import type { NoticeKind } from '../notice.js';
import {
  type CallKind,
  type CallOutcome,
  type EventConsumeOutcome,
  type Gauges,
  type Handling,
  noTelemetry,
  type SagaTelemetryHooks,
  type Telemetry,
  type TokenResult,
} from '../telemetry.js';

/** The notice hook, always there on the app's guarded telemetry. */
export interface NoticeTelemetryHook {
  noticeReceived(kind: NoticeKind, type: string): void;
}

/**
 * The telemetry of an app with every call isolated, as the released libraries isolate theirs: a
 * method that throws does not reach the caller of the library method that reported it, and the
 * first failure is warned about once. The implementation keeps being called, so one that fails
 * once and recovers is used again.
 *
 * `handle` needs care: the handler runs inside the implementation's span, and the handler's own
 * result or error is always the answer, whatever the implementation does with it. The body runs
 * at most once, through one promise: a `handle` that never runs it is ignored and the body runs
 * after; one that resolves early is waited out; one that returns a value of its own is ignored;
 * one that catches the body's error and resolves still gets that error thrown; one that throws
 * before the body runs is ignored and the body runs plainly. The default `NoTelemetry` is
 * returned as it is, so an app without telemetry pays nothing.
 */
export function guardedTelemetry(telemetry: Telemetry): Telemetry & SagaTelemetryHooks & NoticeTelemetryHook {
  if (telemetry === noTelemetry) {
    return noTelemetry;
  }
  let warned = false;
  const warn = (method: string, error: unknown): void => {
    if (warned) {
      return;
    }
    warned = true;
    const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    process.emitWarning(`the telemetry implementation threw in ${method}; its failures are ignored`, {
      code: 'SNODRA_TELEMETRY',
      detail,
    });
  };
  const guard = <Result>(method: string, run: () => Result, fallback: Result): Result => {
    try {
      return run();
    } catch (error) {
      warn(method, error);
      return fallback;
    }
  };

  return {
    countsOutbox: telemetry.countsOutbox === true,
    get countsSagas() {
      return guard('countsSagas', () => telemetry.countsSagas === true, false);
    },
    requestDone(kind: CallKind, type: string, outcome: CallOutcome, seconds: number): void {
      guard('requestDone', () => telemetry.requestDone(kind, type, outcome, seconds), undefined);
    },
    tokenFetched(result: TokenResult): void {
      guard('tokenFetched', () => telemetry.tokenFetched(result), undefined);
    },
    certificateRotated(): void {
      guard('certificateRotated', () => telemetry.certificateRotated(), undefined);
    },
    credentialsRefreshSent(): void {
      guard('credentialsRefreshSent', () => telemetry.credentialsRefreshSent(), undefined);
    },
    noticeReceived(kind, type) {
      guard('noticeReceived', () => telemetry.noticeReceived?.(kind, type), undefined);
    },
    observeGauges(read: () => Gauges): void {
      guard('observeGauges', () => telemetry.observeGauges(read), undefined);
    },
    inject(headers: Record<string, string>): void {
      guard('inject', () => telemetry.inject(headers), undefined);
    },
    outboxPublished(outcome: 'ok' | 'failed'): void {
      guard('outboxPublished', () => telemetry.outboxPublished(outcome), undefined);
    },
    eventConsumed(processor: string, type: string, outcome: EventConsumeOutcome): void {
      guard('eventConsumed', () => telemetry.eventConsumed(processor, type, outcome), undefined);
    },
    eventHandled(processor: string, type: string, seconds: number): void {
      guard('eventHandled', () => telemetry.eventHandled(processor, type, seconds), undefined);
    },
    sagaStarted(sagaType) {
      guard('sagaStarted', () => telemetry.sagaStarted?.(sagaType), undefined);
    },
    sagaEnded(sagaType) {
      guard('sagaEnded', () => telemetry.sagaEnded?.(sagaType), undefined);
    },
    sagaEvent(sagaType, outcome) {
      guard('sagaEvent', () => telemetry.sagaEvent?.(sagaType, outcome), undefined);
    },
    deadlineFired(name) {
      guard('deadlineFired', () => telemetry.deadlineFired?.(name), undefined);
    },
    externalCall(handler, outcome) {
      guard('externalCall', () => telemetry.externalCall?.(handler, outcome), undefined);
    },
    sagaCommandFailure(commandType, reason) {
      guard('sagaCommandFailure', () => telemetry.sagaCommandFailure?.(commandType, reason), undefined);
    },
    async handle<Result>(handling: Handling, run: () => Result | PromiseLike<Result>): Promise<Result> {
      // The handler's work, started at most once and always awaited here: the implementation's
      // `handle` is a wrapper, never the owner of the handler's outcome.
      let body: Promise<Result> | undefined;
      const start = (): Promise<Result> => {
        if (body === undefined) {
          body = Promise.resolve().then(run);
          // The implementation may return before the body settles and never await it: a rejection
          // must not become an unhandled one while the body is still the answer being read.
          body.catch(() => {});
        }
        return body;
      };
      try {
        await telemetry.handle(handling, start);
      } catch (error) {
        if (body === undefined) {
          // It failed before the handler started: run the handler plainly, and say so once.
          warn('handle', error);
          return start();
        }
        const outcome = await body.then(
          (value) => ({ ok: true as const, value }),
          (failure: unknown) => ({ ok: false as const, failure }),
        );
        // A failure of the handler itself is the one the implementation rethrows: it is the
        // handler's answer, not a telemetry failure.
        if (outcome.ok || error !== outcome.failure) {
          warn('handle', error);
        }
        if (outcome.ok) {
          return outcome.value;
        }
        throw outcome.failure;
      }
      if (body === undefined) {
        // It returned without running the handler: run it now, as if no telemetry had been asked.
        warn('handle', new Error('the telemetry did not run the handler'));
        return start();
      }
      return body;
    },
  };
}
