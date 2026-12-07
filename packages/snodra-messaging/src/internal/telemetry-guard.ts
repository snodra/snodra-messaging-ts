import {
  type CallKind,
  type CallOutcome,
  type Gauges,
  type Handling,
  noTelemetry,
  type Telemetry,
  type TokenResult,
} from '../telemetry.js';

/**
 * The telemetry of an app with every call isolated, as the released libraries isolate theirs: a
 * method that throws does not reach the caller of the library method that reported it, and the
 * first failure is warned about once. The implementation keeps being called, so one that fails
 * once and recovers is used again.
 *
 * `handle` needs care: the handler runs inside the implementation's span. A failure before the
 * body starts runs the body plainly; a failure after the body settled keeps the body's result or
 * error; a failure that cuts the body short is the only one that surfaces, because there is
 * nothing left to answer with. The default `NoTelemetry` is returned as it is, so an app without
 * telemetry pays nothing.
 */
export function guardedTelemetry(telemetry: Telemetry): Telemetry {
  if (telemetry === noTelemetry) {
    return telemetry;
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
    observeGauges(read: () => Gauges): void {
      guard('observeGauges', () => telemetry.observeGauges(read), undefined);
    },
    inject(headers: Record<string, string>): void {
      guard('inject', () => telemetry.inject(headers), undefined);
    },
    async handle<Result>(handling: Handling, run: () => Result | PromiseLike<Result>): Promise<Result> {
      let started = false;
      let settled:
        | { readonly ok: true; readonly value: Result }
        | { readonly ok: false; readonly error: unknown }
        | undefined;
      try {
        return await telemetry.handle(handling, async () => {
          started = true;
          try {
            const value = await run();
            settled = { ok: true, value };
            return value;
          } catch (error) {
            settled = { ok: false, error };
            throw error;
          }
        });
      } catch (error) {
        if (settled !== undefined) {
          if (settled.ok) {
            warn('handle', error);
            return settled.value;
          }
          throw settled.error;
        }
        warn('handle', error);
        if (!started) {
          return run();
        }
        throw error;
      }
    },
  };
}
