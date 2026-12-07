import { NoTelemetry } from '../dist/index.js';

/**
 * A telemetry that records every event, in order, for the tests. `injectWith`, when set, is
 * applied to the headers the library is about to send (the recorder's own `inject`), and
 * `handlingActive` says whether an injected header was set inside a handling context.
 */
export class RecordingTelemetry extends NoTelemetry {
  constructor() {
    super();
    this.calls = [];
    this.tokens = [];
    this.rotations = 0;
    this.refreshes = 0;
    this.handlingRecords = [];
    this.injections = [];
    this.readGauges = undefined;
    this.injectWith = undefined;
    this.handlingActive = 0;
    this.outbox = [];
    this.consumed = [];
    this.handled = [];
    this.countsOutbox = false;
  }

  requestDone(kind, type, outcome, seconds) {
    this.calls.push({ kind, type, outcome, seconds });
  }

  tokenFetched(result) {
    this.tokens.push(result);
  }

  certificateRotated() {
    this.rotations += 1;
  }

  credentialsRefreshSent() {
    this.refreshes += 1;
  }

  observeGauges(read) {
    this.readGauges = read;
  }

  async handle(handling, run) {
    this.handlingRecords.push(handling);
    this.handlingActive += 1;
    try {
      return await super.handle(handling, run);
    } finally {
      this.handlingActive -= 1;
    }
  }

  inject(headers) {
    this.injections.push({ headers: { ...headers }, insideHandling: this.handlingActive > 0 });
    if (this.injectWith !== undefined) {
      this.injectWith(headers);
    }
  }

  outboxPublished(outcome) {
    this.outbox.push(outcome);
  }

  eventConsumed(processor, type, outcome) {
    this.consumed.push({ processor, type, outcome });
  }

  eventHandled(processor, type, seconds) {
    this.handled.push({ processor, type, seconds });
  }

  /** The gauges as the app reports them now (after `observeGauges`). */
  gauges() {
    return this.readGauges();
  }
}
