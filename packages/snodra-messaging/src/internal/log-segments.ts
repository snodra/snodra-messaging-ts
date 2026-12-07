/**
 * The in-memory event log: FNV-1a 64 for the segment choice, and one log per source split into a
 * fixed number of segments whose records stay in append order.
 *
 * The hash is the one the specification's reference in-memory event store uses: FNV-1a 64 of the
 * key's UTF-8 bytes, unsigned, modulo the number of segments, so a key lands on the same segment
 * in every process and every run.
 */

const MASK64 = (1n << 64n) - 1n;

/** FNV-1a 64's offset basis. */
export const FNV_OFFSET_BASIS = 0xcbf29ce484222325n;

/** FNV-1a 64's prime. */
export const FNV_PRIME = 0x100000001b3n;

const encoder = new TextEncoder();

/** FNV-1a 64 of `bytes`, unsigned. */
export function fnv1a64(bytes: Uint8Array): bigint {
  let hash = FNV_OFFSET_BASIS;
  for (const byte of bytes) {
    hash = ((hash ^ BigInt(byte)) * FNV_PRIME) & MASK64;
  }
  return hash;
}

/** The segment of `key`: FNV-1a 64 of its UTF-8 bytes, unsigned, modulo `segments`. */
export function segmentOf(key: string, segments: number): number {
  return Number(fnv1a64(encoder.encode(key)) % BigInt(segments));
}

/** One appended event, kept as published. */
export interface LogRecord {
  readonly key: string | undefined;
  readonly headers: Readonly<Record<string, string>>;
  readonly payload: Uint8Array;
  readonly timestampMs: number;
}

/** One source's log: `segmentCount` lists of records, each in append order. */
export class SourceLog {
  readonly segmentCount: number;
  readonly #segments: LogRecord[][];

  constructor(segmentCount: number) {
    this.segmentCount = segmentCount;
    this.#segments = Array.from({ length: segmentCount }, () => []);
  }

  /** The position of the next event appended to `segment`. */
  head(segment: number): number {
    return this.#records(segment).length;
  }

  /** The record at `position` of `segment`, or undefined when nothing was appended there yet. */
  at(segment: number, position: number): LogRecord | undefined {
    return this.#records(segment)[position];
  }

  /** The last record appended to `segment`, or undefined when it holds nothing. */
  last(segment: number): LogRecord | undefined {
    const records = this.#records(segment);
    return records[records.length - 1];
  }

  /** Appends `record` at the head of `segment`. */
  append(segment: number, record: LogRecord): void {
    this.#records(segment).push(record);
  }

  #records(segment: number): LogRecord[] {
    const records = this.#segments[segment];
    if (records === undefined) {
      throw new RangeError(`no segment ${segment} (segments 0 to ${this.segmentCount - 1})`);
    }
    return records;
  }
}

/** Every source's log, created on first use. */
export class LogSegments {
  readonly segmentCount: number;
  readonly #sources = new Map<string, SourceLog>();

  constructor(segmentCount: number) {
    this.segmentCount = segmentCount;
  }

  /** The log of `source`, created empty on first use. */
  source(source: string): SourceLog {
    let log = this.#sources.get(source);
    if (log === undefined) {
      log = new SourceLog(this.segmentCount);
      this.#sources.set(source, log);
    }
    return log;
  }

  /** The log of `source`, or undefined when nothing was published to it. */
  existing(source: string): SourceLog | undefined {
    return this.#sources.get(source);
  }

  /** The position of the next event appended to `segment` of `source`; 0 for an unknown source. */
  head(source: string, segment: number): number {
    return this.#sources.get(source)?.head(segment) ?? 0;
  }
}
