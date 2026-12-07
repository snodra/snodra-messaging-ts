/**
 * The schema-version headers: what names them, how a value is written and read, and what a request
 * or an event carries.
 *
 * `snodra-schema-version` is the version of a request type or of an event type,
 * `snodra-response-schema-version` the version of the response the caller expects. Every request
 * carries both and every event carries the first, always explicit (also for version 1). One parser
 * reads them everywhere: requests, events and the records a consumer reads.
 *
 * `library-authors/contracts.md`, "Request headers" and "Event versions".
 */

/** The version of the payload: of the request type, or of the event type. */
export const PAYLOAD_VERSION_HEADER = 'snodra-schema-version';

/** The version of the response the caller expects. */
export const RESPONSE_VERSION_HEADER = 'snodra-response-schema-version';

/** The largest version a header may name (an unsigned 32-bit integer). */
export const MAX_VERSION = 0xffffffff;

const VERSION = /^[1-9][0-9]*$/;

/**
 * The version `value` writes, or `undefined` when it is not one: ASCII digits without a sign, a
 * leading zero or white space (`[1-9][0-9]*`) that fit an unsigned 32-bit integer.
 */
export function parseVersion(value: string): number | undefined {
  if (value.length > 10 || !VERSION.test(value)) {
    return undefined;
  }
  const version = Number(value);
  return version <= MAX_VERSION ? version : undefined;
}

/**
 * The version `headers` name under `name`: 1 when the header is absent, `undefined` when it is
 * malformed (anything but `[1-9][0-9]*` in an unsigned 32-bit range).
 */
export function headerVersion(
  headers: Readonly<Record<string, string>>,
  name: string = PAYLOAD_VERSION_HEADER,
): number | undefined {
  const value = headers[name];
  return value === undefined ? 1 : parseVersion(value);
}

/** Why the header `name` of `headers` is no version, for an error or a log line. */
export function malformed(headers: Readonly<Record<string, string>>, name: string = PAYLOAD_VERSION_HEADER): string {
  const value = JSON.stringify(headers[name]) ?? 'undefined';
  return `${name} header ${value} is not a version (a positive integer up to ${MAX_VERSION})`;
}
