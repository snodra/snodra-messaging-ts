/**
 * The W3C trace context the trace floor forwards: a request sent while a message is handled
 * carries that message's valid `traceparent` unchanged, so a trace still follows the message across
 * services. Only version `00`, lower-case hex and neither the trace id nor the parent id all zeros
 * is forwarded; anything else is dropped, never passed on. `tracestate` rides along only with a
 * valid `traceparent`.
 *
 * `library-authors/messages.md`, "Trace context"; Kotlin `Traceparents.kt`, Rust `context.rs`,
 * Go `internal/traceparent`, Python `_context.py`.
 */

const FORMAT = /^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$/;
const ZERO_TRACE = '0'.repeat(32);
const ZERO_PARENT = '0'.repeat(16);

/** `value` when it is a valid W3C `traceparent`, else undefined. */
export function validTraceparent(value: string | undefined): string | undefined {
  if (value === undefined) {
    return undefined;
  }
  const match = FORMAT.exec(value);
  if (match === null || match[1] === ZERO_TRACE || match[2] === ZERO_PARENT) {
    return undefined;
  }
  return value;
}
