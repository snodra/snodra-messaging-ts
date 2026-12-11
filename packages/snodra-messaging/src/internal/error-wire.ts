import {
  CancelledError,
  type ErrorCode,
  HandlerBusyError,
  HandlerDisconnectedError,
  HandlerError,
  InvalidRequestError,
  MessageTimeoutError,
  NoHandlerError,
  PermissionDeniedError,
  RemoteHandlerError,
  type SnodraError,
  UnauthenticatedError,
} from '../errors.js';
import { Error as WireError, ErrorCode as WireErrorCode } from '../hubpb/hub.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });
const LINE_BREAKS = /\r\n|\n|\r/g;
const receivedDetails = new WeakMap<SnodraError, Uint8Array>();

/** The original details for byte-sensitive markers, separate from the public parsed value. */
export function receivedErrorDetails(error: SnodraError): Uint8Array | undefined {
  return receivedDetails.get(error);
}

const CODE_BY_NUMBER: Readonly<Record<number, ErrorCode>> = {
  1: 'NO_HANDLER',
  2: 'TIMEOUT',
  3: 'HANDLER_DISCONNECTED',
  4: 'HANDLER_ERROR',
  5: 'UNAUTHENTICATED',
  6: 'INVALID_REQUEST',
  7: 'PERMISSION_DENIED',
  8: 'RESOURCE_EXHAUSTED',
  9: 'CANCELLED',
};

const NUMBER_BY_CODE: Readonly<Record<ErrorCode, WireErrorCode>> = {
  NO_HANDLER: WireErrorCode.NO_HANDLER,
  TIMEOUT: WireErrorCode.TIMEOUT,
  HANDLER_DISCONNECTED: WireErrorCode.HANDLER_DISCONNECTED,
  HANDLER_ERROR: WireErrorCode.HANDLER_ERROR,
  UNAUTHENTICATED: WireErrorCode.UNAUTHENTICATED,
  INVALID_REQUEST: WireErrorCode.INVALID_REQUEST,
  PERMISSION_DENIED: WireErrorCode.PERMISSION_DENIED,
  RESOURCE_EXHAUSTED: WireErrorCode.RESOURCE_EXHAUSTED,
  CANCELLED: WireErrorCode.CANCELLED,
};

function oneLine(text: string): string {
  return text.replace(LINE_BREAKS, ' ');
}

function messageOf(error: unknown): string {
  if (error instanceof Error) {
    return error.message === '' ? error.name : error.message;
  }
  return String(error);
}

function detailsBytes(details: unknown): Uint8Array<ArrayBuffer> {
  if (details === undefined) {
    return new Uint8Array();
  }
  try {
    const text = JSON.stringify(details);
    return text === undefined ? new Uint8Array() : new Uint8Array(encoder.encode(text));
  } catch {
    // Details the JSON encoder cannot write are dropped, as the reference libraries do.
    return new Uint8Array();
  }
}

/**
 * The `Error` a handler's failure answers with: `HandlerError` is the only way a handler declares a
 * code, and any other thrown error — a received error that escaped the handler included — is
 * `HANDLER_ERROR`, on one line and without a stack trace. A nested call's `INVALID_REQUEST` is
 * about the request the handler made, not the one it was asked; the protocol means the declared
 * code to come from the handler itself (Go honours only a `handlerError`'s code, `errors.go`).
 * Details travel only with `HANDLER_ERROR`. This also encodes the two external-call error
 * subclasses' single-property details as the exact JSON marker bytes.
 */
export function errorToWire(requestId: string, error: unknown): WireError {
  let code: ErrorCode = 'HANDLER_ERROR';
  const message = messageOf(error);
  let details = new Uint8Array();

  if (error instanceof HandlerError) {
    code = error.code as ErrorCode;
    if (code === 'HANDLER_ERROR') {
      details = detailsBytes(error.details);
    }
  }

  return WireError.create({
    requestId,
    code: NUMBER_BY_CODE[code],
    message: oneLine(message),
    details,
  });
}

function parsedDetails(bytes: Uint8Array): unknown {
  if (bytes.length === 0) {
    return undefined;
  }
  try {
    return JSON.parse(decoder.decode(bytes));
  } catch {
    return new Uint8Array(bytes);
  }
}

/**
 * The caller's error for a hub's or a handler's `Error`. A code this library does not know reads
 * as `HANDLER_ERROR`; the messages of `NO_HANDLER`, `TIMEOUT`, `HANDLER_DISCONNECTED` and
 * `RESOURCE_EXHAUSTED` are the library's own, naming the type.
 */
export function errorFromWire(type: string, error: WireError): SnodraError {
  const code = CODE_BY_NUMBER[error.code] ?? 'HANDLER_ERROR';
  const text = error.message;
  switch (code) {
    case 'NO_HANDLER': {
      const detail = text.includes('; live: ') ? text : undefined;
      return new NoHandlerError(type, detail);
    }
    case 'TIMEOUT':
      return new MessageTimeoutError(type);
    case 'HANDLER_DISCONNECTED':
      return new HandlerDisconnectedError(type);
    case 'HANDLER_ERROR': {
      const received = new RemoteHandlerError(text, parsedDetails(error.details));
      receivedDetails.set(received, new Uint8Array(error.details));
      return received;
    }
    case 'UNAUTHENTICATED':
      return new UnauthenticatedError(text || 'unauthenticated');
    case 'INVALID_REQUEST':
      return new InvalidRequestError(text || 'invalid request');
    case 'PERMISSION_DENIED':
      return new PermissionDeniedError(text || 'access denied');
    case 'RESOURCE_EXHAUSTED':
      return new HandlerBusyError(type, text === '' ? undefined : text);
    case 'CANCELLED':
      return new CancelledError(text || 'cancelled by the hub');
  }
}
