/**
 * The refusal a message definition raises when a value does not match its shape.
 *
 * The code is the protocol's `INVALID_REQUEST`: the hub uses it when a payload cannot be
 * deserialised into the handler's parameter type, and a caller can match this class by code
 * rather than by text. It is internal until the public error surface ships.
 */
export class InvalidRequestError extends Error {
  readonly code = 'INVALID_REQUEST';
  readonly path: string;

  constructor(message: string, path = '') {
    super(message);
    this.name = 'InvalidRequestError';
    this.path = path;
  }
}
