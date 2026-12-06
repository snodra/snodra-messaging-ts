import { InvalidContractError } from './errors.js';
import {
  ContractKind,
  type EventContract as WireEventContract,
  type MessageContract as WireMessageContract,
} from './hubpb/hub.js';
import type { MessageDefinitionLike } from './message.js';
import { checkSchemaDocument } from './schema.js';

/**
 * The contract of one command or query type an app handles, as its `Register` declares it to a
 * hub: the wire type, its kind, the payload and response versions, and both JSON Schemas
 * (`library-authors/contracts.md`, "The contract of a handled type").
 */
export interface MessageContract {
  /** The wire type name of the request, as `Register.contracts` carries it. */
  readonly type: string;
  /** The list the type is registered in. */
  readonly kind: 'command' | 'query';
  /** True when the type is in `Register.shared_query_types`. */
  readonly shared: boolean;
  /** True when the type is in `Register.subscription_query_types` (no subscription handlers yet). */
  readonly subscription: boolean;
  /** The version of the request type. */
  readonly payloadVersion: number;
  /** The version of the reply type. */
  readonly responseVersion: number;
  /** The payload document as it is sent: generated, or a checked-in override unchanged. */
  readonly payloadSchema: Uint8Array;
  /** The response document as it is sent: generated, or a checked-in override unchanged. */
  readonly responseSchema: Uint8Array;
  /** True when either document is a checked-in override. */
  readonly schemaOverride: boolean;
}

/** The contract of one event type an app consumes; no event handlers exist yet. */
export interface EventContract {
  /** The wire type name of the event. */
  readonly type: string;
  /** The version of the event type. */
  readonly version: number;
  /** The payload document as it is sent. */
  readonly schema: Uint8Array;
  /** True when the document is a checked-in override. */
  readonly schemaOverride: boolean;
}

/** The contracts an app declares to the hubs, each list sorted by type. */
export interface Contracts {
  /** The commands and queries the app handles. */
  readonly messages: readonly MessageContract[];
  /** The event types it consumes. */
  readonly events: readonly EventContract[];
}

/** @internal One registered handler as the contract builder sees it. */
export interface DeclaredHandler {
  readonly kind: 'command' | 'query';
  readonly shared: boolean;
  readonly request: MessageDefinitionLike;
  readonly reply: MessageDefinitionLike;
}

/** @internal The two repeated fields every `Register` with types carries. */
export interface DeclaredContracts {
  readonly contracts: readonly WireMessageContract[];
  readonly eventContracts: readonly WireEventContract[];
}

/** @internal The wire fields and the public view of one set of handlers. */
export interface Declared {
  readonly declared: DeclaredContracts;
  readonly view: Contracts;
}

/**
 * Builds `Register.contracts` and `Register.event_contracts` from the handlers the app registered,
 * in the order the references use (sorted by type name), plus the public view `contracts()`
 * returns.
 *
 * A contract carries the request's type, the kind of the list it is in, the shared flag, both
 * versions and the schema bytes exactly as the definition holds them (generated canonical text, or
 * an override byte for byte). The hub's local limits are checked again here, before any connection,
 * so a definition that did not come from `message()` cannot smuggle in a missing, oversized or
 * malformed document; a version below 1 is refused too. Nothing is reformatted.
 *
 * There are no event handlers in this slice, so `event_contracts` is empty.
 *
 * @throws InvalidContractError naming the type when a version or a schema breaks the hub's rules.
 */
export function declareContracts(handlers: readonly DeclaredHandler[]): Declared {
  const sorted = [...handlers].sort((left, right) => compare(left.request.type, right.request.type));
  const contracts: WireMessageContract[] = [];
  const messages: MessageContract[] = [];
  for (const handler of sorted) {
    const type = handler.request.type;
    checkDocument(type, 'payload', handler.request);
    checkDocument(type, 'response', handler.reply);
    const shared = handler.kind === 'query' && handler.shared;
    const schemaOverride = handler.request.schemaOverride || handler.reply.schemaOverride;
    contracts.push({
      type,
      kind: handler.kind === 'command' ? ContractKind.CONTRACT_KIND_COMMAND : ContractKind.CONTRACT_KIND_QUERY,
      shared,
      subscription: false,
      payloadVersion: handler.request.version,
      responseVersion: handler.reply.version,
      payloadSchema: new Uint8Array(handler.request.schemaBytes),
      responseSchema: new Uint8Array(handler.reply.schemaBytes),
      schemaOverride,
    });
    messages.push({
      type,
      kind: handler.kind,
      shared,
      subscription: false,
      payloadVersion: handler.request.version,
      responseVersion: handler.reply.version,
      payloadSchema: new Uint8Array(handler.request.schemaBytes),
      responseSchema: new Uint8Array(handler.reply.schemaBytes),
      schemaOverride,
    });
  }
  return {
    declared: { contracts, eventContracts: [] },
    view: { messages, events: [] },
  };
}

/** The hub's checks for one document, before any connection; the document is not reformatted. */
function checkDocument(type: string, role: 'payload' | 'response', definition: MessageDefinitionLike): void {
  if (!Number.isInteger(definition.version) || definition.version < 1 || definition.version > 0xffffffff) {
    throw new InvalidContractError(
      `The ${role} of '${type}' has version ${String(definition.version)}: a message version is a positive 32-bit integer`,
    );
  }
  if (!(definition.schemaBytes instanceof Uint8Array) || typeof definition.schema !== 'string') {
    throw new InvalidContractError(`The ${role} of '${type}' has no JSON Schema document`);
  }
  // The bytes are what the Register sends; the text is what is checked. A hand-built definition
  // must not carry one document as text and another on the wire.
  let sent: string;
  try {
    sent = new TextDecoder('utf-8', { fatal: true }).decode(definition.schemaBytes);
  } catch {
    throw new InvalidContractError(`The ${role} of '${type}' is not valid UTF-8`);
  }
  if (sent !== definition.schema) {
    throw new InvalidContractError(`The ${role} of '${type}' carries schema bytes that differ from its schema text`);
  }
  try {
    checkSchemaDocument(type, definition.schemaBytes, definition.schema);
  } catch (error) {
    throw new InvalidContractError(error instanceof Error ? error.message : String(error), { cause: error });
  }
}

function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}
