import { InvalidContractError } from './errors.js';
import {
  ContractKind,
  type EventContract as WireEventContract,
  type MessageContract as WireMessageContract,
} from './hubpb/hub.js';
import type { MessageDefinitionLike } from './message.js';
import { SAGA_COMMAND_FAILED_TYPE } from './saga.js';
import { canonicalJson, checkSchemaDocument, generateSubscriptionSchema, type Json } from './schema.js';

const encoder = new TextEncoder();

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
  /** True when the type is in `Register.subscription_query_types`. */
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

/** The contract of one event type an app consumes, in a processor. */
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

/** @internal One registered event handler as the contract builder sees it. */
export interface DeclaredEvent {
  readonly definition: MessageDefinitionLike;
  /** Names the handler in the errors about its contract. */
  readonly label: string;
}

/** @internal One registered handler as the contract builder sees it. */
export interface DeclaredHandler {
  readonly kind: 'command' | 'query' | 'stream' | 'subscription';
  readonly shared: boolean;
  readonly request: MessageDefinitionLike;
  /** The reply, the stream item, or the subscription's initial type. */
  readonly reply: MessageDefinitionLike;
  /** The subscription's update type; absent for every other kind. */
  readonly update?: MessageDefinitionLike;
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
 * @internal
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
 * `event_contracts` carries one contract per event type the app consumes, sorted by type: the
 * version and the schema of the event type. Two handlers of one event type that disagree on the
 * version or on the schema are refused here, naming both.
 *
 * @throws InvalidContractError naming the type when a version or a schema breaks the hub's rules,
 * and naming both handlers when two of one event type disagree.
 */
export function declareContracts(handlers: readonly DeclaredHandler[], events: readonly DeclaredEvent[]): Declared {
  const sorted = [...handlers].sort((left, right) => compare(left.request.type, right.request.type));
  const contracts: WireMessageContract[] = [];
  const messages: MessageContract[] = [];
  for (const handler of sorted) {
    const type = handler.request.type;
    checkDocument(type, 'payload', handler.request);
    const response = responseDocument(handler);
    const kind = handler.kind === 'command' ? 'command' : 'query';
    const shared = kind === 'query' && handler.shared;
    const subscription = handler.kind === 'subscription';
    const schemaOverride = handler.request.schemaOverride || response.override;
    contracts.push({
      type,
      kind: kind === 'command' ? ContractKind.CONTRACT_KIND_COMMAND : ContractKind.CONTRACT_KIND_QUERY,
      shared,
      subscription,
      payloadVersion: handler.request.version,
      responseVersion: response.version,
      payloadSchema: new Uint8Array(handler.request.schemaBytes),
      responseSchema: new Uint8Array(response.schemaBytes),
      schemaOverride,
    });
    messages.push({
      type,
      kind,
      shared,
      subscription,
      payloadVersion: handler.request.version,
      responseVersion: response.version,
      payloadSchema: new Uint8Array(handler.request.schemaBytes),
      responseSchema: new Uint8Array(response.schemaBytes),
      schemaOverride,
    });
  }
  const eventContracts = declareEvents(events);
  return {
    declared: { contracts, eventContracts: eventContracts.wire },
    view: { messages, events: eventContracts.view },
  };
}

/** The event contracts, one per consumed type, sorted by type. */
function declareEvents(events: readonly DeclaredEvent[]): {
  readonly wire: WireEventContract[];
  readonly view: EventContract[];
} {
  const byType = new Map<string, DeclaredEvent[]>();
  for (const event of events) {
    const type = event.definition.type;
    if (type === SAGA_COMMAND_FAILED_TYPE) continue; // This notice is delivered locally, never under a wire contract.
    const group = byType.get(type);
    if (group === undefined) {
      byType.set(type, [event]);
    } else {
      group.push(event);
    }
  }
  const wire: WireEventContract[] = [];
  const view: EventContract[] = [];
  for (const type of [...byType.keys()].sort(compare)) {
    const group = byType.get(type) as DeclaredEvent[];
    const first = group[0] as DeclaredEvent;
    checkDocument(type, 'payload', first.definition);
    let schemaOverride = first.definition.schemaOverride;
    for (const other of group.slice(1)) {
      checkDocument(type, 'payload', other.definition);
      if (other.definition.version !== first.definition.version) {
        throw new InvalidContractError(
          `The event type '${type}' is handled by ${first.label} (version ${first.definition.version}) and ${other.label} (version ${other.definition.version}) with different versions: every handler of one event type must declare the same version and schema`,
        );
      }
      if (!sameSchema(first.definition.schema, other.definition.schema)) {
        throw new InvalidContractError(
          `The event type '${type}' is handled by ${first.label} (version ${first.definition.version}) and ${other.label} (version ${other.definition.version}) with different schemas: every handler of one event type must declare the same version and schema`,
        );
      }
      schemaOverride = schemaOverride || other.definition.schemaOverride;
    }
    const contract: EventContract = {
      type,
      version: first.definition.version,
      schema: new Uint8Array(first.definition.schemaBytes),
      schemaOverride,
    };
    wire.push({
      type,
      payloadVersion: contract.version,
      payloadSchema: new Uint8Array(first.definition.schemaBytes),
      schemaOverride,
    });
    view.push(contract);
  }
  return { wire, view };
}

/** Two documents as the hub compares them: by their canonical form. */
function sameSchema(left: string, right: string): boolean {
  if (left === right) {
    return true;
  }
  try {
    return canonicalJson(JSON.parse(left) as Json) === canonicalJson(JSON.parse(right) as Json);
  } catch {
    return false;
  }
}

/** One document as the contract checks it: its version, its text and its wire bytes. */
interface DocumentLike {
  readonly version: number;
  readonly schema: string;
  readonly schemaBytes: Uint8Array;
}

/** The response a contract carries: the reply/item document, or the subscription's pair. */
function responseDocument(handler: DeclaredHandler): {
  readonly version: number;
  readonly schemaBytes: Uint8Array;
  readonly override: boolean;
} {
  const type = handler.request.type;
  const own = handler.request.responseSchemaBytes;
  const ownText = handler.request.responseSchema;
  if (own !== undefined && ownText === undefined) {
    throw new InvalidContractError(`The response of '${type}' carries schema bytes but no schema text`);
  }
  if (handler.kind !== 'subscription') {
    if (own !== undefined && ownText !== undefined) {
      if (handler.reply.schemaOverride) {
        throw new InvalidContractError(
          `The reply of '${type}' carries its own checked-in schema, so the response override on '${type}' is refused: give one of them`,
        );
      }
      const document = { version: handler.reply.version, schema: ownText, schemaBytes: own };
      checkDocument(type, 'response', document);
      return { version: handler.reply.version, schemaBytes: own, override: true };
    }
    checkDocument(type, 'response', handler.reply);
    return {
      version: handler.reply.version,
      schemaBytes: handler.reply.schemaBytes,
      override: handler.reply.schemaOverride,
    };
  }
  const update = handler.update;
  if (update === undefined) {
    throw new InvalidContractError(`The subscription '${type}' declares no update type`);
  }
  if (handler.reply.schemaOverride || update.schemaOverride) {
    throw new InvalidContractError(
      `The subscription '${type}' declares a checked-in schema for its initial or update type: its response is the pair titled '${type}.Response', which neither type can override`,
    );
  }
  if (!Number.isInteger(handler.reply.version) || handler.reply.version < 1 || handler.reply.version > 0xffffffff) {
    throw new InvalidContractError(
      `The initial type of '${type}' has version ${String(handler.reply.version)}: a message version is a positive 32-bit integer`,
    );
  }
  if (own !== undefined && ownText !== undefined) {
    const document = { version: handler.reply.version, schema: ownText, schemaBytes: own };
    checkDocument(type, 'response', document);
    return { version: handler.reply.version, schemaBytes: own, override: true };
  }
  try {
    const schema = generateSubscriptionSchema(handler.reply.shape, update.shape, `${type}.Response`);
    return { version: handler.reply.version, schemaBytes: encoder.encode(schema), override: false };
  } catch (error) {
    throw new InvalidContractError(
      `The response of the subscription '${type}' cannot be described: ${error instanceof Error ? error.message : String(error)}`,
      { cause: error },
    );
  }
}

/** The hub's checks for one document, before any connection; the document is not reformatted. */
function checkDocument(type: string, role: 'payload' | 'response', definition: DocumentLike): void {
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
