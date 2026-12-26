/**
 * Hub notices (`ServerMessage.notice`): a hub with the snodra-catalog add-on tells the instance
 * something about a contract it uses (deprecated, incompatible with its type's compatibility
 * policy). Informational: the instance logs it, counts it and keeps working (see
 * `AppOptions.onNotice`).
 */

/**
 * What a hub notice is about (`Notice.kind`): `deprecated` (a contract this instance sends, serves
 * or consumes is deprecated), `incompatible` (a contract this instance registered breaks its type's
 * compatibility policy), or `unknown` (a kind this library does not know, from a later hub, or
 * none). A later release may name a kind a later hub adds; until then it is `unknown`.
 */
export type NoticeKind = 'deprecated' | 'incompatible' | 'unknown';

/** What a hub told this instance about a contract it uses (see `AppOptions.onNotice`). */
export interface Notice {
  readonly kind: NoticeKind;
  /** The contract's message type. */
  readonly type: string;
  readonly payloadVersion: number;
  /** 0 for an event contract. */
  readonly responseVersion: number;
  /** True for an event contract. */
  readonly event: boolean;
  /** The hub's human-readable text. */
  readonly message: string;
  /** When the contract is retired; null without a retirement date. */
  readonly retireAt: Date | null;
  /**
   * The hub that sent it: its `RegisterAck.hub_id`, or its address (`host:port`) before the
   * stream's `RegisterAck`.
   */
  readonly hubId: string;
}
