/**
 * The hub notices this instance received, for `conformance.View`.
 */

import type { Notice } from 'snodra-messaging';

/** How many hub notices `conformance.View` lists: the newest. */
export const MAX_NOTICES = 16;

/** One notice as `conformance.View` lists it. */
export interface NoticeView {
  readonly kind: string;
  readonly type: string;
  readonly payloadVersion: number;
  readonly responseVersion: number;
  readonly event: boolean;
  readonly message: string;
}

/** Keeps the newest hub notices; `keep` is the app's `onNotice` callback. */
export class Notices {
  private readonly received: Notice[] = [];

  readonly keep = (notice: Notice): void => {
    this.received.push(notice);
    if (this.received.length > MAX_NOTICES) {
      this.received.splice(0, this.received.length - MAX_NOTICES);
    }
  };

  /** The notices kept, oldest first, as `conformance.View` lists them. */
  view(): NoticeView[] {
    return this.received.map((n) => ({
      kind: n.kind,
      type: n.type,
      payloadVersion: n.payloadVersion,
      responseVersion: n.responseVersion,
      event: n.event,
      message: n.message,
    }));
  }
}
