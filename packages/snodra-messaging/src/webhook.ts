import { createHmac, timingSafeEqual } from 'node:crypto';
import { InvalidRequestError } from './errors.js';

export const WEBHOOK_SECRET_HEADER = 'X-Snodra-Webhook-Secret';
export const WEBHOOK_SIGNATURE_HEADER = 'X-Snodra-Signature';

export type WebhookHeaders = Headers | Readonly<Record<string, string | readonly string[] | undefined>>;

/** The lower-case HMAC-SHA256 hex of the raw request body. */
export function webhookHmacHex(secret: string, body: Uint8Array): string {
  if (secret === '') throw new InvalidRequestError('a webhook secret must not be empty');
  return createHmac('sha256', secret).update(body).digest('hex');
}

/** Verifies either credential against the configured secrets using the raw, unparsed request body. */
export function verifyWebhook(
  secret: string,
  previousSecret: string | undefined,
  headers: WebhookHeaders,
  body: Uint8Array,
): boolean {
  const shared = header(headers, WEBHOOK_SECRET_HEADER);
  const signature = header(headers, WEBHOOK_SIGNATURE_HEADER)
    ?.replace(/^sha256=/i, '')
    .toLowerCase();
  const givenSecret = shared ? Buffer.from(shared) : undefined;
  const givenSignature = signature ? Buffer.from(signature) : undefined;
  let verified = false;
  for (const key of [secret, previousSecret]) {
    if (key === undefined || key === '') continue;
    // A match must not short-circuit comparisons against the other configured secret.
    if (givenSecret !== undefined && equal(Buffer.from(key), givenSecret)) verified = true;
    if (givenSignature !== undefined && equal(Buffer.from(webhookHmacHex(key, body)), givenSignature)) verified = true;
  }
  return verified;
}

function header(headers: WebhookHeaders, name: string): string | undefined {
  if (headers instanceof Headers) return headers.get(name) ?? undefined;
  const lower = name.toLowerCase();
  for (const [key, value] of Object.entries(headers)) {
    if (key.toLowerCase() === lower) return typeof value === 'string' ? value : value?.[0];
  }
  return undefined;
}

function equal(expected: Buffer, given: Buffer): boolean {
  return expected.length === given.length && timingSafeEqual(expected, given);
}
