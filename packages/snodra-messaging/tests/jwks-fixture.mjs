import { generateKeyPairSync, sign as signBytes } from 'node:crypto';

/**
 * A local JWKS and its signing keys for the tests: a real 2048-bit RSA pair generated once per
 * process, the public half as a JWKS document, and tokens signed with the private half. Nothing
 * here touches the network; the verifier's HTTP seam answers from the document a test holds.
 */

let pair;
let otherPair;

function keys() {
  pair ??= generateKeyPairSync('rsa', { modulusLength: 2048 });
  return pair;
}

function otherKeys() {
  otherPair ??= generateKeyPairSync('rsa', { modulusLength: 2048 });
  return otherPair;
}

/** The public key of the fixture, as a JWK of `kid`. */
export function publicJwk(kid = 'key-1') {
  const jwk = keys().publicKey.export({ format: 'jwk' });
  return { ...jwk, kid, use: 'sig', alg: 'RS256' };
}

/** A JWKS document holding one key per id (the fixture key's public half). */
export function jwksDocument(kids = ['key-1']) {
  return { keys: kids.map((kid) => publicJwk(kid)) };
}

function encode(value) {
  return Buffer.from(JSON.stringify(value)).toString('base64url');
}

function signWith(privateKey, claims, { kid = 'key-1', header } = {}) {
  const head = header ?? { alg: 'RS256', typ: 'JWT', kid };
  const input = `${encode(head)}.${encode(claims)}`;
  const signature = signBytes('RSA-SHA256', Buffer.from(input), privateKey).toString('base64url');
  return `${input}.${signature}`;
}

/** A token the fixture key signed. */
export function signToken(claims, options = {}) {
  return signWith(keys().privateKey, claims, options);
}

/** A token signed by another key: same `kid`, so the signature is what fails. */
export function signWithOtherKey(claims, options = {}) {
  return signWith(otherKeys().privateKey, claims, options);
}

/** A claims object valid at `at` (epoch milliseconds) for the given issuer. */
export function claimsAt(at, issuer = 'https://issuer.test/', overrides = {}) {
  return {
    sub: 'u-1',
    iss: issuer,
    exp: Math.floor(at / 1000) + 3600,
    ...overrides,
  };
}

/**
 * The verifier's HTTP seam over a document a test holds: every call is counted, and `document`
 * can be replaced to model a key rotation.
 */
export function jwksEndpoint(document = jwksDocument()) {
  let current = document;
  let fetches = 0;
  return {
    http: async () => {
      fetches += 1;
      return { ok: true, status: 200, text: async () => JSON.stringify(current) };
    },
    get fetches() {
      return fetches;
    },
    get document() {
      return current;
    },
    set document(value) {
      current = value;
    },
  };
}
