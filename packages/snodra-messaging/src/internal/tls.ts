import { createPrivateKey, createPublicKey, X509Certificate } from 'node:crypto';
import { readFileSync } from 'node:fs';
import type { ChannelCredentials, ClientOptions } from '@grpc/grpc-js';
import { credentials as grpcCredentials } from '@grpc/grpc-js';
import { ConfigurationError } from '../errors.js';
import type { ResolvedSettings } from '../settings.js';

/**
 * The TLS settings of the hub connection: `SNODRA_SERVER_TLS_ENABLED` with a CA file and a server name, and
 * a client certificate pair for mutual TLS. Plain text is the default; a client certificate implies
 * TLS, and it is the instance's credential (no token is sent beside it).
 *
 * The CA and the client certificate pair are read at every connection, so a renewed CA or pair is
 * presented at the next one, as the reference libraries do (Kotlin `HubChannels.kt`, Go `tls.go`,
 * Rust `hub/tls.rs`, Python `_tls.py`); a file that cannot be used keeps the last good one. The
 * files are checked when the app is built too, so a configured secret that is not there is a
 * deployment error before any dial.
 */

/** How often the client certificate files are read while the app runs (3 s). */
export const CERTIFICATE_CHECK_INTERVAL_MS = 3_000;

/** What `authStatus()` reports of the client certificate the hub was told. */
export interface ClientCertificateInfo {
  /** The first 8 hex characters of the SHA-256 of the leaf certificate, what the hub logs too. */
  readonly fingerprint: string;
  /** The leaf's notAfter, epoch milliseconds. */
  readonly notAfter: number;
  /** The leaf's notBefore, epoch milliseconds. */
  readonly notBefore: number;
  /** The service the certificate names (`snodra://service/<name>`). */
  readonly service: string;
}

/** The gRPC credential constructors, a seam a test spies on; the production ones are `@grpc/grpc-js`'s. */
export interface TlsSeams {
  readonly createSsl: (
    rootCerts: Buffer | null,
    privateKey: Buffer | null,
    certChain: Buffer | null,
  ) => ChannelCredentials;
  readonly createInsecure: () => ChannelCredentials;
}

const GRPC_SEAMS: TlsSeams = {
  createSsl: (rootCerts, privateKey, certChain) => grpcCredentials.createSsl(rootCerts, privateKey, certChain),
  createInsecure: () => grpcCredentials.createInsecure(),
};

/** The channel credentials and options of one connection, and the client certificate state. */
export interface HubTransport {
  /** The gRPC channel credentials for a new connection; a client certificate is read again here. */
  channelCredentials(): ChannelCredentials;
  /** The gRPC channel options, or undefined when there are none (a server-name override). */
  channelOptions(): Partial<ClientOptions> | undefined;
  /** The client certificate last read (the files' at build before the first connection). */
  certificate(): ClientCertificateInfo | undefined;
   /**
   * Reads the files again: a changed pair that is valid (same checks, already valid and not
   * expired) becomes the current pair, counts a rotation and returns true; one that is not valid
   * is kept out (the last good pair stays) and returns false (`L1-MTLS`).
   */
  refresh(): boolean;
  /** Reads the pair again; true when a new valid pair was adopted. Kept for the released surface. */
  renewed(): boolean;
  /** The generation of the current pair: 0 at build, one more per adopted pair. */
  generation(): number;
  /** True when the current pair has expired now: a connection never presents it. */
  expired(): boolean;
  /** How many renewed client certificates were adopted since the app was built. */
  rotations(): number;
}

const SERVICE_SAN_PREFIX = 'snodra://service/';

/** The CA file's certificates; a file that holds none is a configuration error naming the setting. */
function readCa(path: string): Buffer {
  const pem = readPem(path, 'CA file (tlsCa, SNODRA_SERVER_TLS_CA_FILE)');
  if (!hasPem(pem, (type) => type === 'CERTIFICATE')) {
    throw new ConfigurationError(`the CA file (tlsCa, SNODRA_SERVER_TLS_CA_FILE) ${path} holds no PEM certificate`);
  }
  return pem;
}

/** The PEM file's bytes; a file that cannot be read names itself and never its content. */
function readPem(path: string, what: string): Buffer {
  try {
    return readFileSync(path);
  } catch (error) {
    throw new ConfigurationError(
      `the ${what} ${path} cannot be read: ${(error as NodeJS.ErrnoException).code ?? 'error'}`,
      { cause: error },
    );
  }
}

/** True when the PEM data holds a block whose type the predicate accepts. */
function hasPem(data: Buffer, wanted: (type: string) => boolean): boolean {
  const text = data.toString('utf8');
  const blocks = text.matchAll(/-----BEGIN ([^-]+)-----/g);
  for (const block of blocks) {
    if (wanted(block[1] as string)) {
      return true;
    }
  }
  return false;
}

/**
 * Reads and checks one client certificate pair for `service`: both files parse, the key is the
 * leaf's, the leaf names exactly one `snodra://service/<service>` URI SAN, and it is valid now. A
 * problem is a `ConfigurationError` naming the file, never the key.
 */
interface ClientCertificatePair {
  readonly certPem: Buffer;
  readonly keyPem: Buffer;
  readonly info: ClientCertificateInfo;
}

function readPairFiles(certPath: string, keyPath: string): { readonly certPem: Buffer; readonly keyPem: Buffer } {
  return {
    certPem: readPem(certPath, 'client certificate file (clientCert, SNODRA_SERVER_TLS_CLIENT_CERT_FILE)'),
    keyPem: readPem(keyPath, 'client key file (clientKey, SNODRA_SERVER_TLS_CLIENT_KEY_FILE)'),
  };
}

function checkClientCertificate(
  certPem: Buffer,
  keyPem: Buffer,
  certPath: string,
  keyPath: string,
  service: string,
  now: number,
): ClientCertificatePair {
  if (!hasPem(certPem, (type) => type === 'CERTIFICATE')) {
    throw new ConfigurationError(
      `the client certificate file (clientCert, SNODRA_SERVER_TLS_CLIENT_CERT_FILE) ${certPath} holds no PEM certificate`,
    );
  }
  if (!hasPem(keyPem, (type) => type.endsWith('PRIVATE KEY'))) {
    throw new ConfigurationError(
      `the client key file (clientKey, SNODRA_SERVER_TLS_CLIENT_KEY_FILE) ${keyPath} holds no PEM private key`,
    );
  }
  let leaf: X509Certificate;
  try {
    leaf = new X509Certificate(certPem);
  } catch (error) {
    throw new ConfigurationError(
      `the client certificate file (clientCert, SNODRA_SERVER_TLS_CLIENT_CERT_FILE) ${certPath} cannot be parsed`,
      { cause: error },
    );
  }
  // The key must be the leaf's: derive its public key and compare it with the certificate's.
  try {
    const fromKey = createPublicKey(createPrivateKey(keyPem)).export({ type: 'spki', format: 'der' });
    const fromCert = leaf.publicKey.export({ type: 'spki', format: 'der' });
    if (!fromKey.equals(fromCert)) {
      throw new ConfigurationError(
        `the client key (clientKey, SNODRA_SERVER_TLS_CLIENT_KEY_FILE) ${keyPath} does not match the first certificate in ${certPath} (the leaf goes first)`,
      );
    }
  } catch (error) {
    if (error instanceof ConfigurationError) {
      throw error;
    }
    throw new ConfigurationError(
      `the client key file (clientKey, SNODRA_SERVER_TLS_CLIENT_KEY_FILE) ${keyPath} cannot be used: it must be a PEM private key`,
      { cause: error },
    );
  }
  const named = [...(leaf.subjectAltName ?? '').matchAll(/URI:snodra:\/\/service\/([^,\s]+)/g)].map(
    (match) => match[1] as string,
  );
  if (named.length === 0) {
    throw new ConfigurationError(
      `the client certificate ${certPath} carries no ${SERVICE_SAN_PREFIX}<name> URI SAN, so the hub cannot tell which service it is`,
    );
  }
  if (named.length > 1) {
    throw new ConfigurationError(
      `the client certificate ${certPath} carries more than one ${SERVICE_SAN_PREFIX}<name> URI SAN; the hub refuses it`,
    );
  }
  if (named[0] !== service) {
    throw new ConfigurationError(
      `the client certificate ${certPath} names service '${named[0]}', but this service is '${service}': the hub requires the same name`,
    );
  }
  const notBefore = leaf.validFromDate.getTime();
  const notAfter = leaf.validToDate.getTime();
  if (now < notBefore) {
    throw new ConfigurationError(
      `the client certificate ${certPath} is not valid before ${leaf.validFromDate.toISOString()}`,
    );
  }
  if (now >= notAfter) {
    throw new ConfigurationError(
      `the client certificate ${certPath} expired at ${leaf.validToDate.toISOString()}: renew the files`,
    );
  }
  return {
    certPem,
    keyPem,
    info: {
      fingerprint: leaf.fingerprint256.replaceAll(':', '').toLowerCase().slice(0, 8),
      notAfter,
      notBefore,
      service,
    },
  };
}

class InsecureTransport implements HubTransport {
  private readonly seams: TlsSeams;

  constructor(seams: TlsSeams) {
    this.seams = seams;
  }

  channelCredentials(): ChannelCredentials {
    return this.seams.createInsecure();
  }

  channelOptions(): undefined {
    return undefined;
  }

  certificate(): undefined {
    return undefined;
  }

  refresh(): boolean {
    return false;
  }

  renewed(): boolean {
    return false;
  }

  generation(): number {
    return 0;
  }

  expired(): boolean {
    return false;
  }

  rotations(): number {
    return 0;
  }
}

class TlsTransport implements HubTransport {
  private readonly caPath: string | undefined;
  private readonly seams: TlsSeams;
  private ca: Buffer | undefined;
  private readonly certPath: string | undefined;
  private readonly keyPath: string | undefined;
  private readonly service: string;
  private readonly serverName: string | undefined;
  private readonly now: () => number;
  private current: ClientCertificatePair | undefined;
  private currentRaw: { readonly cert: Buffer; readonly key: Buffer } | undefined;
  private generationCount = 0;
  private rotationCount = 0;
  private lastProblem: string | undefined;
  private warnedFor: string | undefined;
  private readonly onRotated: (() => void) | undefined;

  constructor(settings: ResolvedSettings, now: () => number, seams: TlsSeams, onRotated?: () => void) {
    this.now = now;
    this.seams = seams;
    this.onRotated = onRotated;
    this.service = settings.serviceName;
    this.serverName = settings.tlsServerName;
    this.caPath = settings.tlsCa;
    this.certPath = settings.clientCert;
    this.keyPath = settings.clientKey;
    if (this.caPath !== undefined) {
      this.ca = readCa(this.caPath);
    }
    if (this.certPath !== undefined && this.keyPath !== undefined) {
      // A configured pair that cannot be used is a deployment error, better at startup than as a
      // stream of refused handshakes.
      const files = readPairFiles(this.certPath, this.keyPath);
      this.current = checkClientCertificate(
        files.certPem,
        files.keyPem,
        this.certPath,
        this.keyPath,
        this.service,
        now(),
      );
      this.currentRaw = { cert: files.certPem, key: files.keyPem };
      this.warnIfNearEnd();
    }
  }

  channelCredentials(): ChannelCredentials {
    // The CA is read again for this connection; a file caught half way keeps the last good one.
    if (this.caPath !== undefined) {
      try {
        this.ca = readCa(this.caPath);
      } catch {
        // Keep the last good CA; the next connection looks again.
      }
    }
    if (this.certPath === undefined || this.keyPath === undefined) {
      return this.seams.createSsl(this.ca ?? null, null, null);
    }
    this.refresh();
    if (this.current !== undefined && this.expired()) {
      throw new Error(
        `the client certificate ${this.current.info.fingerprint} of ${this.service} expired at ${new Date(this.current.info.notAfter).toISOString()}: renew the files`,
      );
    }
    return this.seams.createSsl(
      this.ca ?? null,
      this.current?.keyPem ?? null,
      this.current?.certPem ?? null,
    );
  }

  channelOptions(): Partial<ClientOptions> | undefined {
    return this.serverName === undefined ? undefined : { 'grpc.ssl_target_name_override': this.serverName };
  }

  certificate(): ClientCertificateInfo | undefined {
    return this.current?.info;
  }

  generation(): number {
    return this.generationCount;
  }

  expired(): boolean {
    return this.current !== undefined && this.current.info.notAfter <= this.now();
  }

  refresh(): boolean {
    if (this.certPath === undefined || this.keyPath === undefined || this.current === undefined) {
      return false;
    }
    let adopted = false;
    try {
      const files = readPairFiles(this.certPath, this.keyPath);
      if (
        this.currentRaw === undefined ||
        !files.certPem.equals(this.currentRaw.cert) ||
        !files.keyPem.equals(this.currentRaw.key)
      ) {
        const candidate = checkClientCertificate(
          files.certPem,
          files.keyPem,
          this.certPath,
          this.keyPath,
          this.service,
          this.now(),
        );
        this.current = candidate;
        this.currentRaw = { cert: files.certPem, key: files.keyPem };
        this.generationCount += 1;
        this.rotationCount += 1;
        adopted = true;
        this.lastProblem = undefined;
        try {
          this.onRotated?.();
        } catch {
          // A telemetry hook must not break the certificate check.
        }
      } else {
        // The files hold the pair already adopted: a problem seen before is no longer present.
        this.lastProblem = undefined;
      }
    } catch (error) {
      const problem = error instanceof Error ? error.message : String(error);
      if (problem !== this.lastProblem) {
        this.lastProblem = problem;
        console.error(
          `the hub client certificate files cannot be used, keeping certificate ${this.current.info.fingerprint}: ${problem}`,
        );
      }
    }
    this.warnIfNearEnd();
    return adopted;
  }

  renewed(): boolean {
    return this.refresh();
  }

  rotations(): number {
    return this.rotationCount;
  }

  /** Warns once per certificate when less than a tenth of its lifetime (at most 24 hours) is left. */
  private warnIfNearEnd(): void {
    const current = this.current;
    if (current === undefined) {
      return;
    }
    const now = this.now();
    const left = current.info.notAfter - now;
    if (left <= 0 || this.warnedFor === current.info.fingerprint) {
      return;
    }
    const lifetime = current.info.notAfter - current.info.notBefore;
    const threshold = Math.min(lifetime / 10, 24 * 60 * 60 * 1000);
    if (left < threshold) {
      this.warnedFor = current.info.fingerprint;
      process.emitWarning(
        `the client certificate ${current.info.fingerprint} of ${current.info.service} expires at ${new Date(current.info.notAfter).toISOString()} and no renewed pair is in the files; the hub closes the session then`,
        { code: 'SNODRA_TLS' },
      );
    }
  }
}

/**
 * The transport of the app: plain text unless TLS is configured, with the CA and the client
 * certificate read per connection. `seams` lets a test assert what `createSsl` receives;
 * `onRotated` hears every renewed client certificate presented after another one
 * (`Telemetry.certificateRotated`).
 */
export function buildHubTransport(
  settings: ResolvedSettings,
  now: () => number,
  seams: TlsSeams | undefined = GRPC_SEAMS,
  onRotated?: () => void,
): HubTransport {
  return settings.tls
    ? new TlsTransport(settings, now, seams ?? GRPC_SEAMS, onRotated)
    : new InsecureTransport(seams ?? GRPC_SEAMS);
}
