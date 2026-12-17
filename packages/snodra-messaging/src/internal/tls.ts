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
   * Reads the pair again and reports whether the files now hold another certificate than the one
   * last read: the app then rolls its live streams over, so a renewed pair is presented before the
   * old one's `notAfter` (`L1-MTLS`). A pair caught half way keeps the last good one and reports
   * false.
   */
  renewed(): boolean;
  /** How many renewed client certificates were presented since the app was built. */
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
function readClientCertificate(
  certPath: string,
  keyPath: string,
  service: string,
  now: number,
): { readonly certPem: Buffer; readonly keyPem: Buffer; readonly info: ClientCertificateInfo } {
  const certPem = readPem(certPath, 'client certificate file (clientCert, SNODRA_SERVER_TLS_CLIENT_CERT_FILE)');
  const keyPem = readPem(keyPath, 'client key file (clientKey, SNODRA_SERVER_TLS_CLIENT_KEY_FILE)');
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

  renewed(): boolean {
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
  private current:
    | { readonly certPem: Buffer; readonly keyPem: Buffer; readonly info: ClientCertificateInfo }
    | undefined;
  private presented = false;
  private rotationCount = 0;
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
      this.current = readClientCertificate(this.certPath, this.keyPath, this.service, now());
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
    const read = this.readNow();
    if (read !== undefined) {
      if (this.presented && read.info.fingerprint !== this.current?.info.fingerprint) {
        this.rotationCount += 1;
        this.onRotated?.();
      }
      this.current = read;
      this.presented = true;
    }
    return this.seams.createSsl(this.ca ?? null, this.current?.keyPem ?? null, this.current?.certPem ?? null);
  }

  channelOptions(): Partial<ClientOptions> | undefined {
    return this.serverName === undefined ? undefined : { 'grpc.ssl_target_name_override': this.serverName };
  }

  certificate(): ClientCertificateInfo | undefined {
    return this.current?.info;
  }

  renewed(): boolean {
    const read = this.readNow();
    if (read === undefined) {
      return false;
    }
    const previous = this.current;
    this.current = read;
    if (!this.presented) {
      // The first connection has not presented a pair yet: this is not a rotation.
      return false;
    }
    if (previous !== undefined && read.info.fingerprint === previous.info.fingerprint) {
      return false;
    }
    this.rotationCount += 1;
    this.onRotated?.();
    return true;
  }

  rotations(): number {
    return this.rotationCount;
  }

  /** The pair the files hold now, or undefined while they cannot be used (the last good stays). */
  private readNow(): ReturnType<typeof readClientCertificate> | undefined {
    if (this.certPath === undefined || this.keyPath === undefined) {
      return undefined;
    }
    try {
      return readClientCertificate(this.certPath, this.keyPath, this.service, this.now());
    } catch {
      // A rotation caught half way, a file being replaced, or a pair that has expired: keep what
      // the last connection presented; the hub closes an expired session at notAfter.
      return undefined;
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
