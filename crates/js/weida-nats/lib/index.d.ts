// Types of weida-nats (lib/index.js; docs/libraries/nats-js.md).
import type { KeyObject, X509Certificate } from "node:crypto";

/** Bytes: a Uint8Array (a Buffer is one), another ArrayBuffer view or an
 * ArrayBuffer. A string is refused. */
export type Bytes = Uint8Array | ArrayBufferView | ArrayBuffer;

/** A subject, reply subject or queue group: text, or its octets (the ABI
 * takes UTF-8 only). */
export type Subject = string | Bytes;

/** An integer a C `uint64_t` holds: a number up to Number.MAX_SAFE_INTEGER,
 * or a BigInt. */
export type Count = number | bigint;

/** A header block: `[name, value]` pairs (repeats and order kept), a Map or
 * an object. */
export type Headers =
  | Iterable<readonly [string, string]>
  | ReadonlyMap<string, string>
  | { readonly [name: string]: string };

export interface Signal {
  signal?: AbortSignal;
}

/** What failed, as the Python package names its exception class. */
export type NatsErrorKind =
  | "Io"
  | "Runtime"
  | "Decode"
  | "Encode"
  | "Protocol"
  | "Server"
  | "AuthenticationRequired"
  | "NonceMissing"
  | "Signature"
  | "TlsRequired"
  | "TlsUnsupported"
  | "Tls"
  | "PayloadTooLarge"
  | "ControlLineTooLong"
  | "HeadersUnsupported"
  | "NoResponders"
  | "RequestTimeout"
  | "StaleConnection"
  | "HandshakeTimeout"
  | "WriteTimeout"
  | "ConnectionGone"
  | "TooManySubscriptions"
  | "TooManyPendingRequests"
  | "InvalidSubject"
  | "Configuration"
  | "InvalidArgument"
  | "Closed"
  | "Panic"
  | "Interrupted"
  | "NatsError";

/** Every failure of libweida_nats. */
export class NatsError extends Error {
  readonly name: "NatsError";
  /** The R9 constant name, e.g. "WEIDA_NATS_ENO_RESPONDERS"; null for a
   * code this package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  kind: NatsErrorKind;
  /** The rule or step that failed, where the library names one. */
  condition: string | null;
  /** The bound that was exceeded, where there is one. */
  max: number | bigint | null;
  /** The raw OS error of an "Io" failure. */
  osCode: number | null;
  /** For a failed connect with a signer: what the signer threw, or the
   * TypeError of an answer of another shape. */
  cause?: unknown;
}

/** Every constant of weida_nats.h by name, frozen. */
export const CONSTANTS: Readonly<Record<string, number>>;
/** 503, the status of the fast no-responder answer. */
export const NO_RESPONDERS: number;
/** 4222. */
export const DEFAULT_PORT: number;
/** "_INBOX.", unless the `inboxPrefix` option says otherwise. */
export const INBOX_PREFIX: string;

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;

/** One delivered message, frozen. */
export class Message {
  private constructor();
  /** The literal subject it was published on, as octets. */
  readonly subject: Uint8Array;
  /** `subject` as text, null where it is not UTF-8. */
  readonly subjectStr: string | null;
  readonly sid: number | bigint;
  readonly replyTo: Uint8Array | null;
  readonly payload: Uint8Array;
  /** The header block, null for a message that arrived as MSG. */
  readonly headers: ReadonlyArray<readonly [string, string]> | null;
  /** The `NATS/1.0` status, null for none. */
  readonly status: number | null;
  readonly isNoResponders: boolean;
}

/** The server's INFO, a frozen snapshot. */
export class RemoteInfo {
  private constructor();
  readonly serverId: string | null;
  readonly serverName: string | null;
  readonly version: string | null;
  readonly proto: number | bigint;
  readonly host: string | null;
  readonly port: number | bigint | null;
  readonly maxPayload: number | bigint;
  readonly headers: boolean;
  readonly authRequired: boolean;
  readonly tlsRequired: boolean;
  readonly tlsAvailable: boolean;
  readonly tlsVerify: boolean;
  readonly nonce: string | null;
  readonly connectUrls: readonly string[];
  readonly lameDuck: boolean;
}

/** Where a connection is, frozen. */
export class State {
  private constructor();
  readonly name: "connected" | "closed" | "failed";
  /** The reason of a failed connection, else null. */
  readonly why: string | null;
  readonly isUsable: boolean;
}

export type RefusalKindName = "permissionViolation" | "invalidSubject" | "subscriptionLimit" | "unknown";

export const RefusalKind: Readonly<{
  PERMISSION_VIOLATION: "permissionViolation";
  INVALID_SUBJECT: "invalidSubject";
  SUBSCRIPTION_LIMIT: "subscriptionLimit";
  UNKNOWN: "unknown";
  /** The kind of a WEIDA_NATS_REFUSAL_* constant, UNKNOWN for another. */
  of(code: number): RefusalKindName;
}>;

/** An -ERR that leaves the connection alone, frozen. */
export class Refusal {
  private constructor();
  readonly kind: RefusalKindName;
  readonly subject: string | null;
  readonly reason: string;
}

/** A trust anchor: PEM bytes, an X509Certificate, or the path of a PEM file
 * (a string or a file: URL). */
export type Anchor = Uint8Array | X509Certificate | string | URL;

export interface TlsConfigOptions {
  ca?: Anchor | Anchor[] | null;
  identity?: {
    cert: Uint8Array | X509Certificate | X509Certificate[];
    key: Uint8Array | KeyObject;
  } | null;
  serverName?: string | null;
  verify?: boolean;
}

/** The client side of TLS for a connection, frozen. */
export class TlsConfig {
  constructor(options?: TlsConfigOptions);
  readonly ca: readonly Anchor[];
  readonly identity: {
    readonly cert: Uint8Array | X509Certificate | X509Certificate[];
    readonly key: Uint8Array | KeyObject;
  } | null;
  readonly serverName: string | null;
  readonly verify: boolean;
}

/** What a signer answers: the base64url signature, or a
 * `[signature, publicKey]` pair (an NKey needs the pair). */
export type SignerAnswer = string | readonly [string, string];
/** Called with the server's nonce, unchanged; may return a promise. */
export type Signer = (nonce: Uint8Array) => SignerAnswer | Promise<SignerAnswer>;

/** Every CONNECT field and bound; null or absent is the library's
 * default. */
export interface ConnectionOptions {
  name?: string | null;
  verbose?: boolean;
  pedantic?: boolean;
  headers?: boolean;
  noResponders?: boolean;
  /** null sends nothing. */
  echo?: boolean | null;
  requireTls?: boolean;
  tlsServerName?: string | null;
  pingIntervalMs?: number;
  maxPingsOut?: Count;
  inboxPrefix?: string;
  maxSubscriptions?: Count;
  maxPendingRequests?: Count;
  subscriptionQueue?: Count;
  maxQueuedBytes?: Count;
  outgoingQueue?: Count;
  refusalQueue?: Count;
  maxConnectUrls?: Count;
  maxHeaderEntries?: Count;
  maxControlLine?: Count;
  maxInboundControlLine?: Count;
  maxInfoLine?: Count;
  maxInboundPayload?: Count;
  handshakeTimeoutMs?: number;
  writeTimeoutMs?: number;
  maxResolvedAddresses?: Count;
  token?: string;
  user?: string;
  password?: string;
  jwt?: string;
  /** Signs the nonce for a `jwt` credential. */
  signer?: Signer;
  /** The NKey form: always signs. */
  nkeySigner?: Signer;
  tls?: TlsConfig | null;
  signal?: AbortSignal;
}

export interface ConnectOptions extends ConnectionOptions {
  /** The reactor's threads, 1 by default. */
  workerThreads?: Count;
}

export function connect(host: string, port: number, options?: ConnectOptions): Promise<Connection>;

export interface PublishWithOptions extends Signal {
  replyTo?: Subject | null;
  headers?: Headers | null;
  payload?: Bytes | null;
}

/** One connection to one server. */
export class Connection {
  private constructor();
  /** Always rejects with kind "Runtime". */
  static connectCurrent(host?: string, port?: number, options?: ConnectionOptions): Promise<never>;
  static connectSharing(other: Connection, host: string, port: number, options?: ConnectionOptions): Promise<Connection>;
  info(): RemoteInfo;
  maxPayload(): number | bigint;
  headersSupported(): boolean;
  isLameDuck(): boolean;
  state(): State;
  refusals(): Refusals;
  publish(subject: Subject, payload: Bytes, options?: Signal): Promise<void>;
  publishWith(subject: Subject, options?: PublishWithOptions): Promise<void>;
  subscribe(subject: Subject, options?: Signal): Promise<Subscription>;
  subscribeWithQueueGroup(subject: Subject, queueGroup: Subject, options?: Signal): Promise<Subscription>;
  request(subject: Subject, payload: Bytes, timeoutMs: number, options?: Signal): Promise<Message>;
  requestMany(
    subject: Subject,
    payload: Bytes,
    timeoutMs: number,
    maxReplies: Count,
    options?: Signal,
  ): Promise<readonly Message[]>;
  flush(options?: Signal): Promise<void>;
  close(options?: Signal): Promise<void>;
  lameDuckNotice(options?: Signal): Promise<boolean>;
  closed(options?: Signal): Promise<State>;
  drop(): void;
  [Symbol.dispose](): void;
}

/** One SUB and what it receives. */
export class Subscription implements AsyncIterable<Message> {
  private constructor();
  next(options?: Signal): Promise<Message | null>;
  /** Throws an Error with `code` "EAGAIN" while another `next()` waits. */
  tryNext(): Message | null;
  unsubscribe(options?: Signal): Promise<void>;
  unsubscribeAfter(maxMsgs: Count, options?: Signal): Promise<void>;
  subject(): Uint8Array;
  queueGroup(): Uint8Array | null;
  sid(): number | bigint;
  dropped(): number | bigint;
  refusal(): Refusal | null;
  drop(): void;
  [Symbol.dispose](): void;
  [Symbol.asyncIterator](): AsyncIterator<Message>;
}

/** The refusals the server sends from the reader's making on. */
export class Refusals implements AsyncIterable<Refusal> {
  private constructor();
  next(options?: Signal): Promise<Refusal | null>;
  tryNext(): Refusal | null;
  lost(): number | bigint;
  drop(): void;
  [Symbol.dispose](): void;
  [Symbol.asyncIterator](): AsyncIterator<Refusal>;
}

export function matches(pattern: string, subject: string): boolean;
export function checkPublishSubject(subject: string): void;
export function checkSubscribeSubject(subject: string): void;
export function checkQueueGroup(group: string): void;
