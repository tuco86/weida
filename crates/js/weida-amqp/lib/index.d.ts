// Types of weida-amqp (docs/libraries/amqp-js.md): an AMQP 1.0 client over
// libweida_amqp. Durations are milliseconds; every method that waits takes
// an optional `signal`.

import type { KeyObject, X509Certificate } from "node:crypto";

/** Bytes: a Uint8Array (a Buffer is one), another ArrayBuffer view or an
 * ArrayBuffer. */
export type Bytes = Uint8Array | ArrayBufferView | ArrayBuffer;

/** An integer that may be wider than a safe integer. */
export type Integer = number | bigint;

/** What a waiting call takes besides its own options. */
export interface Waiting {
  signal?: AbortSignal;
}

// ---- errors ----

/** The kinds of AmqpError: the Python package's exception class names. */
export type ClientFailure =
  | "Io"
  | "Runtime"
  | "Decode"
  | "Encode"
  | "BadProtocolHeader"
  | "SecurityLayerRequired"
  | "VersionMismatch"
  | "Sasl"
  | "NoSharedSaslMechanism"
  | "Tls"
  | "Closed"
  | "Local"
  | "IdleTimeout"
  | "WriteTimeout"
  | "HandshakeTimeout"
  | "ConnectionGone"
  | "Configuration";
export type AbiFailure = "Timeout" | "Interrupted" | "InvalidArgument" | "HandleClosed" | "Panic";
export type ConditionKind =
  | "InternalError"
  | "NotFound"
  | "UnauthorizedAccess"
  | "DecodeError"
  | "ResourceLimitExceeded"
  | "NotAllowed"
  | "InvalidField"
  | "NotImplemented"
  | "ResourceLocked"
  | "PreconditionFailed"
  | "ResourceDeleted"
  | "IllegalState"
  | "FrameSizeTooSmall"
  | "ConnectionForced"
  | "ConnectionFramingError"
  | "ConnectionRedirect"
  | "SessionWindowViolation"
  | "SessionErrantLink"
  | "SessionHandleInUse"
  | "SessionUnattachedHandle"
  | "LinkDetachForced"
  | "LinkTransferLimitExceeded"
  | "LinkMessageSizeExceeded"
  | "LinkRedirect"
  | "LinkStolen"
  | "TransactionUnknownId"
  | "TransactionRollback"
  | "TransactionTimeout";
export type ErrorKind = ClientFailure | AbiFailure | ConditionKind | "AmqpError";

/** Every failure of libweida_amqp. */
export class AmqpError extends Error {
  /** The R9 constant name, e.g. "WEIDA_AMQP_ECONNECTION_CLOSED"; null for a
   * code this package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  /** What failed, as the Python package names its exception class. */
  kind: ErrorKind;
  /** The `amqp:...` symbol, or the step a handshake timed out in. */
  condition: string | null;
  /** The SASL code of kind "Sasl". */
  reasonCode: number | null;
  /** The raw OS error of kind "Io". */
  osCode: number | null;
}

/** Every condition kind and its symbol. */
export const CONDITIONS: Readonly<Record<ConditionKind, string>>;

// ---- the codec ----

export class AmqpSymbol {
  constructor(value: string);
  readonly value: string;
  toString(): string;
}

export class Described {
  constructor(descriptor: unknown, value: unknown);
  readonly descriptor: unknown;
  readonly value: unknown;
}

export class Uuid {
  constructor(value: string | Bytes);
  /** The 16 octets. */
  readonly bytes: Uint8Array;
  toString(): string;
}

/** The encoding of a value; `symbolKeys` makes the string keys of every
 * map symbols. */
export function encode(value: unknown, options?: { symbolKeys?: boolean }): Uint8Array;
/** The one value the octets encode. */
export function decode(octets: Bytes): unknown;

// ---- values a caller builds ----

export type TlsAnchor = Uint8Array | string | URL | X509Certificate;

export interface TlsClientOptions {
  ca?: TlsAnchor | TlsAnchor[] | null;
  identity?: { cert: Uint8Array | X509Certificate | X509Certificate[]; key: Uint8Array | KeyObject } | null;
  serverName?: string | null;
  verify?: boolean;
}

export class TlsClient {
  constructor(options?: TlsClientOptions);
  readonly ca: readonly TlsAnchor[];
  readonly identity: Readonly<{ cert: unknown; key: unknown }> | null;
  readonly serverName: string | null;
  readonly verify: boolean;
}

export type Durability = "none" | "configuration" | "unsettled-state";
export type ExpiryPolicy = "link-detach" | "session-end" | "connection-close" | "never";
export type DistributionMode = "move" | "copy";
export type AmqpMap = Record<string, unknown> | Map<unknown, unknown>;

export interface TerminusOptions {
  durable?: Durability | null;
  expiryPolicy?: ExpiryPolicy | null;
  timeoutSeconds?: number | null;
  dynamic?: boolean;
  dynamicNodeProperties?: AmqpMap | null;
  capabilities?: Iterable<string> | null;
}

export interface SourceOptions extends TerminusOptions {
  distributionMode?: DistributionMode | null;
  filter?: AmqpMap | null;
  defaultOutcome?: unknown;
  outcomes?: Iterable<string> | null;
}

export class Source {
  constructor(address?: string | null, options?: SourceOptions);
  readonly address: string | null;
  readonly durable: Durability | null;
  readonly expiryPolicy: ExpiryPolicy | null;
  readonly timeoutSeconds: number | null;
  readonly dynamic: boolean;
  readonly dynamicNodeProperties: AmqpMap | null;
  readonly capabilities: readonly string[];
  readonly distributionMode: DistributionMode | null;
  readonly filter: AmqpMap | null;
  readonly defaultOutcome: unknown;
  readonly outcomes: readonly string[];
  encode(): Uint8Array;
  static decode(octets: Bytes): Source;
}

export class Target {
  constructor(address?: string | null, options?: TerminusOptions);
  readonly address: string | null;
  readonly durable: Durability | null;
  readonly expiryPolicy: ExpiryPolicy | null;
  readonly timeoutSeconds: number | null;
  readonly dynamic: boolean;
  readonly dynamicNodeProperties: AmqpMap | null;
  readonly capabilities: readonly string[];
  encode(): Uint8Array;
  static decode(octets: Bytes): Target;
}

export type Identifier = string | Integer | Bytes | Uuid;

export interface MessageOptions {
  text?: boolean;
  value?: unknown;
  durable?: boolean;
  priority?: number | null;
  ttlMs?: number | null;
  firstAcquirer?: boolean | null;
  deliveryCount?: number | null;
  messageId?: Identifier | null;
  correlationId?: Identifier | null;
  userId?: Bytes | null;
  to?: string | null;
  subject?: string | null;
  replyTo?: string | null;
  contentType?: string | null;
  contentEncoding?: string | null;
  groupId?: string | null;
  replyToGroupId?: string | null;
  groupSequence?: number | null;
  absoluteExpiryTime?: Integer | Date | null;
  creationTime?: Integer | Date | null;
  applicationProperties?: AmqpMap | null;
  messageAnnotations?: AmqpMap | null;
  deliveryAnnotations?: AmqpMap | null;
  footer?: AmqpMap | null;
}

export class Message {
  constructor(body: Bytes | string | null, options?: MessageOptions);
  readonly body: unknown;
  readonly kind: "data" | "text" | "value";
  readonly durable: boolean;
  readonly priority: number | null;
  readonly ttlMs: number | null;
  readonly firstAcquirer: boolean | null;
  readonly deliveryCount: number | null;
  readonly messageId: Identifier | null;
  readonly correlationId: Identifier | null;
  readonly userId: Uint8Array | null;
  readonly to: string | null;
  readonly subject: string | null;
  readonly replyTo: string | null;
  readonly contentType: string | null;
  readonly contentEncoding: string | null;
  readonly groupId: string | null;
  readonly replyToGroupId: string | null;
  readonly groupSequence: number | null;
  readonly absoluteExpiryTime: Integer | null;
  readonly creationTime: Integer | null;
  readonly applicationProperties: Readonly<Record<string, unknown>> | null;
  readonly messageAnnotations: AmqpMap | null;
  readonly deliveryAnnotations: AmqpMap | null;
  readonly footer: AmqpMap | null;
  /** The octets the library encodes the message as. */
  encode(): Uint8Array;
}

// ---- values a caller reads ----

export interface Header {
  readonly durable: boolean;
  readonly priority: number;
  readonly ttlMs: number | null;
  readonly firstAcquirer: boolean;
  readonly deliveryCount: number;
}

export interface Properties {
  readonly messageId?: Identifier;
  readonly correlationId?: Identifier;
  readonly userId?: Uint8Array;
  readonly to?: string;
  readonly subject?: string;
  readonly replyTo?: string;
  readonly contentType?: string;
  readonly contentEncoding?: string;
  readonly groupId?: string;
  readonly replyToGroupId?: string;
  readonly absoluteExpiryTime?: number;
  readonly creationTime?: number;
  readonly groupSequence?: number;
}

export interface Sections {
  readonly header: Header | null;
  readonly properties: Properties | null;
  readonly applicationProperties: Readonly<Record<string, unknown>> | null;
  readonly messageAnnotations: AmqpMap | null;
  readonly deliveryAnnotations: AmqpMap | null;
  readonly footer: AmqpMap | null;
  readonly body: unknown;
  readonly bareMessage: Uint8Array;
}

/** The sections of the message the octets encode. */
export function decodeMessage(payload: Bytes): Sections;

export class Delivery {
  private constructor();
  readonly deliveryId: number;
  readonly deliveryTag: Uint8Array;
  readonly messageFormat: number;
  readonly settled: boolean;
  readonly handle: number;
  readonly payload: Uint8Array;
  body(): unknown;
  header(): Header | null;
  properties(): Properties | null;
  applicationProperties(): Readonly<Record<string, unknown>> | null;
  messageAnnotations(): AmqpMap | null;
  deliveryAnnotations(): AmqpMap | null;
  footer(): AmqpMap | null;
  bareMessage(): Uint8Array;
}

export type OutcomeName = "accepted" | "rejected" | "released" | "modified";

export interface ErrorCondition {
  readonly condition: string;
  readonly description: string | null;
}

export class Outcome {
  private constructor();
  readonly name: OutcomeName;
  readonly mayBeRedelivered: boolean;
  readonly incrementsDeliveryCount: boolean;
  readonly error: ErrorCondition | null;
  readonly deliveryFailed: boolean | null;
  readonly undeliverableHere: boolean | null;
  readonly messageAnnotations: AmqpMap | null;
  toString(): OutcomeName;
}

export class Credit {
  private constructor();
  readonly deliveryCount: number;
  readonly linkCredit: number;
  readonly available: number;
  readonly drain: boolean;
  readonly role: "sender" | "receiver";
  readonly deliveryLimit: number;
  readonly maySend: boolean;
}

export class Windows {
  private constructor();
  readonly nextIncomingId: number;
  readonly incomingWindow: number;
  readonly nextOutgoingId: number;
  readonly outgoingWindow: number;
  readonly remoteIncomingWindow: number;
  readonly remoteOutgoingWindow: number;
  readonly seenRemoteBegin: boolean;
  readonly maySend: boolean;
  readonly wireNextIncomingId: number | null;
}

export type SenderSettleMode = "unsettled" | "settled" | "mixed";
export type ReceiverSettleMode = "first" | "second";

export class Negotiated {
  private constructor();
  readonly sndSettleMode: SenderSettleMode;
  readonly rcvSettleMode: ReceiverSettleMode;
  readonly sourceAddress: string | null;
  readonly targetAddress: string | null;
  readonly remoteSource: Source | null;
  readonly remoteTarget: Target | null;
  readonly maxMessageSize: Integer | null;
  readonly offeredCapabilities: readonly string[];
}

// ---- connecting ----

export interface ConnectOptions extends Waiting {
  containerId?: string;
  hostname?: string | null;
  maxFrameSize?: number | null;
  channelMax?: number | null;
  idleTimeOutMs?: number | null;
  saslUser?: string | null;
  saslPassword?: string | null;
  saslAnonymous?: boolean;
  saslExternal?: boolean | string | null;
  handshakeTimeoutMs?: number | null;
  workerThreads?: Integer;
  tls?: TlsClient | null;
  tlsMode?: "direct" | "layered" | null;
  tlsServerName?: string | null;
  offeredCapabilities?: Iterable<string> | null;
  desiredCapabilities?: Iterable<string> | null;
  closeBudgetMs?: number | null;
  writeTimeoutMs?: number | null;
  maxResolvedAddresses?: Integer | null;
}

export function connect(host: string, port: number, options?: ConnectOptions): Promise<Connection>;

interface HandleObject {
  /** Releases the handle now, ending its pending waits with HandleClosed. */
  drop(): void;
  [Symbol.dispose](): void;
}

export interface ConditionOptions extends Waiting {
  condition?: string | null;
  description?: string | null;
}

export interface RemoteOpen {
  readonly containerId: string | null;
  readonly hostname: string | null;
  readonly maxFrameSize: number;
  readonly channelMax: number;
  readonly idleTimeOutMs: number | null;
  readonly offeredCapabilities: readonly string[];
  readonly desiredCapabilities: readonly string[];
  readonly outgoingFrameSize: number;
}

export interface ConnectionOptionsRead {
  readonly containerId: string;
  readonly hostname: string | null;
  readonly maxFrameSize: number;
  readonly channelMax: number;
  readonly idleTimeOutMs: number | null;
  readonly advertisedIdleTimeOutMs: number | null;
  readonly offeredCapabilities: readonly string[];
  readonly desiredCapabilities: readonly string[];
  readonly tlsMode: "direct" | "layered" | null;
  readonly tlsServerName: string | null;
  readonly saslMechanism: string | null;
  readonly saslUser: string | null;
  readonly saslAuthzid: string | null;
  readonly handshakeTimeoutMs: Integer;
  readonly closeBudgetMs: Integer;
  readonly writeTimeoutMs: Integer;
  readonly maxResolvedAddresses: Integer;
  readonly maxSessions: number;
}

export class Connection implements HandleObject {
  private constructor();
  begin(
    options?: Waiting & {
      incomingWindow?: number | null;
      outgoingWindow?: number | null;
      handleMax?: number | null;
      offeredCapabilities?: Iterable<string> | null;
      desiredCapabilities?: Iterable<string> | null;
    },
  ): Promise<Session>;
  close(options?: ConditionOptions): Promise<void>;
  /** "closed", "closed: <condition>" or "failed: <reason>". */
  closed(options?: Waiting): Promise<string>;
  remote(): RemoteOpen;
  state(): "open" | "closing" | "closed" | "failed";
  isUsable(): boolean;
  options(): ConnectionOptionsRead;
  drop(): void;
  [Symbol.dispose](): void;
}

export interface AttachOptions extends Waiting {
  sndSettleMode?: SenderSettleMode | null;
  rcvSettleMode?: ReceiverSettleMode | null;
  maxMessageSize?: Integer | null;
  dynamic?: boolean;
  source?: Source | null;
  target?: Target | null;
  initialDeliveryCount?: number | null;
  offeredCapabilities?: Iterable<string> | null;
  desiredCapabilities?: Iterable<string> | null;
}

export type SessionEvent = { readonly kind: "ended"; readonly error: ErrorCondition | null };

export class Session implements HandleObject {
  private constructor();
  attach(name: string, role: "sender" | "receiver", address?: string | null, options?: AttachOptions): Promise<Link>;
  flow(options?: Waiting & { echo?: boolean }): Promise<void>;
  end(options?: ConditionOptions): Promise<void>;
  outgoingChannel(): Promise<number>;
  incomingChannel(): Promise<number | null>;
  windows(): Promise<Windows>;
  state(): Promise<"beginning" | "begun" | "ending" | "discarding" | "ended">;
  maySend(): Promise<boolean>;
  nextEvent(options?: Waiting): Promise<SessionEvent | null>;
  events(options?: Waiting): AsyncGenerator<SessionEvent>;
  drop(): void;
  [Symbol.dispose](): void;
}

export type LinkEvent =
  | { readonly kind: "delivery"; readonly delivery: Delivery }
  | { readonly kind: "outcome"; readonly deliveryId: number; readonly outcome: Outcome; readonly settled: boolean }
  | { readonly kind: "flow"; readonly credit: Credit }
  | { readonly kind: "detached"; readonly error: ErrorCondition | null };

export interface Pending {
  readonly deliveryId: number;
  readonly deliveryTag: Uint8Array;
  readonly ours: OutcomeName | null;
  readonly theirs: OutcomeName | null;
  readonly settledHere: boolean;
  readonly settledThere: boolean;
}

export interface SettleOptions extends ConditionOptions {
  deliveryFailed?: boolean | null;
  undeliverableHere?: boolean | null;
  messageAnnotations?: AmqpMap | null;
}

export class Link implements HandleObject, AsyncIterable<Delivery> {
  private constructor();
  name(): Promise<string>;
  role(): Promise<"sender" | "receiver">;
  outputHandle(): Promise<number>;
  inputHandle(): Promise<number | null>;
  negotiated(): Promise<Negotiated | null>;
  remoteSource(): Promise<Source | null>;
  remoteTarget(): Promise<Target | null>;
  credit(): Promise<Credit>;
  state(): Promise<"attaching" | "attached" | "detaching" | "detached">;
  maySend(): Promise<boolean>;
  unsettled(): Promise<readonly Pending[]>;
  grantCredit(credit: number, options?: Waiting): Promise<void>;
  drain(options?: Waiting): Promise<void>;
  stop(options?: Waiting): Promise<void>;
  replenishSessionWindow(options?: Waiting): Promise<void>;
  send(body: Message | Bytes | string, options?: MessageOptions & Waiting): Promise<Outcome | null>;
  sendNowait(
    body: Message | Bytes | string,
    options?: MessageOptions & Waiting,
  ): Promise<{ readonly deliveryId: number; readonly deliveryTag: Uint8Array; readonly frames: number }>;
  sendPayload(payload: Bytes, options?: Waiting): Promise<Outcome | null>;
  settled(deliveryId: number, options?: Waiting): Promise<Outcome>;
  nextDelivery(options?: Waiting): Promise<Delivery | null>;
  nextEvent(options?: Waiting): Promise<LinkEvent | null>;
  events(options?: Waiting): AsyncGenerator<LinkEvent>;
  [Symbol.asyncIterator](): AsyncGenerator<Delivery>;
  accept(deliveryId: number, options?: Waiting): Promise<void>;
  reject(deliveryId: number, options?: ConditionOptions): Promise<void>;
  release(deliveryId: number, options?: Waiting): Promise<void>;
  modify(
    deliveryId: number,
    options?: Waiting & { deliveryFailed?: boolean | null; undeliverableHere?: boolean | null },
  ): Promise<void>;
  settleRange(first: number, last: number, outcome: OutcomeName, options?: SettleOptions): Promise<void>;
  detach(options?: ConditionOptions & { closed?: boolean }): Promise<void>;
  drop(): void;
  [Symbol.dispose](): void;
}

// ---- the rest ----

export const CONSTANTS: Readonly<Record<string, number>>;
export const PORT: number;
export const SECURE_PORT: number;
export const DEFAULT_MAX_FRAME_SIZE: number;
export const DEFAULT_IDLE_TIME_OUT_MS: number;
export const DEFAULT_CHANNEL_MAX: number;
export const DEFAULT_HANDSHAKE_TIMEOUT_MS: number;
export const DEFAULT_CLOSE_BUDGET_MS: number;
export const DEFAULT_WRITE_TIMEOUT_MS: number;
export const DEFAULT_MAX_RESOLVED_ADDRESSES: number;
export const DEFAULT_WINDOW: number;
export const DEFAULT_HANDLE_MAX: number;
export const DEFAULT_MAX_MESSAGE_SIZE: number;
export const MAX_TIMEOUT_MS: number;
export const UNMAPPED_CHANNEL_CONDITION: string;

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;
