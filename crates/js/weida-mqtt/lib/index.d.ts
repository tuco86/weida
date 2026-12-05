// Types of weida-mqtt (lib/index.js; docs/libraries/mqtt-js.md).
import type { KeyObject, X509Certificate } from "node:crypto";

/** Bytes: a Uint8Array (a Buffer is one), another ArrayBuffer view or an
 * ArrayBuffer. A string is refused. */
export type Bytes = Uint8Array | ArrayBufferView | ArrayBuffer;

/** An integer a C `uint64_t` holds: a number up to Number.MAX_SAFE_INTEGER,
 * or a BigInt. */
export type Count = number | bigint;

/** A User Property list: `[name, value]` pairs, repeats and order kept. */
export type UserProperties = ReadonlyArray<readonly [string, string]>;

export interface Signal {
  signal?: AbortSignal;
}

/** What failed, as the Python package names its exception class. */
export type MqttErrorKind =
  | "AdministrativeAction"
  | "BadAuthenticationMethod"
  | "BadUserNameOrPassword"
  | "Banned"
  | "ClientIdentifierNotValid"
  | "ConnectionRateExceeded"
  | "DisconnectWithWillMessage"
  | "ImplementationSpecificError"
  | "KeepAliveTimeout"
  | "MalformedPacket"
  | "MaximumConnectTime"
  | "MessageRateTooHigh"
  | "NormalDisconnection"
  | "NotAuthorized"
  | "PacketTooLarge"
  | "PayloadFormatInvalid"
  | "ProtocolError"
  | "QosNotSupported"
  | "QuotaExceeded"
  | "ReceiveMaximumExceeded"
  | "RetainNotSupported"
  | "ServerBusy"
  | "ServerMoved"
  | "ServerShuttingDown"
  | "ServerUnavailable"
  | "SessionTakenOver"
  | "SharedSubscriptionsNotSupported"
  | "SubscriptionIdentifiersNotSupported"
  | "Success"
  | "TopicAliasInvalid"
  | "TopicFilterInvalid"
  | "TopicNameInvalid"
  | "UnspecifiedError"
  | "UnsupportedProtocolVersion"
  | "UseAnotherServer"
  | "WildcardSubscriptionsNotSupported"
  | "ConnectionClosed"
  | "NotConnected"
  | "Timeout"
  | "Configuration"
  | "InvalidTopic"
  | "UnexpectedPacket"
  | "AuthenticationMethodMismatch"
  | "AuthenticationFailed"
  | "SessionPresentWithoutState"
  | "QuotaExhausted"
  | "AcknowledgementLengthMismatch"
  | "EncodeError"
  | "Io"
  | "Runtime"
  | "InvalidArgument"
  | "Closed"
  | "Panic"
  | "Interrupted"
  | "MqttError";

/** Every failure of libweida_mqtt. */
export class MqttError extends Error {
  readonly name: "MqttError";
  /** The R9 constant name, e.g. "WEIDA_MQTT_ECONNECTION_REFUSED"; null for
   * a code this package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  /** What failed: the name of the Python package's exception class. */
  kind: MqttErrorKind;
  /** The MQTT reason code byte of `kind`, null where MQTT gives none. */
  reasonCode: number | null;
  /** The rule or wait that failed, when the library names one. */
  condition: string | null;
  /** The raw OS error of an Io failure, when it carried one. */
  osCode: number | null;
}

/** Every constant of weida_mqtt.h by name. */
export const CONSTANTS: Readonly<Record<string, number>>;
export const NORMAL_DISCONNECTION: number;
export const DISCONNECT_WITH_WILL_MESSAGE: number;
export const DEFAULT_RECEIVE_MAXIMUM: number;
export const DEFAULT_TOPIC_ALIAS_MAXIMUM: number;
export const MAX_TOPIC_BYTES: number;
export const MAX_PACKET_SIZE: number;
export const MAX_KEEP_ALIVE_MS: number;
export const MAX_INTERVAL_MS: number;
export const MAX_TIMEOUT_MS: number;
export const SHARE_PREFIX: "$share/";

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;

export function matches(filter: string, topic: string): boolean;
export function checkTopicFilter(filter: string): void;
export function checkTopicName(topic: string, options?: { allowEmpty?: boolean }): void;
export function splitShared(filter: string): Readonly<{ name: string; filter: string }> | null;

export type QoS = 0 | 1 | 2;

export interface MessageOptions {
  qos?: QoS;
  retain?: boolean;
  contentType?: string | null;
  responseTopic?: string | null;
  correlationData?: Bytes | null;
  messageExpiryMs?: number | null;
  payloadFormatUtf8?: boolean;
  userProperties?: Iterable<readonly [string, string]> | null;
}

/** One Application Message to publish, frozen. */
export class Message {
  constructor(topic: string, payload?: Bytes | null, options?: MessageOptions);
  static deleteRetained(topic: string, options?: { qos?: QoS }): Message;
  readonly topic: string;
  readonly payload: Uint8Array;
  readonly qos: QoS;
  readonly retain: boolean;
  readonly contentType: string | null;
  readonly responseTopic: string | null;
  readonly correlationData: Uint8Array | null;
  readonly messageExpiryMs: number | null;
  readonly payloadFormatUtf8: boolean;
  readonly userProperties: UserProperties;
}

export interface SubscriptionOptions {
  qos?: QoS;
  noLocal?: boolean;
  retainAsPublished?: boolean;
  retainHandling?: 0 | 1 | 2;
}

/** One Topic Filter and its options, frozen. */
export class Subscription {
  constructor(filter: string, options?: SubscriptionOptions);
  readonly filter: string;
  readonly qos: QoS;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly retainHandling: 0 | 1 | 2;
  readonly shared: boolean;
}

export interface WillOptions {
  qos?: QoS;
  retain?: boolean;
  delayMs?: number | null;
  messageExpiryMs?: number | null;
  contentType?: string | null;
  responseTopic?: string | null;
  correlationData?: Bytes | null;
}

/** The message the server publishes when a connection ends abnormally. */
export class Will {
  constructor(topic: string, payload?: Bytes | null, options?: WillOptions);
  readonly topic: string;
  readonly payload: Uint8Array;
  readonly qos: QoS;
  readonly retain: boolean;
  readonly delayMs: number | null;
  readonly messageExpiryMs: number | null;
  readonly contentType: string | null;
  readonly responseTopic: string | null;
  readonly correlationData: Uint8Array | null;
}

/** A trust anchor: PEM bytes, an X509Certificate, or the path of a PEM
 * file (a string or a file: URL). */
export type Anchor = Uint8Array | string | URL | X509Certificate;

export interface TlsIdentity {
  cert: Uint8Array | X509Certificate | X509Certificate[];
  key: Uint8Array | KeyObject;
}

export interface TlsOptions {
  ca?: Anchor | Anchor[] | null;
  identity?: TlsIdentity | null;
  serverName?: string | null;
  verify?: boolean;
}

/** The client side of TLS for a connection (`mqtts`), frozen. */
export class Tls {
  constructor(options?: TlsOptions);
  readonly ca: readonly Anchor[];
  readonly identity: Readonly<TlsIdentity> | null;
  readonly serverName: string | null;
  readonly verify: boolean;
}

export interface ConnectOptionsInit {
  clientId?: string;
  cleanStart?: boolean;
  keepAliveMs?: number;
  sessionExpiryMs?: number | null;
  userName?: string | null;
  password?: Bytes | null;
  will?: Will | null;
  userProperties?: Iterable<readonly [string, string]> | null;
  receiveMaximum?: number | null;
  maximumPacketSize?: number | null;
  topicAliasMaximum?: number | null;
  maxSubscriptionIds?: Count | null;
  maxUserProperties?: Count | null;
  incomingQueue?: Count | null;
  incomingQueueBytes?: Count | null;
  maxInflight?: Count | null;
  maxInflightBytes?: Count | null;
  maxAliasBytes?: Count | null;
  maxAddresses?: Count | null;
  connectTimeoutMs?: number | null;
  pingTimeoutMs?: number | null;
  writeTimeoutMs?: number | null;
  requestResponseInformation?: boolean;
  requestProblemInformation?: boolean;
  authenticationMethod?: string | null;
  authenticationData?: Bytes | null;
  tls?: Tls | null;
}

/** Everything a CONNECT declares, frozen and validated at construction. */
export class ConnectOptions {
  constructor(options?: ConnectOptionsInit);
  readonly clientId: string;
  readonly cleanStart: boolean;
  readonly keepAliveMs: number;
  readonly sessionExpiryMs: number | null;
  readonly userName: string | null;
  readonly password: Uint8Array | null;
  readonly will: Will | null;
  readonly userProperties: UserProperties;
  readonly receiveMaximum: number | null;
  readonly maximumPacketSize: number | null;
  readonly topicAliasMaximum: number | null;
  readonly maxSubscriptionIds: Count | null;
  readonly maxUserProperties: Count | null;
  readonly incomingQueue: Count | null;
  readonly incomingQueueBytes: Count | null;
  readonly maxInflight: Count | null;
  readonly maxInflightBytes: Count | null;
  readonly maxAliasBytes: Count | null;
  readonly maxAddresses: Count | null;
  readonly connectTimeoutMs: number | null;
  readonly pingTimeoutMs: number | null;
  readonly writeTimeoutMs: number | null;
  readonly requestResponseInformation: boolean;
  readonly requestProblemInformation: boolean;
  readonly authenticationMethod: string | null;
  readonly authenticationData: Uint8Array | null;
  readonly tls: Tls | null;
}

export type CompletionKind = "sent" | "acknowledged" | "complete" | "refused";

/** What a publish's hop certified, frozen. */
export class Completion {
  constructor(kind: CompletionKind, reasonCode?: number | null);
  readonly kind: CompletionKind;
  readonly reasonCode: number | null;
  readonly accepted: boolean;
  readonly isError: boolean;
}

export interface DeliveryProperties {
  readonly payloadFormatUtf8: boolean;
  readonly messageExpiryMs: number | null;
  readonly contentType: string | null;
  readonly responseTopic: string | null;
  readonly correlationData: Uint8Array | null;
  readonly userProperties: UserProperties;
  readonly subscriptionIds: readonly number[];
  readonly truncated: boolean;
}

/** One Application Message the server delivered, frozen. */
export class Delivery {
  private constructor();
  readonly topic: string;
  readonly payload: Uint8Array;
  readonly qos: QoS;
  readonly retain: boolean;
  readonly dup: boolean;
  readonly packetId: number | null;
  readonly subscriptionIds: readonly number[];
  readonly properties: DeliveryProperties;
  origin(retainAsPublished?: boolean): "retained" | "live" | "unknowable";
}

/** One entry of a subscriptions mirror. */
export interface SubscriptionRecord {
  readonly filter: string;
  readonly maximumQos: number;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly retainHandling: number;
  readonly subscriptionId: number | null;
  readonly granted: number;
}

/** Everything the server declared in CONNACK. */
export interface ServerLimits {
  readonly maximumQos: number;
  readonly retainAvailable: boolean;
  readonly receiveMaximum: number;
  readonly maximumPacketSize: number | null;
  readonly topicAliasMaximum: number;
  readonly wildcardSubscriptionAvailable: boolean;
  readonly subscriptionIdentifiersAvailable: boolean;
  readonly sharedSubscriptionAvailable: boolean;
  readonly serverKeepAliveMs: number | null;
  readonly sessionExpiryIntervalMs: number | null;
  readonly assignedClientIdentifier: string | null;
  readonly responseInformation: string | null;
  readonly serverReference: string | null;
  readonly reasonString: string | null;
  readonly sendPacketCeiling: number;
}

/** The base of the classes that own a native handle. */
declare class Handle {
  /** Releases the handle now, ending its pending waits with Closed. */
  drop(): void;
  [Symbol.dispose](): void;
}

/** The client half of an MQTT session, held by the caller. */
export class Session extends Handle {
  constructor(clientId: string, options?: ConnectOptions | null);
  readonly clientId: string;
  readonly inFlight: number;
  readonly awaitingPubrel: number;
  readonly isEmpty: boolean;
  readonly receiveMaximum: number;
  readonly sendQuota: number;
  readonly subscriptions: readonly SubscriptionRecord[];
  matching(topic: string): string[];
  clear(): void;
}

/** One AUTH round the server asked the client to answer. */
export class AuthRequest extends Handle {
  private constructor();
  readonly kind: "challenge" | "finish";
  readonly data: Uint8Array | null;
  respond(data?: Bytes): void;
  refuse(): void;
}

/** Answers an AUTH round: bytes answer it (an empty array accepts a
 * "finish"), anything else refuses, a throw refuses and becomes the
 * failure's `cause`. */
export type Authenticator = (
  request: AuthRequest,
) => Bytes | null | undefined | void | Promise<Bytes | null | undefined | void>;

export interface ConnectCall extends Signal {
  authenticator?: Authenticator | null;
}

export interface Connected {
  readonly client: Client;
  readonly events: Events;
}

/** A context owning a reactor. */
export class Context extends Handle {
  constructor(options?: { workerThreads?: Count | null });
  static owned(workerThreads?: Count | null): Context;
  static current(): never;
  static sharing(other: Context): Context;
  connect(address: string, options?: ConnectOptions | null, call?: ConnectCall): Promise<Connected>;
  connectSession(
    address: string,
    session: Session,
    options?: ConnectOptions | null,
    call?: ConnectCall,
  ): Promise<Connected>;
}

/** The application's end of one connection. */
export class Client extends Handle {
  private constructor();
  publish(message: Message, call?: Signal): Promise<Completion>;
  subscribe(
    subscriptions: Iterable<Subscription>,
    call?: Signal & { subscriptionId?: Count | null },
  ): Promise<number[]>;
  unsubscribe(filters: Iterable<string>, call?: Signal): Promise<number[]>;
  disconnect(call?: Signal & { reasonCode?: number; sessionExpiryMs?: number | null }): Promise<void>;
  ping(call?: Signal): Promise<void>;
  reauthenticate(call?: Signal): Promise<void>;
  readonly clientId: string;
  readonly sessionPresent: boolean;
  readonly resumption: "resumed" | "fresh" | "discarded" | null;
  readonly isEncrypted: boolean;
  readonly keepAliveMs: number | null;
  readonly responseInformation: string | null;
  responseTopic(suffix?: string): string | null;
  readonly server: ServerLimits;
  readonly session: Session;
  readonly subscriptions: readonly SubscriptionRecord[];
}

export type Event =
  | { readonly kind: "delivered"; readonly delivery: Delivery }
  | { readonly kind: "completed"; readonly packetId: number; readonly completion: Completion }
  | { readonly kind: "abandoned"; readonly packetId: number; readonly cause: string };

/** The stream of what arrived on one connection. */
export class Events extends Handle {
  private constructor();
  recv(call?: Signal): Promise<Delivery | null>;
  nextEvent(call?: Signal): Promise<Event | null>;
  [Symbol.asyncIterator](): AsyncGenerator<Delivery, void, undefined>;
}
