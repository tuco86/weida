// Types of weida-zmq (lib/index.js); docs/libraries/zmq-js.md is the
// parity document.

/** Bytes: a Uint8Array (kept, not copied), another ArrayBuffer view or an
 * ArrayBuffer. */
export type Bytes = Uint8Array | ArrayBufferView | ArrayBuffer;

/** A message to send: a Multipart, one frame of bytes, or an iterable of
 * frames. A string is refused: encode it first. */
export type Message = Multipart | Bytes | Iterable<Bytes>;

export interface Signalled {
  signal?: AbortSignal;
}

export interface Bounded extends Signalled {
  /** Milliseconds; its expiry is ZmqError kind "EAGAIN" with `expired`. */
  timeoutMs?: number | null;
}

/** What failed: the name of the Python package's exception class. */
export type ZmqErrorKind =
  | "EAGAIN"
  | "EFSM"
  | "ETERM"
  | "EHOSTUNREACH"
  | "EMFILE"
  | "EINVAL"
  | "EPROTONOSUPPORT"
  | "ENOCOMPATPROTO"
  | "EACCES"
  | "EADDRINUSE"
  | "EADDRNOTAVAIL"
  | "ENOTSOCK"
  | "EINTR"
  | "EMTHREAD"
  | "EMSGSIZE"
  | "ENOTSUP"
  | "ETIMEDOUT"
  | "ENOENT"
  | "EIO"
  | "InvalidArgument"
  | "Closed"
  | "Panic"
  | "Interrupted"
  | "ZmqError";

/** Every failure of libweida_zmq, and of the checks this package makes in
 * the library's name. */
export class ZmqError extends Error {
  readonly name: "ZmqError";
  /** The R9 constant name, e.g. "WEIDA_ZMQ_EFSM"; null for a code this
   * package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  /** What failed: libzmq's errno name for the library's failures, a name of
   * its own for each of the C ABI's. */
  kind: ZmqErrorKind;
  /** libzmq's errno name the record carries; null for a failure of the
   * ABI's own and for a caller's wait giving up. */
  zmqErrno: string | null;
  /** An EAGAIN of the caller's own `timeoutMs`, not the library's. */
  expired: boolean;
}

export const CONSTANTS: Readonly<Record<string, number>>;
export const DEFAULT_CLOSE_BUDGET_MS: number;
export const DEFAULT_MAX_MESSAGE_SIZE: number;
export const DEFAULT_MAX_SOCKETS: number;
export const ZAP_ENDPOINT: string;
export const CONTROL_PAUSE: Uint8Array;
export const CONTROL_RESUME: Uint8Array;
export const CONTROL_TERMINATE: Uint8Array;
export const CONTROL_STATISTICS: Uint8Array;

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;

export class Multipart implements Iterable<Uint8Array> {
  constructor(...frames: Bytes[]);
  constructor(frames: Iterable<Bytes>);
  readonly frames: readonly Uint8Array[];
  readonly length: number;
  at(index: number): Uint8Array | undefined;
  equals(other: Multipart | readonly Bytes[]): boolean;
  [Symbol.iterator](): Iterator<Uint8Array>;
}

export class Sent {
  constructor(queued: boolean);
  readonly queued: boolean;
  readonly dropped: boolean;
}

export class Published {
  constructor(delivered: number, dropped: number, unmatched?: number);
  readonly delivered: number;
  readonly dropped: number;
  readonly unmatched: number;
}

export class Discarded {
  constructor(outgoing: number, incoming: number);
  readonly outgoing: number;
  readonly incoming: number;
}

export class ProxyStatistics {
  private constructor();
  readonly frontendMessagesIn: number;
  readonly frontendBytesIn: number;
  readonly frontendMessagesOut: number;
  readonly frontendBytesOut: number;
  readonly backendMessagesIn: number;
  readonly backendBytesIn: number;
  readonly backendMessagesOut: number;
  readonly backendBytesOut: number;
  readonly refused: number;
  static decode(message: Message): ProxyStatistics;
}

export class MonitorEvent {
  constructor(id: number, endpoint: string, reason: string, value: number);
  readonly id: number;
  readonly endpoint: string;
  readonly reason: string;
  readonly value: number;
  readonly name: string;
  static decode(message: Message): MonitorEvent;
}

export class CurveKey {
  constructor(value: Bytes | string | CurveKey);
  readonly bytes: Uint8Array;
  readonly z85: string;
  publicKey(): CurveKey;
  equals(other: unknown): boolean;
  toString(): string;
  toJSON(): string;
}

export function curveKeypair(): Readonly<{ publicKey: CurveKey; secretKey: CurveKey }>;

export class RoutingId {
  constructor(value: Bytes | RoutingId);
  readonly bytes: Uint8Array;
  equals(other: unknown): boolean;
  toString(): string;
}

export class ZapUserId {
  constructor(text: string);
  readonly text: string;
  equals(other: unknown): boolean;
  toString(): string;
}

export class Peer {
  private constructor();
  readonly id: number;
  readonly connected: boolean;
  readonly announced: boolean;
  readonly attempts: number;
  readonly endpoint: string | null;
  readonly routingId: RoutingId | null;
  readonly userId: ZapUserId | null;
  readonly credentials: Readonly<{ uid: number; gid: number; pid: number | null }> | null;
}

export class ZapRequest {
  private constructor();
  readonly requestId: Uint8Array;
  readonly domain: string;
  readonly address: string;
  readonly identity: Uint8Array;
  readonly mechanism: string;
  readonly credentials: readonly Uint8Array[];
  readonly plain: Readonly<{ username: Uint8Array; password: Uint8Array }> | null;
  readonly localPrincipal: Readonly<{ uid: number; gid: number; pid: number | null }> | null;
  static decode(message: Message): ZapRequest;
}

export class ZapReply {
  private constructor();
  readonly requestId: Uint8Array;
  readonly status: number;
  readonly text: string;
  readonly userId: string;
  readonly metadata: Uint8Array | null;
  readonly frames: Multipart;
  readonly isAllowed: boolean;
  static allowed(requestId: Bytes, options?: { userId?: string; metadata?: Bytes | null }): ZapReply;
  static refused(requestId: Bytes, status: number, text?: string): ZapReply;
  static decode(message: Message): ZapReply;
}

export class ZmqOption {
  private constructor();
  readonly name: string;
  readonly scope: "socket" | "context";
  readonly honoured: boolean;
  readonly binding: string | null;
  readonly reason:
    | "no transport"
    | "draft only"
    | "deprecated in favour of ZAP"
    | "replaced by a weida-runtime construct"
    | "absent"
    | null;
  readonly refusal: string | null;
}

export const OPTIONS: readonly ZmqOption[];
export function option(name: string): ZmqOption | null;

export class SocketOptions {
  constructor();
  set(name: string, value: unknown): void;
  readonly subscriptions: readonly Readonly<{ prefix: Uint8Array; subscribe: boolean }>[];
}

export class ContextOptions {
  constructor();
  maxSockets: number | bigint | null;
  closeBudgetMs: number | null;
  set(name: string, value: unknown): void;
}

export interface ContextSettings {
  options?: ContextOptions | null;
  maxSockets?: number | bigint | null;
  workerThreads?: number | bigint | null;
  closeBudgetMs?: number | null;
}

declare class Handle {
  drop(): void;
  [Symbol.dispose](): void;
}

export class Context extends Handle {
  constructor(options?: ContextSettings);
  static owned(options?: ContextSettings): Context;
  static current(): never;
  static sharing(other: Context, options?: Omit<ContextSettings, "workerThreads">): Context;
  readonly maxSockets: number;
  readonly workerThreads: number;
  readonly closeBudgetMs: number;
  readonly socketCount: number;
  readonly terminated: boolean;
  shutdown(options?: Signalled): Promise<number>;
}

export class Monitor extends Handle implements AsyncIterable<MonitorEvent> {
  private constructor();
  recv(options?: Signalled): Promise<MonitorEvent | null>;
  recvNowait(): MonitorEvent | null;
  resubscribe(): Monitor;
  servePair(pair: PairSocket, options?: Signalled): Promise<void>;
  [Symbol.asyncIterator](): AsyncIterator<MonitorEvent>;
}

interface Receives extends AsyncIterable<Multipart> {
  recv(options?: Bounded): Promise<Multipart>;
  recvNowait(): Multipart;
}

interface Transmits {
  send(message: Message, options?: Bounded): Promise<void>;
  sendNowait(message: Message): void;
}

interface Reports {
  send(message: Message, options?: Signalled): Promise<Sent>;
}

interface ReportsNow {
  sendNowait(message: Message): Sent;
}

interface Publishes {
  send(message: Message, options?: Signalled): Promise<Published>;
  sendNowait(message: Message): Published;
}

interface Subscribes {
  subscribe(prefix: Bytes, options?: Signalled): Promise<void>;
  unsubscribe(prefix: Bytes, options?: Signalled): Promise<void>;
}

interface Subscribers {
  subscriberCount(options?: Signalled): Promise<number>;
  anybodyWants(topic: Bytes, options?: Signalled): Promise<boolean>;
}

interface Subscriptions {
  subscriptions(options?: Signalled): Promise<readonly Uint8Array[]>;
}

interface RoutingKeys {
  routingKeys(options?: Signalled): Promise<readonly Readonly<{ key: Uint8Array; generated: boolean }>[]>;
}

interface Forwards {
  recvForwarded(options?: Bounded): Promise<Multipart>;
  refuse(reason: string, options?: Signalled): Promise<void>;
}

declare class Socket extends Handle {
  constructor(context: Context, options?: SocketOptions | null);
  readonly socketType: string;
  bind(endpoint: string, options?: Signalled): Promise<string>;
  connect(endpoint: string, options?: Signalled): Promise<void>;
  unbind(endpoint: string, options?: Signalled): Promise<void>;
  disconnect(endpoint: string, options?: Signalled): Promise<Discarded>;
  lastEndpoint(options?: Signalled): Promise<string | null>;
  peerCount(options?: Signalled): Promise<number>;
  peers(options?: Signalled): Promise<readonly Peer[]>;
  monitor(events?: number | null, options?: Signalled): Promise<Monitor>;
  close(options?: Signalled): Promise<void>;
}

declare class Half extends Handle {
  private constructor();
}

export class ReqSocket extends Socket {
  awaitingReply(options?: Signalled): Promise<boolean>;
}
export interface ReqSocket extends Receives, Transmits {}

export class RepSocket extends Socket {
  owesReply(options?: Signalled): Promise<boolean>;
}
export interface RepSocket extends Receives, Reports {}

export class DealerSocket extends Socket {
  split(): Promise<readonly [DealerSend, DealerRecv]>;
}
export interface DealerSocket extends Receives, Transmits {}

export class RouterSocket extends Socket {
  split(): Promise<readonly [RouterSend, RouterRecv]>;
}
export interface RouterSocket extends Receives, Reports, ReportsNow, RoutingKeys {}

export class PubSocket extends Socket {}
export interface PubSocket extends Publishes, Subscribers {}

export class SubSocket extends Socket {}
export interface SubSocket extends Receives, Subscribes, Subscriptions {}

export class XPubSocket extends Socket {
  split(): Promise<readonly [XPubPublish, XPubRecv]>;
}
export interface XPubSocket extends Receives, Publishes, Subscribes, Subscribers, Forwards {}

export class XSubSocket extends Socket {
  split(): Promise<readonly [XSubSend, XSubRecv]>;
}
export interface XSubSocket extends Receives, Publishes, Subscribes, Subscriptions {}

export class PushSocket extends Socket {}
export interface PushSocket extends Transmits {}

export class PullSocket extends Socket {}
export interface PullSocket extends Receives {}

export class PairSocket extends Socket {
  hasPeer(options?: Signalled): Promise<boolean>;
  split(): Promise<readonly [PairSend, PairRecv]>;
}
export interface PairSocket extends Receives, Transmits {}

export class DealerSend extends Half {}
export interface DealerSend extends Transmits {}
export class DealerRecv extends Half {}
export interface DealerRecv extends Receives {}
export class RouterSend extends Half {}
export interface RouterSend extends Reports, ReportsNow, RoutingKeys {}
export class RouterRecv extends Half {}
export interface RouterRecv extends Receives, RoutingKeys {}
export class PairSend extends Half {}
export interface PairSend extends Transmits {}
export class PairRecv extends Half {}
export interface PairRecv extends Receives {}
export class XPubPublish extends Half {}
export interface XPubPublish extends Publishes, Subscribers {}
export class XPubRecv extends Half {}
export interface XPubRecv extends Receives, Subscribes, Forwards {}
export class XSubSend extends Half {}
export interface XSubSend extends Publishes, Subscribes, Subscriptions {}
export class XSubRecv extends Half {}
export interface XSubRecv extends Receives {}

export type DeviceEnd =
  | DealerSocket
  | RouterSocket
  | PubSocket
  | SubSocket
  | XPubSocket
  | XSubSocket
  | PushSocket
  | PullSocket
  | PairSocket;

export function proxy(
  frontend: DeviceEnd,
  backend: DeviceEnd,
  options?: Signalled & { capture?: DeviceEnd | null },
): Promise<ProxyStatistics>;

export function proxySteerable(
  frontend: DeviceEnd,
  backend: DeviceEnd,
  control: DeviceEnd,
  options?: Signalled & { capture?: DeviceEnd | null },
): Promise<ProxyStatistics>;
