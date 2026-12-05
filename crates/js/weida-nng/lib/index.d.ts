// Types of weida-nng (lib/index.js; docs/libraries/nng-js.md).
import type { KeyObject, X509Certificate } from "node:crypto";

/** Bytes: a Uint8Array (a Buffer is one), another ArrayBuffer view or an
 * ArrayBuffer. A string is refused. */
export type Bytes = Uint8Array | ArrayBufferView | ArrayBuffer;

/** An integer a C `uint64_t` holds: a number up to Number.MAX_SAFE_INTEGER,
 * or a BigInt. */
export type Count = number | bigint;

export interface Signal {
  signal?: AbortSignal;
}

/** What failed, as the Python package names its exception class: NNG's
 * errno, and the C ABI's own three. */
export type NngErrorKind =
  | "ESTATE"
  | "ETIMEDOUT"
  | "ECLOSED"
  | "EMSGSIZE"
  | "ECONNREFUSED"
  | "ECONNABORTED"
  | "ECONNRESET"
  | "EUNREACHABLE"
  | "EADDRINUSE"
  | "EADDRINVAL"
  | "ENOTSUP"
  | "EINVAL"
  | "EAGAIN"
  | "EPROTO"
  | "EPEERAUTH"
  | "EPERM"
  | "ENOENT"
  | "EREADONLY"
  | "EWRITEONLY"
  | "ECANCELED"
  | "EINTR"
  | "ENOFILES"
  | "ESYSERR"
  | "InvalidArgument"
  | "Closed"
  | "Panic"
  | "NngError";

/** Every failure of libweida_nng. */
export class NngError extends Error {
  readonly name: "NngError";
  /** The R9 constant name, e.g. "WEIDA_NNG_ESTATE"; null for a code this
   * package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  kind: NngErrorKind;
  /** NNG's name for the failure ("NNG_ESTATE"); null for the ABI's own. */
  condition: string | null;
}

export const CONSTANTS: Readonly<Record<string, number>>;
export const DEFAULT_MAX_SOCKETS: number;
export const DEFAULT_MAX_PIPES: number;
export const DEFAULT_RECV_MAX_SIZE: number;
export const MAX_QUEUE_DEPTH: number;
export const NNG_MAX_TTL: number;
export const SPEC_MAX_TTL: number;
export const NNG_MAXADDRLEN: number;
export const DEFAULT_CLOSE_BUDGET_MS: number;
export const DEFAULT_SURVEY_TIME_MS: number;
export const DEFAULT_RESEND_TIME_MS: number;
export const DEFAULT_HANDSHAKE_TIMEOUT_MS: number;
export const PIPE_QUEUE_CAPACITY: number;

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;

export type ProtocolName =
  | "pair0"
  | "pair1"
  | "pub"
  | "sub"
  | "req"
  | "rep"
  | "push"
  | "pull"
  | "surveyor"
  | "respondent"
  | "bus";

export const PROTOCOLS: Readonly<Record<ProtocolName, number>>;

export const AuthMode: Readonly<{ NONE: number; OPTIONAL: number; REQUIRED: number }>;

/** PEM text: bytes, the path of a PEM file (read at construction) or a
 * certificate object. */
export type Certificates =
  | Uint8Array
  | string
  | URL
  | X509Certificate
  | ReadonlyArray<Uint8Array | string | URL | X509Certificate>;

/** The terms of `tls+tcp://`, for both roles; immutable. */
export class Tls {
  constructor(options?: {
    ca?: Certificates | null;
    cert?: Certificates | null;
    key?: Uint8Array | string | URL | KeyObject | null;
    serverName?: string | null;
    authMode?: number;
  });
  readonly authMode: number;
  readonly ca: Uint8Array | null;
  readonly cert: Uint8Array | null;
  readonly serverName: string | null;
  /** Whether a key was given; the key itself is write only. */
  readonly hasKey: boolean;
}

/** One dialler's or listener's own options; immutable. */
export class EndpointOptions {
  constructor(options?: { recvMaxSize?: Count | null });
  readonly recvMaxSize: Count | null;
}

export interface SocketOptionsInit {
  recvMaxSize?: Count | null;
  sendDepth?: Count | null;
  recvDepth?: Count | null;
  sendTimeoutMs?: number | null;
  recvTimeoutMs?: number | null;
  reconnectMinMs?: number | null;
  reconnectMaxMs?: number | null;
  maxPipes?: Count | null;
  handshakeTimeoutMs?: number | null;
  maxAddresses?: Count | null;
  maxPipesPerPeer?: Count | null;
  maxTlsHandshakes?: Count | null;
  messageTimeoutMs?: number | null;
  idleTimeoutMs?: number | null;
  subPreferNew?: boolean | null;
  resendTimeMs?: number | null;
  maxTtl?: Count | null;
  surveyTimeMs?: number | null;
  subscribe?: Bytes | Iterable<Bytes> | null;
  tls?: Tls | null;
}

/** What a socket is opened with: validated by the library at construction,
 * every field read back from it; immutable. */
export class SocketOptions {
  constructor(options?: SocketOptionsInit);
  readonly recvMaxSize: Count;
  readonly sendDepth: Count | null;
  readonly recvDepth: Count | null;
  readonly sendTimeoutMs: number | null;
  readonly recvTimeoutMs: number | null;
  readonly reconnectMinMs: number;
  readonly reconnectMaxMs: number;
  readonly maxPipes: Count;
  readonly handshakeTimeoutMs: number;
  readonly maxAddresses: Count;
  readonly maxPipesPerPeer: Count;
  readonly maxTlsHandshakes: Count;
  readonly messageTimeoutMs: number | null;
  readonly idleTimeoutMs: number | null;
  readonly subPreferNew: boolean;
  readonly resendTimeMs: number;
  readonly maxTtl: Count;
  readonly surveyTimeMs: number;
  readonly subscribe: readonly Uint8Array[];
  readonly tls: Tls | null;
}

/** A raw socket's message: a header and a body; immutable. */
export class Message {
  constructor(body?: Bytes | null, options?: { header?: Bytes | null });
  readonly header: Uint8Array;
  readonly body: Uint8Array;
}

/** What a broadcast became; immutable. */
export class Broadcast {
  constructor(queued: number, dropped: number);
  readonly queued: number;
  readonly dropped: number;
}

/** One row of nng_options(5); immutable. */
export class NngOption {
  private constructor();
  readonly name: string;
  readonly scope: "socket" | "dialer" | "listener" | "pipe" | "transport";
  readonly honoured: boolean;
  readonly note: string;
  readonly refusal: string | null;
  readonly honouredBy: string | null;
}

export const OPTIONS: readonly NngOption[];
export function option(name: string): NngOption | null;

/** What is known of one pipe; immutable. */
export class PipeInfo {
  private constructor();
  readonly id: number;
  readonly role: "dial" | "listen" | null;
  readonly peer: ProtocolName | null;
  readonly url: string | null;
  readonly localAddr: string | null;
  readonly remoteAddr: string | null;
  readonly uid: number | null;
  readonly gid: number | null;
  readonly pid: number | null;
  readonly tlsVerified: boolean | null;
  readonly tlsCommonName: string | null;
  readonly tlsAltNames: readonly string[];
}

/** One event of a socket's pipes. */
export class PipeEvent {
  private constructor();
  readonly kind: "addPre" | "addPost" | "remPost" | "unknown";
  readonly pipe: PipeInfo;
  readonly answered: boolean;
  accept(): void;
  reject(cause?: string | null): void;
}

declare class Handle {
  /** Releases the handle now; pending waits end with kind "Closed". */
  drop(): void;
  [Symbol.dispose](): void;
}

/** A context owning a reactor, the inproc:// namespace and the socket
 * ceiling. */
export class Context extends Handle {
  constructor(options?: { maxSockets?: Count | null; workerThreads?: Count | null; closeBudgetMs?: number | null });
  static owned(options?: { maxSockets?: Count | null; workerThreads?: Count | null; closeBudgetMs?: number | null }): Context;
  static current(): never;
  static sharing(other: Context): never;
  readonly maxSockets: Count;
  readonly workerThreads: Count;
  readonly closeBudgetMs: number;
  readonly maxInprocNameBytes: Count;
  readonly socketCount: Count;
  readonly closed: boolean;
  /** Resolves with the sockets still open when the budget ran out. */
  shutdown(call?: Signal): Promise<Count>;
}

/** The stream of a socket's pipe events. */
export class PipeEvents extends Handle {
  private constructor();
  nextEvent(call?: Signal): Promise<PipeEvent>;
  readonly dropped: Count;
  close(): void;
  [Symbol.asyncIterator](): AsyncGenerator<PipeEvent, void, undefined>;
}

/** The surface every socket has. */
declare class Socket extends Handle {
  readonly protocol: ProtocolName;
  readonly pipeCount: Count;
  pipes(): readonly PipeInfo[];
  close(): void;
  dial(url: string, options?: EndpointOptions | null, call?: Signal): Promise<string>;
  listen(url: string, options?: EndpointOptions | null, call?: Signal): Promise<string>;
  dialNowait(url: string): string;
  pipeEvents(options?: { boundMs?: number | null }): PipeEvents;
}

declare class SocketContext extends Handle {
  readonly id: Count;
  send(body: Bytes, call?: Signal): Promise<void>;
  recv(call?: Signal): Promise<Uint8Array>;
}

export class ReqContext extends SocketContext {
  private constructor();
}
export class ReplyContext extends SocketContext {
  private constructor();
}
export class SurveyContext extends SocketContext {
  private constructor();
}

export class ReqSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  recv(call?: Signal): Promise<Uint8Array>;
  context(): ReqContext;
  implicitContext(): ReqContext;
  readonly resendTimeMs: number;
}

export class RepSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  recv(call?: Signal): Promise<Uint8Array>;
  context(): ReplyContext;
  implicitContext(): ReplyContext;
  readonly dropped: Count;
}

export class PushSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  sendNowait(body: Bytes): void;
}

export class PullSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  recv(call?: Signal): Promise<Uint8Array>;
  recvNowait(): Uint8Array;
}

export class PubSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<Broadcast>;
  sendNowait(body: Bytes): Broadcast;
}

export class SubSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  recv(call?: Signal): Promise<Uint8Array>;
  recvNowait(): Uint8Array;
  subscribe(prefix: Bytes): void;
  unsubscribe(prefix: Bytes): void;
  readonly subscriptions: readonly Uint8Array[];
  readonly discarded: Count;
}

export class Pair0Socket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  sendNowait(body: Bytes): void;
  recv(call?: Signal): Promise<Uint8Array>;
  recvNowait(): Uint8Array;
}

export class Pair1Socket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  sendNowait(body: Bytes): void;
  recv(call?: Signal): Promise<Uint8Array>;
  readonly droppedOverTtl: Count;
  readonly maxTtl: Count;
}

export class SurveyorSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  recv(call?: Signal): Promise<Uint8Array>;
  context(): SurveyContext;
  implicitContext(): SurveyContext;
  readonly surveyTimeMs: number;
  readonly discardedLate: Count;
}

export class RespondentSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<void>;
  recv(call?: Signal): Promise<Uint8Array>;
  context(): ReplyContext;
  implicitContext(): ReplyContext;
  readonly dropped: Count;
}

export class BusSocket extends Socket {
  constructor(context: Context, options?: SocketOptions | null);
  send(body: Bytes, call?: Signal): Promise<Broadcast>;
  sendNowait(body: Bytes): Broadcast;
  recv(call?: Signal): Promise<Uint8Array>;
  recvNowait(): Uint8Array;
}

export interface RawReceived {
  readonly pipe: number;
  readonly message: Message;
}

export class RawSocket extends Socket {
  constructor(context: Context, protocol: ProtocolName | number, options?: SocketOptions | null);
  send(message: Message, call?: Signal): Promise<number>;
  sendTo(pipe: number, message: Message, call?: Signal): Promise<void>;
  sendToAll(message: Message): Broadcast;
  sendToAllExcluding(pipe: number, message: Message): Broadcast;
  recv(call?: Signal): Promise<RawReceived>;
}

export function device(
  first: RawSocket,
  second: RawSocket,
  call?: Signal,
): Promise<Readonly<{ forwarded: Count; dropped: Count }>>;
