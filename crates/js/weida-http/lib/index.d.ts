// Types of weida-http (lib/index.js; docs/libraries/http-js.md).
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

/** What failed, as the Python package names its exception class. */
export type HttpErrorKind =
  | "Io"
  | "Runtime"
  | "DecodeError"
  | "EncodeError"
  | "Tls"
  | "Timeout"
  | "ProtocolError"
  | "Reset"
  | "GoingAway"
  | "ConnectionClosed"
  | "TooLarge"
  | "Unsupported"
  | "Configuration"
  | "InvalidUrl"
  | "InvalidArgument"
  | "Closed"
  | "Panic"
  | "Interrupted"
  | "HttpError";

/** Every failure of libweida_http. */
export class HttpError extends Error {
  readonly name: "HttpError";
  /** The R9 constant name, e.g. "WEIDA_HTTP_ETOO_LARGE"; null for a code
   * this package does not know. */
  code: string | null;
  /** The positive status code. */
  errno: number;
  /** What failed: the name of the Python package's exception class. */
  kind: HttpErrorKind;
  /** The step of a "Timeout", the feature of an "Unsupported". */
  condition: string | null;
  /** The raw OS error of an "Io" failure, when it carried one. */
  osCode: number | null;
  /** The stream reset code of a "Reset". */
  reasonCode: number | null;
  /** The cap of a "TooLarge", in bytes. */
  max: Count | null;
}

/** Every constant of weida_http.h by name. */
export const CONSTANTS: Readonly<Record<string, number>>;
export const DEFAULT_MAX_HEAD_BYTES: number;
export const DEFAULT_MAX_FIELDS: number;
export const DEFAULT_MAX_CHUNK_LINE: number;
export const DEFAULT_MAX_FRAME_SIZE: number;

export function version(): string;
export function libraryPath(): string;
export function strerror(code: number): string;

/** Request methods; any token is one. */
export const Method: Readonly<{
  GET: "GET";
  HEAD: "HEAD";
  POST: "POST";
  PUT: "PUT";
  DELETE: "DELETE";
  OPTIONS: "OPTIONS";
  PATCH: "PATCH";
  TRACE: "TRACE";
  CONNECT: "CONNECT";
  /** The token, or kind "EncodeError". */
  check(token: string): string;
}>;

/** Response statuses; any integer from 100 to 999 is one. */
export const Status: Readonly<{
  OK: 200;
  NO_CONTENT: 204;
  BAD_REQUEST: 400;
  NOT_FOUND: 404;
  INTERNAL_SERVER_ERROR: 500;
  NOT_IMPLEMENTED: 501;
  /** The code, or kind "ProtocolError". */
  check(code: number): number;
  isInformational(code: number): boolean;
  isSuccess(code: number): boolean;
  isRedirection(code: number): boolean;
}>;

export type Version = "HTTP/1.1" | "HTTP/2" | "HTTP/3";
export const Version: Readonly<{ HTTP11: "HTTP/1.1"; HTTP2: "HTTP/2"; HTTP3: "HTTP/3" }>;

export type Protocol = "auto" | "http1" | "http2" | "http3";
export const Protocol: Readonly<{ AUTO: "auto"; HTTP1: "http1"; HTTP2: "http2"; HTTP3: "http3" }>;

export type ClientAuth = "none" | "optional" | "required";
export const ClientAuth: Readonly<{ NONE: "none"; OPTIONAL: "optional"; REQUIRED: "required" }>;

/** A field value: a string (ISO-8859-1) or bytes. */
export type FieldValue = string | Bytes;

/** What a `headers` or `trailers` option takes. */
export type FieldsInit = Fields | Record<string, FieldValue> | Iterable<readonly [string, FieldValue]>;

/** The fields of an HTTP message, in order, names case-insensitive. */
export class Fields implements Iterable<[string, string]> {
  constructor(items?: FieldsInit | null);
  add(name: string, value: FieldValue, options?: { sensitive?: boolean }): void;
  set(name: string, value: FieldValue): void;
  remove(name: string): boolean;
  get(name: string): string | null;
  get<T>(name: string, fallback: T): string | T;
  getAll(name: string): string[];
  has(name: string): boolean;
  readonly size: number;
  raw(): Array<[string, Uint8Array]>;
  copy(): Fields;
  equals(other: unknown): boolean;
  [Symbol.iterator](): Iterator<[string, string]>;
  toString(): string;
}

/** An absolute http or https URL, parsed by the library. */
export class Url {
  constructor(input: string);
  static parse(input: string): Url;
  readonly scheme: "http" | "https";
  readonly host: string;
  readonly port: number;
  readonly pathAndQuery: string;
  readonly authority: string;
  toString(): string;
  toJSON(): string;
  equals(other: unknown): boolean;
}

/** Where a listener bound. */
export class Address {
  constructor(host: string, port: number);
  static parse(input: string): Address;
  readonly host: string;
  readonly port: number;
  toString(): string;
  toJSON(): string;
}

export interface LimitsOptions {
  maxHeadBytes?: Count | null;
  maxFields?: Count | null;
  maxChunkLine?: Count | null;
  maxFrameSize?: number | null;
}

export class Limits {
  constructor(options?: LimitsOptions);
  readonly maxHeadBytes: Count | null;
  readonly maxFields: Count | null;
  readonly maxChunkLine: Count | null;
  readonly maxFrameSize: number | null;
}

/** A trust anchor: PEM bytes, an X509Certificate, or the path of a PEM file
 * (a string or a file: URL). */
export type Anchor = Uint8Array | X509Certificate | string | URL;

/** A certificate and its private key. */
export interface Identity {
  cert: Uint8Array | X509Certificate | X509Certificate[];
  key: Uint8Array | KeyObject;
}

export interface ClientTlsOptions {
  ca?: Anchor | Anchor[] | null;
  identity?: Identity | null;
  verify?: boolean;
}

export class ClientTls {
  constructor(options?: ClientTlsOptions);
  readonly ca: readonly Anchor[];
  readonly identity: Readonly<Identity> | null;
  readonly verify: boolean;
}

export interface ServerTlsOptions {
  clientCa?: Anchor | Anchor[] | null;
  clientAuth?: ClientAuth;
}

export class ServerTls {
  constructor(identity: Identity, options?: ServerTlsOptions);
  readonly identity: Readonly<Identity>;
  readonly clientCa: readonly Uint8Array[];
  readonly clientAuth: ClientAuth;
}

export interface ClientOptionsInit {
  tls?: ClientTls | null;
  protocol?: Protocol | null;
  connectTimeoutMs?: number | null;
  idleTimeoutMs?: number | null;
  maxIdlePerOrigin?: Count | null;
  maxResolvedAddresses?: Count | null;
  streamWindow?: number | null;
  connectionWindow?: number | null;
  limits?: Limits | null;
}

export class ClientOptions {
  constructor(options?: ClientOptionsInit);
  readonly tls: ClientTls | null;
  readonly protocol: Protocol | null;
  readonly connectTimeoutMs: number | null;
  readonly idleTimeoutMs: number | null;
  readonly maxIdlePerOrigin: Count | null;
  readonly maxResolvedAddresses: Count | null;
  readonly streamWindow: number | null;
  readonly connectionWindow: number | null;
  readonly limits: Limits | null;
}

export interface ServerOptionsInit {
  maxConnections?: Count | null;
  acceptQueue?: Count | null;
  maxConcurrentStreams?: number | null;
  headerTimeoutMs?: number | null;
  idleTimeoutMs?: number | null;
  closeTimeoutMs?: number | null;
  streamWindow?: number | null;
  connectionWindow?: number | null;
  limits?: Limits | null;
}

export class ServerOptions {
  constructor(options?: ServerOptionsInit);
  readonly maxConnections: Count | null;
  readonly acceptQueue: Count | null;
  readonly maxConcurrentStreams: number | null;
  readonly headerTimeoutMs: number | null;
  readonly idleTimeoutMs: number | null;
  readonly closeTimeoutMs: number | null;
  readonly streamWindow: number | null;
  readonly connectionWindow: number | null;
  readonly limits: Limits | null;
}

/** An object that owns a native handle. */
declare class Handle {
  /** Releases the handle now; pending waits end with kind "Closed". */
  drop(): void;
  [Symbol.dispose](): void;
}

export class Context extends Handle {
  constructor(options?: { workerThreads?: Count | null });
  static owned(workerThreads?: Count | null): Context;
  /** Always throws kind "Runtime". */
  static current(): never;
  static sharing(other: Context): Context;
}

/** A body that arrives: a stream of chunks. */
export class Body extends Handle implements AsyncIterable<Uint8Array> {
  private constructor();
  recv(options?: Signal): Promise<Uint8Array | null>;
  /** The rest of the body under the cap `max`; null for no cap. */
  read(max: Count | null, options?: Signal): Promise<Uint8Array>;
  readonly contentLength: Count | null;
  readonly trailers: Fields | null;
  stream(): ReadableStream<Uint8Array>;
  [Symbol.asyncIterator](): AsyncIterator<Uint8Array>;
}

declare class Message extends Handle implements AsyncIterable<Uint8Array> {
  readonly body: Body;
  readonly contentLength: Count | null;
  readonly trailers: Fields | null;
  read(max: Count | null, options?: Signal): Promise<Uint8Array>;
  [Symbol.asyncIterator](): AsyncIterator<Uint8Array>;
}

export class Response extends Message {
  private constructor();
  readonly status: number;
  readonly version: Version;
  readonly headers: Fields;
}

export class OpenRequest extends Handle {
  private constructor();
  write(data: Bytes, options?: Signal): Promise<void>;
  finish(options?: { trailers?: FieldsInit | null; signal?: AbortSignal }): Promise<Response>;
}

export interface RequestOptions extends Signal {
  headers?: FieldsInit | null;
  body?: Bytes | null;
}

export class Client extends Handle {
  constructor(options?: ClientOptions | null, how?: { context?: Context | null });
  request(method: string, url: string | Url | URL, options?: RequestOptions): Promise<Response>;
  open(
    method: string,
    url: string | Url | URL,
    options?: { headers?: FieldsInit | null; signal?: AbortSignal },
  ): Promise<OpenRequest>;
}

export class BodyWriter extends Handle {
  private constructor();
  write(data: Bytes, options?: Signal): Promise<void>;
  finish(options?: { trailers?: FieldsInit | null; signal?: AbortSignal }): Promise<void>;
}

export class Exchange extends Message {
  private constructor();
  readonly method: string;
  readonly scheme: "http" | "https";
  readonly authority: string;
  readonly path: string;
  readonly version: Version;
  readonly peer: string;
  readonly headers: Fields;
  respond(status: number, options?: RequestOptions): Promise<void>;
  respondStream(status: number, options?: { headers?: FieldsInit | null; signal?: AbortSignal }): Promise<BodyWriter>;
}

/** A bind address: `ip:port` text, an Address or `{ host, port }`. */
export type BindAddress = string | Address | { host: string; port: number };

export class Server extends Handle implements AsyncIterable<Exchange> {
  constructor(options?: ServerOptions | null, how?: { context?: Context | null });
  bindTcp(address: BindAddress, options?: Signal): Promise<Address>;
  bindTls(address: BindAddress, tls: ServerTls, options?: Signal): Promise<Address>;
  bindQuic(address: BindAddress, tls: ServerTls, options?: Signal): Promise<Address>;
  accept(options?: Signal): Promise<Exchange>;
  close(options?: Signal): Promise<void>;
  [Symbol.asyncIterator](): AsyncIterator<Exchange>;
}
