// weida-http: HTTP/1.1, HTTP/2 and HTTP/3 for JavaScript, a client and a
// server, over the Node-API addon of libweida_http, the C ABI of the Rust
// `weida-http` library (docs/libraries/http-js.md). The API is the Python
// package `weida_http`'s in JavaScript idiom: a Client whose requests
// resolve with a Response whose body streams, a Server whose exchanges are
// pulled and answered, immutable values a caller builds (Fields, Url,
// Limits, ClientTls, ServerTls, ClientOptions, ServerOptions) and one error
// class, HttpError.
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; `AbortSignal.timeout(ms)` is the timeout. Aborting a request
// abandons it; aborting a read or a write of a body leaves that body
// unusable, except a receive of the next chunk (`Body.recv`) or exchange
// (`Server.accept`), which loses nothing. A dropped object throws HttpError
// `WEIDA_HTTP_ECLOSED` without calling C. Durations are milliseconds.
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import { HttpError } from "./errors.js";
import {
  bytes,
  certPem,
  configured,
  defaultThreads,
  describe,
  duration,
  integer,
  isAnchor,
  isBytes,
  keyPem,
  millis,
  optionalInteger,
  optionsOf,
  text,
  withBuilt,
} from "./shared/convert.js";
import { HANDLE, Handle, adopt, handleOf, init, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";

export { HttpError };

const C = native.CONSTANTS;
const constant = (name) => C[`WEIDA_HTTP_${name}`];

const U16 = 0xffff;
const U32 = 0xffffffff;
const U64 = 2n ** 64n - 1n;

/** Every constant of weida_http.h by name (`WEIDA_HTTP_ETOO_LARGE`, ...),
 * frozen. */
export const CONSTANTS = C;

/** What this side accepts from its peer by default (`Limits`): the largest
 * head, field section or trailer section, in bytes. */
export const DEFAULT_MAX_HEAD_BYTES = constant("DEFAULT_MAX_HEAD_BYTES");
/** Fields in one section. */
export const DEFAULT_MAX_FIELDS = constant("DEFAULT_MAX_FIELDS");
/** The largest HTTP/1.1 chunk-size line. */
export const DEFAULT_MAX_CHUNK_LINE = constant("DEFAULT_MAX_CHUNK_LINE");
/** The largest HTTP/2 frame payload: the protocol's default and minimum. */
export const DEFAULT_MAX_FRAME_SIZE = constant("DEFAULT_MAX_FRAME_SIZE");

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_http the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_http does not define. */
export function strerror(code) {
  return native.strerror(code);
}

/** The HttpError of the library code `name` that this package detects
 * itself, as the library would report it. */
function failure(name, message, condition = null) {
  return native.errorWith(constant(name), message, condition, null, null, null);
}

/** The options object of a call: a plain object, so that Fields or a Map
 * handed where the options go is refused rather than read as no options. */
function callOptions(value, known, what) {
  if (value != null && typeof value === "object") {
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) {
      throw new TypeError(`the options of ${what} are a plain object: { ${known.join(", ")} }`);
    }
  }
  return optionsOf(value, known, what);
}

// ---- methods, statuses, versions ----

const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;

/**
 * Request methods: a method is a token (RFC 9110 section 9.1),
 * case-sensitive, and a plain string wherever one is taken. The nine of RFC
 * 9110 are named here; any other token is a method too. `CONNECT` is a
 * method and a client refuses to send it (kind "Unsupported").
 * `Method.check(token)` returns the token or throws kind "EncodeError", as
 * the library refuses one.
 */
export const Method = Object.freeze({
  GET: "GET",
  HEAD: "HEAD",
  POST: "POST",
  PUT: "PUT",
  DELETE: "DELETE",
  OPTIONS: "OPTIONS",
  PATCH: "PATCH",
  TRACE: "TRACE",
  CONNECT: "CONNECT",
  check(token) {
    if (typeof token !== "string") {
      throw new TypeError(`a method is a string, not ${describe(token)}`);
    }
    if (!TOKEN.test(token)) {
      throw failure("EENCODE", "method is not a token");
    }
    return token;
  },
});

/** A status as a checked number: an integer from 100 to 999. */
function statusCode(code) {
  if (typeof code !== "number" || !Number.isInteger(code)) {
    throw new TypeError(`a status is an integer, not ${describe(code)}`);
  }
  if (code < 100 || code > 999) {
    throw failure("EPROTOCOL", `status ${code} is not three digits`);
  }
  return code;
}

/**
 * Response statuses: a status is three digits, 100 to 999, and a plain
 * number wherever one is taken (`response.status`). Six are named here; any
 * other code is a status too. `Status.check(code)` returns the code or
 * throws kind "ProtocolError", as the library refuses one; the three
 * classifications are the library's.
 */
export const Status = Object.freeze({
  OK: constant("STATUS_OK"),
  NO_CONTENT: constant("STATUS_NO_CONTENT"),
  BAD_REQUEST: constant("STATUS_BAD_REQUEST"),
  NOT_FOUND: constant("STATUS_NOT_FOUND"),
  INTERNAL_SERVER_ERROR: constant("STATUS_INTERNAL_SERVER_ERROR"),
  NOT_IMPLEMENTED: constant("STATUS_NOT_IMPLEMENTED"),
  check: statusCode,
  /** 1xx. */
  isInformational(code) {
    return native.statusIsInformational(statusCode(code));
  },
  /** 2xx. */
  isSuccess(code) {
    return native.statusIsSuccess(statusCode(code));
  },
  /** 3xx. */
  isRedirection(code) {
    return native.statusIsRedirection(statusCode(code));
  },
});

/** The HTTP version an exchange used, spelled as the Python package (and
 * httpx) spells it. */
export const Version = Object.freeze({ HTTP11: "HTTP/1.1", HTTP2: "HTTP/2", HTTP3: "HTTP/3" });

const VERSIONS = new Map([
  [constant("VERSION_HTTP11"), Version.HTTP11],
  [constant("VERSION_HTTP2"), Version.HTTP2],
  [constant("VERSION_HTTP3"), Version.HTTP3],
]);

/** Which HTTP version a client speaks: `"auto"` negotiates by ALPN (HTTP/2
 * over TLS where the server offers it, HTTP/1.1 otherwise). */
export const Protocol = Object.freeze({ AUTO: "auto", HTTP1: "http1", HTTP2: "http2", HTTP3: "http3" });

const PROTOCOLS = new Map([
  [Protocol.AUTO, constant("PROTOCOL_AUTO")],
  [Protocol.HTTP1, constant("PROTOCOL_HTTP1")],
  [Protocol.HTTP2, constant("PROTOCOL_HTTP2")],
  [Protocol.HTTP3, constant("PROTOCOL_HTTP3")],
]);

/** What a server asks of a client's certificate. */
export const ClientAuth = Object.freeze({ NONE: "none", OPTIONAL: "optional", REQUIRED: "required" });

const CLIENT_AUTHS = new Map([
  [ClientAuth.NONE, constant("CLIENT_AUTH_NONE")],
  [ClientAuth.OPTIONAL, constant("CLIENT_AUTH_OPTIONAL")],
  [ClientAuth.REQUIRED, constant("CLIENT_AUTH_REQUIRED")],
]);

/** One of the string values of `enumeration`, named `name`. */
function oneOf(name, value, values) {
  if (typeof value !== "string") {
    throw new TypeError(`${name} is one of ${[...values.keys()].join(", ")}, not ${describe(value)}`);
  }
  if (!values.has(value)) {
    throw new RangeError(`${name} is one of ${[...values.keys()].join(", ")}, not ${JSON.stringify(value)}`);
  }
  return value;
}

function schemeOf(code) {
  return code === constant("SCHEME_HTTPS") ? "https" : "http";
}

// ---- fields ----

/** A field value as octets: bytes as they are (copied), a string as
 * ISO-8859-1, which is what RFC 9110 section 5.5 says a value's characters
 * are. */
function valueOctets(value) {
  if (typeof value === "string") {
    const out = new Uint8Array(value.length);
    for (let i = 0; i < value.length; i++) {
      const c = value.charCodeAt(i);
      if (c > 0xff) {
        throw new RangeError("a field value holds characters outside ISO-8859-1; pass bytes");
      }
      out[i] = c;
    }
    return out;
  }
  if (isBytes(value)) {
    return bytes("value", value).slice();
  }
  throw new TypeError(`a field value is a string or bytes, not ${describe(value)}`);
}

/** Octets as the ISO-8859-1 string they are. */
function latin1(octets) {
  let out = "";
  for (let i = 0; i < octets.length; i += 0x2000) {
    out += String.fromCharCode.apply(null, octets.subarray(i, i + 0x2000));
  }
  return out;
}

/** The octets of `value` after the library judged `name` and `value` (kind
 * "EncodeError" for a name that is not a token or a value the wire cannot
 * carry), on a scratch list. */
function validated(name, value) {
  text("name", name);
  const octets = valueOctets(value);
  withBuilt(
    () => native.fieldsNew(),
    null,
    (h) => native.fieldsAppend(h, name, octets),
  );
  return octets;
}

/** A name as the lookups compare it. */
function key(name) {
  return text("name", name).toLowerCase();
}

let received;
let withNative;

/**
 * The fields of an HTTP message, in order, names case-insensitive: the
 * `weida-http` `Fields`, with the lookups of the Python package (and
 * `http.client`, `httpx`). Unlike WHATWG `Headers` it keeps every field as
 * it came, in order, a repeated name as many fields, never joined.
 *
 * `new Fields()` is empty; `new Fields({ accept: "*\/*" })` and
 * `new Fields([["set-cookie", "a=1"], ["set-cookie", "b=2"]])` are filled
 * from an object or from pairs (any iterable of `[name, value]`: an array, a
 * Map, a `Headers`, other Fields). Names are kept lowercased. A value is a
 * string (ISO-8859-1) or bytes; reading gives a string, `raw()` the octets.
 * `add` and `set` refuse, at the line that wrote them, what the wire cannot
 * carry (kind "EncodeError"). `add(name, value, { sensitive: true })` marks
 * a credential: it is never indexed by HTTP/2 or HTTP/3 header compression
 * and prints as `<redacted>`.
 */
export class Fields {
  /** `[name, octets, sensitive]` per field. */
  #entries = [];

  static {
    received = (pairs) => {
      const fields = new Fields();
      fields.#entries = pairs.map(([name, value]) => [name, value, false]);
      return fields;
    };
    withNative = (fields, use) => {
      if (fields === null) {
        return use(null);
      }
      const handle = native.fieldsNew();
      try {
        for (const [name, value, sensitive] of fields.#entries) {
          if (sensitive) {
            native.fieldsAppendSensitive(handle, name, value);
          } else {
            native.fieldsAppend(handle, name, value);
          }
        }
        return use(handle);
      } finally {
        native.drop(handle);
      }
    };
  }

  constructor(items = null) {
    if (items == null) {
      return;
    }
    if (items instanceof Fields) {
      this.#entries = items.#entries.slice();
      return;
    }
    const shape = "fields are an object or an iterable of [name, value] pairs";
    if (typeof items === "string" || typeof items !== "object") {
      throw new TypeError(shape);
    }
    const pairs = typeof items[Symbol.iterator] === "function" ? items : Object.entries(items);
    for (const pair of pairs) {
      if (!Array.isArray(pair) || pair.length !== 2) {
        throw new TypeError(shape);
      }
      this.add(pair[0], pair[1]);
    }
  }

  /** Adds a field after the others. */
  add(name, value, { sensitive = false } = {}) {
    const octets = validated(name, value);
    this.#entries.push([name.toLowerCase(), octets, Boolean(sensitive)]);
  }

  /** Replaces every field named `name` with one holding `value`. */
  set(name, value) {
    const octets = validated(name, value);
    const lower = name.toLowerCase();
    this.#entries = this.#entries.filter((entry) => entry[0] !== lower);
    this.#entries.push([lower, octets, false]);
  }

  /** Removes every field named `name`; whether there was one. */
  remove(name) {
    const lower = key(name);
    const kept = this.#entries.filter((entry) => entry[0] !== lower);
    const removed = kept.length !== this.#entries.length;
    this.#entries = kept;
    return removed;
  }

  /** The first value of `name`, or `fallback` (null). */
  get(name, fallback = null) {
    const lower = key(name);
    const entry = this.#entries.find((e) => e[0] === lower);
    return entry === undefined ? fallback : latin1(entry[1]);
  }

  /** Every value of `name`, in order. */
  getAll(name) {
    const lower = key(name);
    return this.#entries.filter((e) => e[0] === lower).map((e) => latin1(e[1]));
  }

  /** Whether a field named `name` is there. */
  has(name) {
    const lower = key(name);
    return this.#entries.some((e) => e[0] === lower);
  }

  /** The number of fields, repeats counted. */
  get size() {
    return this.#entries.length;
  }

  /** Every field as `[name, octets]`, in order, the octets a copy. */
  raw() {
    return this.#entries.map(([name, value]) => [name, value.slice()]);
  }

  /** An independent copy. */
  copy() {
    return new Fields(this);
  }

  /** Whether `other` holds the same fields in the same order (names and
   * octets; whether a value is sensitive is not compared). */
  equals(other) {
    if (!(other instanceof Fields) || other.#entries.length !== this.#entries.length) {
      return false;
    }
    return this.#entries.every(([name, value], i) => {
      const [otherName, otherValue] = other.#entries[i];
      return name === otherName && value.length === otherValue.length && value.every((b, j) => b === otherValue[j]);
    });
  }

  /** `[name, value]` per field, in order, the value as a string. */
  *[Symbol.iterator]() {
    for (const [name, value] of this.#entries) {
      yield [name, latin1(value)];
    }
  }

  /** The fields as text, a sensitive value as `<redacted>`. */
  toString() {
    const shown = this.#entries.map(([name, value, sensitive]) => [name, sensitive ? "<redacted>" : latin1(value)]);
    return `Fields(${JSON.stringify(shown)})`;
  }

  [Symbol.for("nodejs.util.inspect.custom")]() {
    return this.toString();
  }

  [Symbol.for("Deno.customInspect")]() {
    return this.toString();
  }
}

/** `value` as Fields for a `headers` or `trailers` option: null stays
 * null, Fields are themselves, an object or pairs are converted. */
function fieldsOf(name, value) {
  if (value == null) {
    return null;
  }
  if (value instanceof Fields) {
    return value;
  }
  try {
    return new Fields(value);
  } catch (error) {
    if (error instanceof TypeError) {
      throw new TypeError(`${name} are Fields, an object or an iterable of [name, value] pairs`);
    }
    throw error;
  }
}

// ---- URLs and addresses ----

/**
 * An absolute `http` or `https` URL, parsed by the library, immutable:
 * userinfo is refused, a fragment dropped, every octet must be visible
 * ASCII. A bad one is kind "InvalidUrl" naming the rule it broke. `scheme`
 * is `"http"` or `"https"`, `host` a name or an IP address (IPv6 without
 * brackets), `port` the URL's or the scheme's default, `pathAndQuery` starts
 * with `/`, and `authority` is what a request sends as `host` or
 * `:authority`: the host and, when it is not the scheme's default, the port.
 */
export class Url {
  constructor(input) {
    const parsed = native.urlParse(text("url", input));
    this.scheme = schemeOf(parsed.scheme);
    this.host = parsed.host;
    this.port = parsed.port;
    this.pathAndQuery = parsed.pathAndQuery;
    this.authority = parsed.authority;
    Object.freeze(this);
  }

  /** The same as the constructor, named as the Rust `Url::parse`. */
  static parse(input) {
    return new Url(input);
  }

  toString() {
    return `${this.scheme}://${this.authority}${this.pathAndQuery}`;
  }

  toJSON() {
    return this.toString();
  }

  /** Whether `other` is a Url of the same text. */
  equals(other) {
    return other instanceof Url && other.toString() === this.toString();
  }
}

/** A URL argument as the text the ABI takes: a string, a Url, or a WHATWG
 * URL (its `href`). */
function urlText(url) {
  if (typeof url === "string") {
    return text("url", url);
  }
  if (url instanceof Url) {
    return url.toString();
  }
  if (url instanceof URL) {
    return url.href;
  }
  throw new TypeError(`url is a string, a Url or a URL, not ${describe(url)}`);
}

/**
 * Where a listener bound, immutable: `host` (an IP address, IPv6 without
 * brackets) and `port` (the one the OS picked for port 0). A bind takes one
 * as its address too, as it takes `"ip:port"` text.
 */
export class Address {
  constructor(host, port) {
    this.host = text("host", host);
    this.port = integer("port", port, U16);
    Object.freeze(this);
  }

  /** The Address of `ip:port` or `[v6]:port` text. */
  static parse(input) {
    const at = text("address", input).lastIndexOf(":");
    if (at < 0) {
      throw new RangeError(`${JSON.stringify(input)} is not ip:port`);
    }
    let host = input.slice(0, at);
    if (host.startsWith("[") && host.endsWith("]")) {
      host = host.slice(1, -1);
    }
    const port = Number(input.slice(at + 1));
    return new Address(host, Number.isInteger(port) ? port : Number.NaN);
  }

  /** `ip:port`, an IPv6 host in brackets: the text a bind takes. */
  toString() {
    return this.host.includes(":") ? `[${this.host}]:${this.port}` : `${this.host}:${this.port}`;
  }

  toJSON() {
    return this.toString();
  }
}

/** A bind address as the `ip:port` text the ABI takes. */
function addressText(address) {
  if (typeof address === "string") {
    return text("address", address);
  }
  if (address instanceof Address) {
    return address.toString();
  }
  const shape = "address is 'ip:port' text or an Address ({ host, port })";
  if (address === null || typeof address !== "object") {
    throw new TypeError(shape);
  }
  const { host, port } = address;
  if (typeof host !== "string" || typeof port !== "number" || !Number.isInteger(port)) {
    throw new TypeError(shape);
  }
  return new Address(host, port).toString();
}

/** The Address a bind op reported. */
function bound(raw) {
  return raw.address === null ? new Address("", raw.port) : new Address(Address.parse(raw.address).host, raw.port);
}

// ---- limits, TLS and options ----

/**
 * What this side accepts from its peer, immutable: bounds that hold back a
 * peer that sends too much. Every bound is the recipient's own; there is no
 * way to switch one off. null is the library's default (`DEFAULT_MAX_*`).
 * `maxHeadBytes`: the largest head, field section or trailer section, in
 * bytes. `maxFields`: fields in one section. `maxChunkLine`: the largest
 * HTTP/1.1 chunk-size line. `maxFrameSize`: the largest HTTP/2 frame
 * payload, 16 384 to 16 777 215 (checked when the options are built).
 */
export class Limits {
  constructor(options = {}) {
    const o = optionsOf(options, ["maxHeadBytes", "maxFields", "maxChunkLine", "maxFrameSize"], "Limits");
    this.maxHeadBytes = optionalInteger("maxHeadBytes", o.maxHeadBytes, U64);
    this.maxFields = optionalInteger("maxFields", o.maxFields, U64);
    this.maxChunkLine = optionalInteger("maxChunkLine", o.maxChunkLine, U64);
    this.maxFrameSize = optionalInteger("maxFrameSize", o.maxFrameSize, U32);
    Object.freeze(this);
  }
}

function buildLimits(l) {
  return configured(native.limitsNew(), (h) => {
    for (const [value, setter] of [
      [l.maxHeadBytes, native.limitsSetMaxHeadBytes],
      [l.maxFields, native.limitsSetMaxFields],
      [l.maxChunkLine, native.limitsSetMaxChunkLine],
      [l.maxFrameSize, native.limitsSetMaxFrameSize],
    ]) {
      if (value !== null) {
        setter(h, value);
      }
    }
  });
}

/** An identity `{ cert, key }`, checked: `cert` PEM bytes, an
 * X509Certificate or an array of them, `key` PEM bytes or a private
 * KeyObject. */
function identityOf(value) {
  if (value === null || typeof value !== "object" || isBytes(value) || Array.isArray(value)) {
    throw new TypeError("identity is { cert, key }");
  }
  const { cert, key: privateKey } = optionsOf(value, ["cert", "key"], "identity");
  certPem(cert);
  keyPem(privateKey);
  return Object.freeze({ cert, key: privateKey });
}

/** Trust anchors as a frozen array: one anchor or an array of them. */
function anchorsOf(name, value) {
  const anchors = value == null ? [] : Array.isArray(value) ? value : [value];
  for (const anchor of anchors) {
    if (!isAnchor(anchor)) {
      throw new TypeError(`${name} is PEM bytes, an X509Certificate, a path, or an array of those`);
    }
    if (typeof anchor === "string") {
      text(name, anchor);
    } else if (anchor instanceof URL) {
      fileURLToPath(anchor);
    }
  }
  return Object.freeze([...anchors]);
}

/**
 * The client side of TLS, immutable: what a server's certificate must
 * chain to, an optional client certificate, and whether to verify at all.
 * `ca` is PEM bytes, an X509Certificate, the path of a PEM file (a string or
 * a file: URL, read when the options are built, which is at construction of
 * the ClientOptions), or an array of those. `identity` is an optional client
 * certificate `{ cert, key }`. The name the certificate must carry is the
 * host of each URL: there is no `serverName`. `verify: false` accepts any
 * certificate: it exists for a test against a throwaway certificate.
 * Verifying with no `ca` is refused where the options are built (kind
 * "Tls"), because it could only fail every handshake.
 */
export class ClientTls {
  constructor(options = {}) {
    const o = optionsOf(options, ["ca", "identity", "verify"], "ClientTls");
    this.ca = anchorsOf("ca", o.ca);
    this.identity = o.identity == null ? null : identityOf(o.identity);
    this.verify = o.verify === undefined ? true : Boolean(o.verify);
    Object.freeze(this);
  }
}

function buildClientTls(t) {
  return configured(native.tlsClientNew(), (h) => {
    for (const anchor of t.ca) {
      if (typeof anchor === "string") {
        native.tlsClientAddAnchorsPath(h, anchor);
      } else if (anchor instanceof URL) {
        native.tlsClientAddAnchorsPath(h, fileURLToPath(anchor));
      } else {
        native.tlsClientAddAnchorsPem(h, certPem(anchor));
      }
    }
    if (t.identity !== null) {
      native.tlsClientSetIdentityPem(h, certPem(t.identity.cert), keyPem(t.identity.key));
    }
    native.tlsClientSetVerify(h, t.verify ? constant("TLS_VERIFY_PEER") : constant("TLS_VERIFY_NONE"));
  });
}

/**
 * The server side of TLS, immutable: the certificate it presents, and what
 * it asks of a client's. `identity` is `{ cert, key }`: the chain, leaf
 * first, as PEM bytes, an X509Certificate or an array of them, and its key
 * as PEM bytes or a private KeyObject. `clientCa` is what a client's
 * certificate must chain to (PEM bytes, an X509Certificate, the path of a
 * PEM file, read here, or an array of those) and `clientAuth` a
 * `ClientAuth`: `"none"` (the default) asks for no certificate,
 * `"optional"` verifies one when presented, `"required"` requires one; the
 * last two need a `clientCa`.
 */
export class ServerTls {
  constructor(identity, options = {}) {
    const o = optionsOf(options, ["clientCa", "clientAuth"], "ServerTls");
    this.identity = identityOf(identity);
    this.clientCa = Object.freeze(
      anchorsOf("clientCa", o.clientCa).map((anchor) =>
        typeof anchor === "string" || anchor instanceof URL
          ? new Uint8Array(readFileSync(anchor instanceof URL ? fileURLToPath(anchor) : anchor))
          : certPem(anchor),
      ),
    );
    this.clientAuth = oneOf("clientAuth", o.clientAuth ?? ClientAuth.NONE, CLIENT_AUTHS);
    Object.freeze(this);
  }
}

function buildServerTls(t) {
  return configured(native.tlsServerNew(), (h) => {
    native.tlsServerSetIdentityPem(h, certPem(t.identity.cert), keyPem(t.identity.key));
    for (const anchor of t.clientCa) {
      native.tlsServerAddClientAnchorsPem(h, anchor);
    }
    native.tlsServerSetClientAuth(h, CLIENT_AUTHS.get(t.clientAuth));
  });
}

function limitsOf(value) {
  if (value != null && !(value instanceof Limits)) {
    throw new TypeError("limits is a Limits");
  }
  return value ?? null;
}

const CLIENT_OPTIONS = [
  "tls",
  "protocol",
  "connectTimeoutMs",
  "idleTimeoutMs",
  "maxIdlePerOrigin",
  "maxResolvedAddresses",
  "streamWindow",
  "connectionWindow",
  "limits",
];

/**
 * How a client connects and what it accepts, immutable. null for a setting
 * is the library's default (a 10 s connect timeout, 90 s idle timeout, 4
 * idle connections per origin, 8 addresses, a 1 MiB stream window and a 4
 * MiB connection window, `"auto"`, no TLS). `tls` is a ClientTls; without
 * it an `https` URL is refused (kind "Configuration"). `connectTimeoutMs`
 * covers the name lookup, the TCP connect and the TLS or QUIC handshake
 * together; there is no request timeout (the caller's is a `signal`).
 * `idleTimeoutMs` is how long an idle HTTP/1.1 connection is kept for
 * reuse.
 *
 * Every refusal happens at construction: the library validates the
 * options, a zero count or a window outside 1 to 2^31 - 1 is kind
 * "Configuration" naming the option, and TLS terms it cannot use are kind
 * "Tls".
 */
export class ClientOptions {
  constructor(options = {}) {
    const o = optionsOf(options, CLIENT_OPTIONS, "ClientOptions");
    if (o.tls != null && !(o.tls instanceof ClientTls)) {
      throw new TypeError("tls is a ClientTls");
    }
    this.tls = o.tls ?? null;
    this.protocol = o.protocol == null ? null : oneOf("protocol", o.protocol, PROTOCOLS);
    this.connectTimeoutMs = duration("connectTimeoutMs", o.connectTimeoutMs);
    this.idleTimeoutMs = duration("idleTimeoutMs", o.idleTimeoutMs);
    this.maxIdlePerOrigin = optionalInteger("maxIdlePerOrigin", o.maxIdlePerOrigin, U64);
    this.maxResolvedAddresses = optionalInteger("maxResolvedAddresses", o.maxResolvedAddresses, U64);
    this.streamWindow = optionalInteger("streamWindow", o.streamWindow, U32);
    this.connectionWindow = optionalInteger("connectionWindow", o.connectionWindow, U32);
    this.limits = limitsOf(o.limits);
    Object.freeze(this);
    withBuilt(buildClientOptions, this, (h) => native.clientOptionsValidate(h));
  }
}

function buildClientOptions(o) {
  return configured(native.clientOptionsNew(), (h) => {
    if (o.tls !== null) {
      withBuilt(buildClientTls, o.tls, (t) => native.clientOptionsSetTls(h, t));
    }
    if (o.protocol !== null) {
      native.clientOptionsSetProtocol(h, PROTOCOLS.get(o.protocol));
    }
    if (o.connectTimeoutMs !== null) {
      native.clientOptionsSetConnectTimeoutMs(h, millis("connectTimeoutMs", o.connectTimeoutMs));
    }
    if (o.idleTimeoutMs !== null) {
      native.clientOptionsSetIdleTimeoutMs(h, millis("idleTimeoutMs", o.idleTimeoutMs));
    }
    for (const [value, setter] of [
      [o.maxIdlePerOrigin, native.clientOptionsSetMaxIdlePerOrigin],
      [o.maxResolvedAddresses, native.clientOptionsSetMaxResolvedAddresses],
      [o.streamWindow, native.clientOptionsSetStreamWindow],
      [o.connectionWindow, native.clientOptionsSetConnectionWindow],
    ]) {
      if (value !== null) {
        setter(h, value);
      }
    }
    if (o.limits !== null) {
      withBuilt(buildLimits, o.limits, (l) => native.clientOptionsSetLimits(h, l));
    }
  });
}

const SERVER_OPTIONS = [
  "maxConnections",
  "acceptQueue",
  "maxConcurrentStreams",
  "headerTimeoutMs",
  "idleTimeoutMs",
  "closeTimeoutMs",
  "streamWindow",
  "connectionWindow",
  "limits",
];

/**
 * How a server serves and what it accepts, immutable. null for a setting is
 * the library's default (1024 connections, an accept queue of 64, 100
 * concurrent HTTP/2 streams, a 10 s header timeout, a 60 s idle timeout, a
 * 5 s close timeout, a 1 MiB stream window and a 4 MiB connection window).
 * `headerTimeoutMs` is how long an HTTP/1.1 head, an HTTP/2 preface, or a
 * TLS or QUIC handshake may take; `idleTimeoutMs` how long a connection may
 * sit idle between requests; `closeTimeoutMs` how long `Server.close` waits
 * for exchanges in flight. Every refusal happens at construction, as in
 * ClientOptions.
 */
export class ServerOptions {
  constructor(options = {}) {
    const o = optionsOf(options, SERVER_OPTIONS, "ServerOptions");
    this.maxConnections = optionalInteger("maxConnections", o.maxConnections, U64);
    this.acceptQueue = optionalInteger("acceptQueue", o.acceptQueue, U64);
    this.maxConcurrentStreams = optionalInteger("maxConcurrentStreams", o.maxConcurrentStreams, U32);
    this.headerTimeoutMs = duration("headerTimeoutMs", o.headerTimeoutMs);
    this.idleTimeoutMs = duration("idleTimeoutMs", o.idleTimeoutMs);
    this.closeTimeoutMs = duration("closeTimeoutMs", o.closeTimeoutMs);
    this.streamWindow = optionalInteger("streamWindow", o.streamWindow, U32);
    this.connectionWindow = optionalInteger("connectionWindow", o.connectionWindow, U32);
    this.limits = limitsOf(o.limits);
    Object.freeze(this);
    withBuilt(buildServerOptions, this, (h) => native.serverOptionsValidate(h));
  }
}

function buildServerOptions(o) {
  return configured(native.serverOptionsNew(), (h) => {
    for (const [value, setter] of [
      [o.maxConnections, native.serverOptionsSetMaxConnections],
      [o.acceptQueue, native.serverOptionsSetAcceptQueue],
      [o.maxConcurrentStreams, native.serverOptionsSetMaxConcurrentStreams],
      [o.streamWindow, native.serverOptionsSetStreamWindow],
      [o.connectionWindow, native.serverOptionsSetConnectionWindow],
    ]) {
      if (value !== null) {
        setter(h, value);
      }
    }
    for (const [value, name, setter] of [
      [o.headerTimeoutMs, "headerTimeoutMs", native.serverOptionsSetHeaderTimeoutMs],
      [o.idleTimeoutMs, "idleTimeoutMs", native.serverOptionsSetIdleTimeoutMs],
      [o.closeTimeoutMs, "closeTimeoutMs", native.serverOptionsSetCloseTimeoutMs],
    ]) {
      if (value !== null) {
        setter(h, millis(name, value));
      }
    }
    if (o.limits !== null) {
      withBuilt(buildLimits, o.limits, (l) => native.serverOptionsSetLimits(h, l));
    }
  });
}

// ---- the context ----

/**
 * A context owning a reactor of `workerThreads` threads (one per core by
 * default). The reactor is the library's: no JavaScript event loop drives
 * it. It shuts down in the background once the context and every client,
 * server and operation made from it are gone, so dropping the context first
 * is fine. A Client or Server made without one owns a reactor of its own;
 * pass one to several to share it.
 */
export class Context extends Handle {
  constructor(options = {}) {
    super();
    const o = optionsOf(options, ["workerThreads"], "Context");
    const threads =
      o.workerThreads == null ? defaultThreads() : integer("workerThreads", o.workerThreads, U64, 1);
    init(this, native.contextOwned(threads));
  }

  /** The same as the constructor, named. */
  static owned(workerThreads = null) {
    return new Context({ workerThreads });
  }

  /** Always throws kind "Runtime": libweida_http owns its reactor and has no
   * constructor that joins an ambient one. Kept so a caller that tried it
   * learns why. */
  static current() {
    throw failure("ERUNTIME", "there is no ambient reactor: a Context owns its own");
  }

  /** A second context on `other`'s reactor (the same handle: dropping
   * either drops it). */
  static sharing(other) {
    return init(Object.create(Context.prototype), handleOf(other, Context));
  }
}

/** Makes `object` the owner of what `make(context handle)` returns, on
 * `context` or, without one, on a reactor of its own: the native object
 * holds the reactor (R13), so the context made here is dropped at once. */
function onContext(object, context, make) {
  if (context != null && !(context instanceof Context)) {
    throw new TypeError("context is a Context");
  }
  const own = context == null ? new Context() : null;
  try {
    return init(object, make((own ?? context)[HANDLE]));
  } finally {
    own?.drop();
  }
}

// ---- bodies ----

const BODY = Symbol("weida-http.body");

/** The body of a response or an exchange, taken on first use. */
function bodyOf(owner, take) {
  if (owner[BODY] === undefined) {
    owner[BODY] = adopt(Body, take(owner[HANDLE]));
  }
  return owner[BODY];
}

/**
 * A body that arrives, a stream of Uint8Array chunks: `for await (const
 * chunk of body)`, `await body.recv()`, or `await body.read(max)` for the
 * rest of it under a cap. The stream ends when the body does, and a failure
 * of the transport or the peer throws the HttpError of it. An aborted
 * receive loses nothing: the next one gets the chunk. A read that fails or
 * is aborted leaves the body unusable.
 */
export class Body extends Handle {
  constructor() {
    super();
    noConstructor("Body", "Response.body or Exchange.body");
  }

  /** The next chunk, or null once the body ended. */
  async recv({ signal } = {}) {
    const handle = this[HANDLE];
    return call(
      this,
      () => native.bodyReaderChunk(handle),
      () => native.bodyReaderFd(handle),
      signal,
    );
  }

  /**
   * The rest of the body, collected under the cap `max` bytes (a number or
   * a BigInt); null asks for no cap by name, and leaving it out is a
   * TypeError. A body that is, or turns out to be, longer throws kind
   * "TooLarge" with `max` the cap, from a declared length before anything
   * is read. The chunks already received are not part of it.
   */
  async read(max, { signal } = {}) {
    if (max === undefined) {
      throw new TypeError("read takes a cap: a number of bytes, or null for none");
    }
    const cap = max === null ? U64 : integer("max", max, U64);
    const handle = this[HANDLE];
    try {
      return await op(
        this,
        () => native.bodyReaderCollect(handle, cap),
        native.bodyReaderCollectOpWait,
        native.bodyReaderCollectOpFd,
        signal,
      );
    } catch (error) {
      if (error instanceof HttpError && error.kind === "TooLarge") {
        error.max = cap;
      }
      throw error;
    }
  }

  /** The length the sender declared, or null where it declared none: a
   * number, or a BigInt past Number.MAX_SAFE_INTEGER. */
  get contentLength() {
    return native.bodyReaderContentLength(this[HANDLE]);
  }

  /** The trailer fields once the body ended, null before that; a body that
   * ended with none (a chunked one with an empty trailer section) has empty
   * Fields. */
  get trailers() {
    const pairs = native.bodyReaderTrailers(this[HANDLE]);
    return pairs === null ? null : received(pairs);
  }

  /** The body as a WHATWG ReadableStream of its chunks; cancelling the
   * stream drops the body. */
  stream() {
    return new ReadableStream({
      pull: async (controller) => {
        const chunk = await this.recv();
        if (chunk === null) {
          controller.close();
        } else {
          controller.enqueue(chunk);
        }
      },
      cancel: () => {
        this.drop();
      },
    });
  }

  async *[Symbol.asyncIterator]() {
    for (let chunk = await this.recv(); chunk !== null; chunk = await this.recv()) {
      yield chunk;
    }
  }
}

/** What a Response and an Exchange share: a body taken once, on first use,
 * and `read` and iteration over it. */
class Message extends Handle {
  /** The declared length of the body; see `Body.contentLength`. */
  get contentLength() {
    return this.body.contentLength;
  }

  /** The trailer fields of the body; see `Body.trailers`. */
  get trailers() {
    return this.body.trailers;
  }

  /** The whole body under the cap `max`; see `Body.read`. */
  async read(max, options = {}) {
    return this.body.read(max, options);
  }

  [Symbol.asyncIterator]() {
    return this.body[Symbol.asyncIterator]();
  }
}

/** Defines the read-only fields of a head on `object`. */
function head(object, fields) {
  for (const [name, value] of Object.entries(fields)) {
    Object.defineProperty(object, name, { value, enumerable: true });
  }
  return object;
}

// ---- the client ----

/**
 * What a request yields: `status` (a number), `version` (a Version),
 * `headers` (Fields), copied out when it arrived, and the body, which is
 * `for await (const chunk of response)` or `await response.read(max)`.
 * `response.body` is the Body itself, and `contentLength` and `trailers`
 * are its. Dropping a response whose body was not taken drops the body,
 * which tells the connection the caller is not reading it.
 */
export class Response extends Message {
  constructor() {
    super();
    noConstructor("Response", "Client.request()");
  }

  /** The body, a stream of chunks; taken on first use. */
  get body() {
    return bodyOf(this, native.responseTakeBody);
  }
}

function response(handle) {
  return head(adopt(Response, handle), {
    status: native.responseStatus(handle),
    version: VERSIONS.get(native.responseVersion(handle)),
    headers: received(native.responseFields(handle)),
  });
}

/**
 * A request whose body the caller writes, in parts, then finishes. Writes
 * run in order. Dropping it unfinished abandons the request; a write or a
 * finish that fails or is aborted leaves the request unusable.
 */
export class OpenRequest extends Handle {
  constructor() {
    super();
    noConstructor("OpenRequest", "Client.open()");
  }

  /** Sends `data` (bytes) as the next part of the body, resolving once it
   * reached the connection, which waits while the connection has no room:
   * the backpressure. */
  async write(data, { signal } = {}) {
    const part = bytes("data", data);
    const handle = this[HANDLE];
    await op(
      this,
      () => native.openRequestWrite(handle, part),
      native.openRequestWriteOpWait,
      native.openRequestWriteOpFd,
      signal,
    );
  }

  /** Ends the body, with `trailers` where given, and resolves with the
   * response. The request is spent. */
  async finish(options = {}) {
    const o = callOptions(options, ["trailers", "signal"], "finish");
    const trailers = fieldsOf("trailers", o.trailers);
    const handle = this[HANDLE];
    const done = await op(
      this,
      () =>
        trailers === null
          ? native.openRequestFinish(handle)
          : withNative(trailers, (t) => native.openRequestFinishWithTrailers(handle, t)),
      native.openRequestFinishOpWait,
      native.openRequestFinishOpFd,
      o.signal,
    );
    return response(done);
  }
}

/**
 * An HTTP client: requests to any origin over pooled connections. It
 * follows no redirects and stores no cookies: a 3xx is returned to the
 * caller. `new Client()` runs on a reactor of its own; `new Client(options,
 * { context })` takes ClientOptions and shares a context's reactor.
 */
export class Client extends Handle {
  constructor(options = null, how = {}) {
    super();
    if (options != null && !(options instanceof ClientOptions)) {
      throw new TypeError("options is a ClientOptions");
    }
    const { context } = optionsOf(how, ["context"], "Client");
    onContext(this, context, (ctx) =>
      options == null
        ? native.clientNew(ctx, null)
        : withBuilt(buildClientOptions, options, (o) => native.clientNew(ctx, o)),
    );
  }

  /**
   * Sends a request with a complete body and resolves with the response,
   * once its head arrived. `method` is a token (`"GET"`, `Method.POST`, any
   * other), `url` an absolute `http` or `https` URL (a string, a Url or a
   * URL), `headers` Fields, an object or `[name, value]` pairs, `body` bytes
   * (null: none; a string is refused).
   *
   * A 3xx or a 4xx is a response, not an error. A method that is not a
   * token is kind "EncodeError", a URL the client cannot request
   * "InvalidUrl", `https` with no TLS terms in the options "Configuration",
   * and a connection that cannot be made "Io" or "Timeout".
   */
  async request(method, url, options = {}) {
    const o = callOptions(options, ["headers", "body", "signal"], "request");
    text("method", method);
    const target = urlText(url);
    const headers = fieldsOf("headers", o.headers);
    const body = o.body == null ? null : bytes("body", o.body);
    const handle = this[HANDLE];
    const done = await op(
      this,
      () => withNative(headers, (h) => native.clientRequest(handle, method, target, h, body)),
      native.clientRequestOpWait,
      native.clientRequestOpFd,
      o.signal,
    );
    return response(done);
  }

  /** Starts a request whose body the caller writes: resolves with an
   * OpenRequest. Without a `content-length` field the body is chunked on
   * HTTP/1.1. */
  async open(method, url, options = {}) {
    const o = callOptions(options, ["headers", "signal"], "open");
    text("method", method);
    const target = urlText(url);
    const headers = fieldsOf("headers", o.headers);
    const handle = this[HANDLE];
    const done = await op(
      this,
      () => withNative(headers, (h) => native.clientOpen(handle, method, target, h)),
      native.clientOpenOpWait,
      native.clientOpenOpFd,
      o.signal,
    );
    return adopt(OpenRequest, done);
  }
}

// ---- the server ----

/**
 * The body of a response being sent, in parts, then finished. Its
 * operations run in order. Writing more than a declared `content-length`,
 * finishing short of it, or dropping the writer unfinished aborts the
 * message: on HTTP/1.1 the connection is closed, on HTTP/2 and HTTP/3 the
 * stream is reset, so the peer sees an incomplete message rather than a
 * complete wrong one.
 */
export class BodyWriter extends Handle {
  constructor() {
    super();
    noConstructor("BodyWriter", "Exchange.respondStream()");
  }

  /** Sends `data` (bytes) as the next part of the body, resolving once it
   * reached the connection (waiting while there is no room or, on HTTP/2
   * and HTTP/3, no flow-control credit). */
  async write(data, { signal } = {}) {
    const part = bytes("data", data);
    const handle = this[HANDLE];
    await op(
      this,
      () => native.bodyWriterWrite(handle, part),
      native.bodyWriterWriteOpWait,
      native.bodyWriterWriteOpFd,
      signal,
    );
  }

  /** Ends the body, with `trailers` where given. The writer is spent. */
  async finish(options = {}) {
    const o = callOptions(options, ["trailers", "signal"], "finish");
    const trailers = fieldsOf("trailers", o.trailers);
    const handle = this[HANDLE];
    await op(
      this,
      () =>
        trailers === null
          ? native.bodyWriterFinish(handle)
          : withNative(trailers, (t) => native.bodyWriterFinishWithTrailers(handle, t)),
      native.bodyWriterFinishOpWait,
      native.bodyWriterFinishOpFd,
      o.signal,
    );
  }
}

/** Starts `start(responder)` on the exchange's responder, taken once (kind
 * "Closed" the second time) and dropped at once: the op holds what it
 * answers with. */
function responding(exchange, start) {
  const responder = native.exchangeTakeResponder(exchange[HANDLE]);
  try {
    return start(responder);
  } finally {
    native.drop(responder);
  }
}

/**
 * One request a server accepted, its head copied out when it arrived:
 * `method`, `scheme` (`"http"` or `"https"`), `authority`, `path` (the path
 * and query, starting with `/`), `version`, `peer` (the client's address as
 * `ip:port` text) and `headers` (no pseudo-fields, no `host`). Its body is
 * taken once and streams; it is answered once. Dropping an exchange that
 * was not answered answers `500 Internal Server Error` and, on HTTP/1.1,
 * closes the connection.
 */
export class Exchange extends Message {
  constructor() {
    super();
    noConstructor("Exchange", "Server.accept()");
  }

  /** The request body, a stream of chunks; taken on first use. */
  get body() {
    return bodyOf(this, native.exchangeTakeBody);
  }

  /** Answers with a whole response: `content-length` is set from `body`
   * (bytes; null is empty), and this resolves once the response reached the
   * connection. A status the library refuses (kind "ProtocolError") fails
   * the call and spends the exchange, as does a body on a 204 or 304. */
  async respond(status, options = {}) {
    const o = callOptions(options, ["headers", "body", "signal"], "respond");
    const code = integer("status", status, U16);
    const headers = fieldsOf("headers", o.headers);
    const body = o.body == null ? null : bytes("body", o.body);
    await op(
      this,
      () =>
        responding(this, (r) => withNative(headers, (h) => native.responderRespondBytes(r, code, h, body))),
      native.responderRespondBytesOpWait,
      native.responderRespondBytesOpFd,
      o.signal,
    );
  }

  /** Sends the response head and resolves with a BodyWriter for the body.
   * With a `content-length` field the body must be exactly that long;
   * without one it is chunked, and may end with trailers. */
  async respondStream(status, options = {}) {
    const o = callOptions(options, ["headers", "signal"], "respondStream");
    const code = integer("status", status, U16);
    const headers = fieldsOf("headers", o.headers);
    const writer = await op(
      this,
      () => responding(this, (r) => withNative(headers, (h) => native.responderRespond(r, code, h))),
      native.responderRespondOpWait,
      native.responderRespondOpFd,
      o.signal,
    );
    return adopt(BodyWriter, writer);
  }
}

function exchange(handle) {
  return head(adopt(Exchange, handle), {
    method: native.exchangeMethod(handle),
    scheme: schemeOf(native.exchangeScheme(handle)),
    authority: native.exchangeAuthority(handle),
    path: native.exchangePath(handle),
    version: VERSIONS.get(native.exchangeVersion(handle)),
    peer: native.exchangePeer(handle),
    headers: received(native.exchangeFields(handle)),
  });
}

/**
 * An HTTP server: bound to listeners, it hands out one Exchange per
 * request, pulled with `accept()` or `for await (const exchange of
 * server)`, which ends once `close()` has been called. `new Server()` runs
 * on a reactor of its own; `new Server(options, { context })` takes
 * ServerOptions and shares a context's reactor. Dropping it drops this
 * reference: listeners and connections end with the last one, so `close()`
 * first to let exchanges in flight finish.
 */
export class Server extends Handle {
  constructor(options = null, how = {}) {
    super();
    if (options != null && !(options instanceof ServerOptions)) {
      throw new TypeError("options is a ServerOptions");
    }
    const { context } = optionsOf(how, ["context"], "Server");
    onContext(this, context, (ctx) =>
      options == null
        ? native.serverNew(ctx, null)
        : withBuilt(buildServerOptions, options, (o) => native.serverNew(ctx, o)),
    );
  }

  /** Serves plain HTTP/1.1 on `address` (`"ip:port"` text or an Address;
   * port 0 picks one) and resolves with the Address bound. A name that is
   * not an IP address is kind "InvalidArgument". */
  async bindTcp(address, { signal } = {}) {
    const where = addressText(address);
    const handle = this[HANDLE];
    return bound(
      await op(
        this,
        () => native.serverBindTcp(handle, where),
        native.serverBindTcpOpWait,
        native.serverBindTcpOpFd,
        signal,
      ),
    );
  }

  /** Serves HTTPS on `address`: HTTP/1.1 and HTTP/2 by ALPN. */
  async bindTls(address, tls, { signal } = {}) {
    return this.#bindSecured(address, tls, native.serverBindTls, native.serverBindTlsOpWait, native.serverBindTlsOpFd, signal);
  }

  /** Serves HTTP/3 on UDP `address` (TLS 1.3 only). */
  async bindQuic(address, tls, { signal } = {}) {
    return this.#bindSecured(address, tls, native.serverBindQuic, native.serverBindQuicOpWait, native.serverBindQuicOpFd, signal);
  }

  async #bindSecured(address, tls, start, waitOf, fdOf, signal) {
    const where = addressText(address);
    if (!(tls instanceof ServerTls)) {
      throw new TypeError("tls is a ServerTls");
    }
    const handle = this[HANDLE];
    return bound(
      await op(
        this,
        () => withBuilt(buildServerTls, tls, (t) => start(handle, where, t)),
        waitOf,
        fdOf,
        signal,
      ),
    );
  }

  /** The next exchange. Throws kind "ConnectionClosed" once `close` began.
   * An aborted accept loses nothing: the next one gets the exchange. */
  async accept({ signal } = {}) {
    const handle = this[HANDLE];
    return exchange(
      await call(
        this,
        () => native.serverAccept(handle),
        () => native.serverFd(handle),
        signal,
      ),
    );
  }

  /** Stops accepting, lets the exchanges in flight finish within the
   * options' `closeTimeoutMs`, then drops the rest. */
  async close({ signal } = {}) {
    const handle = this[HANDLE];
    await op(this, () => native.serverClose(handle), native.serverCloseOpWait, native.serverCloseOpFd, signal);
  }

  async *[Symbol.asyncIterator]() {
    for (;;) {
      let next;
      try {
        next = await this.accept();
      } catch (error) {
        if (error instanceof HttpError && error.kind === "ConnectionClosed") {
          return;
        }
        throw error;
      }
      yield next;
    }
  }
}
