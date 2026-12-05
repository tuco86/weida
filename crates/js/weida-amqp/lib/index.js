// weida-amqp: an AMQP 1.0 client for JavaScript, over the Node-API addon of
// libweida_amqp, the C ABI of the Rust `weida-amqp` client
// (docs/libraries/amqp-js.md). The API is the Python package `weida_amqp`'s
// in JavaScript idiom: `connect`, a Connection, its Sessions and their
// Links; immutable values a caller builds (Message, Source, Target,
// TlsClient) and reads (Delivery, Outcome, Credit, Windows, Negotiated); the
// small AMQP codec for what the library carries as encoded bytes (encode,
// decode, AmqpSymbol, Described, Uuid); and one error class, AmqpError,
// whose `kind` is the Python package's exception class name.
//
// Three things this surface insists on, as Python's does: `await
// link.send(...)` resolves with the delivery's terminal state (an Outcome,
// what the receiver committed to), not with "the octets left"; credit is
// granted explicitly (`grantCredit(n)`, and nothing arrives before it); and
// the answering attach is data (`negotiated()`).
//
// Every method that waits returns a Promise and takes an optional last
// `{ signal }`; `AbortSignal.timeout(ms)` is the timeout. Aborting an
// operation drops it, which cancels it in the library; an aborted receive
// loses nothing. A dropped object throws AmqpError kind "HandleClosed"
// (WEIDA_AMQP_ECLOSED) without calling C. Durations are milliseconds.
import { AmqpSymbol, Described, Uuid, decode, encode } from "./amqp-value.js";
import { AmqpError, CONDITIONS, configuration } from "./errors.js";
import native, { libraryPath as LIBRARY_PATH } from "./native.js";
import {
  bytes,
  configured,
  integer,
  millis,
  optionalInteger,
  optionalText,
  optionsOf,
  text,
  withBuilt,
} from "./shared/convert.js";
import { HANDLE, Handle, adopt, noConstructor } from "./shared/handle.js";
import { call, op } from "./shared/wait.js";
import {
  CONNECTION_STATES,
  Credit,
  Delivery,
  LINK_STATES,
  Message,
  Negotiated,
  Outcome,
  ROLES,
  SESSION_STATES,
  Source,
  TLS_MODES,
  Target,
  TlsClient,
  U16,
  U32,
  U64,
  Windows,
  ATTACH_OPTIONS,
  buildMessage,
  buildOutcome,
  buildTls,
  choice,
  creditFrom,
  decodeMessage,
  deliveryFrom,
  linkOptions,
  nameOf,
  negotiatedFrom,
  outcomeFrom,
  sourceFrom,
  strings,
  targetFrom,
  windowsFrom,
} from "./values.js";

export {
  AmqpError,
  AmqpSymbol,
  CONDITIONS,
  Credit,
  Delivery,
  Described,
  Message,
  Negotiated,
  Outcome,
  Source,
  Target,
  TlsClient,
  Uuid,
  Windows,
  decode,
  decodeMessage,
  encode,
};

const C = native.CONSTANTS;

/** Every constant of weida_amqp.h by name (`WEIDA_AMQP_OUTCOME_ACCEPTED`,
 * ...), frozen. */
export const CONSTANTS = C;
/** The IANA port of AMQP, and of AMQP over TLS (`amqps`). */
export const PORT = C.WEIDA_AMQP_PORT;
export const SECURE_PORT = C.WEIDA_AMQP_SECURE_PORT;
/** The library's defaults, which a connect, a begin or an attach that does
 * not name a value gets. */
export const DEFAULT_MAX_FRAME_SIZE = C.WEIDA_AMQP_DEFAULT_MAX_FRAME_SIZE;
export const DEFAULT_IDLE_TIME_OUT_MS = C.WEIDA_AMQP_DEFAULT_IDLE_TIME_OUT_MS;
export const DEFAULT_CHANNEL_MAX = C.WEIDA_AMQP_DEFAULT_CHANNEL_MAX;
export const DEFAULT_HANDSHAKE_TIMEOUT_MS = C.WEIDA_AMQP_DEFAULT_HANDSHAKE_TIMEOUT_MS;
export const DEFAULT_CLOSE_BUDGET_MS = C.WEIDA_AMQP_DEFAULT_CLOSE_BUDGET_MS;
export const DEFAULT_WRITE_TIMEOUT_MS = C.WEIDA_AMQP_DEFAULT_WRITE_TIMEOUT_MS;
export const DEFAULT_MAX_RESOLVED_ADDRESSES = C.WEIDA_AMQP_DEFAULT_MAX_RESOLVED_ADDRESSES;
export const DEFAULT_WINDOW = C.WEIDA_AMQP_DEFAULT_WINDOW;
export const DEFAULT_HANDLE_MAX = C.WEIDA_AMQP_DEFAULT_HANDLE_MAX;
export const DEFAULT_MAX_MESSAGE_SIZE = C.WEIDA_AMQP_DEFAULT_MAX_MESSAGE_SIZE;
/** The longest duration an option takes (one year). */
export const MAX_TIMEOUT_MS = C.WEIDA_AMQP_MAX_TIMEOUT_MS;
/** The condition this client answers a frame on an in-range but unmapped
 * channel with. */
export const UNMAPPED_CHANNEL_CONDITION = native.unmappedChannelCondition();

/** The version of the native library this package opened, which is the
 * package's own (the loader refuses a library of another version). */
export function version() {
  return native.version();
}

/** The absolute path of the native library this package opened: the
 * libweida_full of weida-native-full when that is installed at this
 * package's version (and then the same file `weida` opened), else the
 * libweida_amqp the package carries. */
export function libraryPath() {
  return LIBRARY_PATH;
}

/** The description of a status code, either sign; "unknown error" for one
 * libweida_amqp does not define. */
export function strerror(code) {
  return native.strerror(code);
}

/** The slot of a session or a link that holds what it was made from. */
const PARENT = Symbol("weida-amqp.parent");
/** The outcomes an abandoned `settled` took, by delivery-id. */
const RESTORED = Symbol("weida-amqp.restored");

/** How long a read that answered AGAIN waits before it asks again. */
const RETRY_MS = 1;

/**
 * A read of a link or a session: the library's accessors answer AGAIN while
 * an operation of the same object runs (a link and a session take their
 * events through one lease, docs/c/amqp.md "Decisions"), instead of waiting
 * behind it, and there is no descriptor for "the operation ended". So the
 * read asks again a millisecond later until it answers, as Python's does;
 * the alternative, a failure, would turn a read that races a send into an
 * error.
 */
async function read(attempt) {
  let value = attempt();
  while (value === native.AGAIN) {
    await new Promise((resolve) => setTimeout(resolve, RETRY_MS));
    value = attempt();
  }
  return value;
}

/** A condition the addon copied out as `{ condition, description }`. */
function errorOf(raw) {
  return raw === null ? null : Object.freeze({ condition: raw.name, description: raw.description });
}

/** A condition as the text its Display has: `name` or `name: description`. */
function conditionText(raw) {
  return raw.description === null ? raw.name : `${raw.name}: ${raw.description}`;
}

// ---- connecting ----

/** The reactor of one connect: owned by the connection and everything made
 * from it, so it is dropped as soon as the connect ended. */
class Reactor extends Handle {}

const CONNECT_OPTIONS = [
  "containerId",
  "hostname",
  "maxFrameSize",
  "channelMax",
  "idleTimeOutMs",
  "saslUser",
  "saslPassword",
  "saslAnonymous",
  "saslExternal",
  "handshakeTimeoutMs",
  "workerThreads",
  "tls",
  "tlsMode",
  "tlsServerName",
  "offeredCapabilities",
  "desiredCapabilities",
  "closeBudgetMs",
  "writeTimeoutMs",
  "maxResolvedAddresses",
  "signal",
];

/** The C connection options of a connect, every value checked and the
 * library's validation run: refused where it is configured, before a socket
 * is opened. */
function connectionOptions(o) {
  const containerId = text("containerId", o.containerId ?? "weida-amqp-js");
  const hostname = optionalText("hostname", o.hostname);
  if (o.tls != null && !(o.tls instanceof TlsClient)) {
    throw new TypeError("tls is a TlsClient");
  }
  const tlsMode = o.tlsMode == null ? null : choice("a TLS mode", TLS_MODES, o.tlsMode);
  const tlsServerName = optionalText("tlsServerName", o.tlsServerName);
  const mechanisms = [
    ["ANONYMOUS", Boolean(o.saslAnonymous)],
    ["PLAIN", o.saslUser != null || o.saslPassword != null],
    ["EXTERNAL", o.saslExternal != null && o.saslExternal !== false],
  ]
    .filter(([, chosen]) => chosen)
    .map(([name]) => name);
  if (mechanisms.length > 1) {
    throw configuration(
      `${mechanisms.join(" and ")} are different SASL mechanisms; AMQP chooses one and does not negotiate: ` +
        "saslAnonymous, a user with a password, or saslExternal are two different mechanisms",
    );
  }
  const mechanism = mechanisms[0] ?? null;
  if (mechanism === "PLAIN" && (o.saslUser == null || o.saslPassword == null)) {
    throw configuration(
      `PLAIN needs both a user and a password; got user=${o.saslUser != null} password=${o.saslPassword != null}`,
    );
  }
  if (mechanism === "PLAIN") {
    text("saslUser", o.saslUser);
    text("saslPassword", o.saslPassword);
  }
  const authzid = mechanism === "EXTERNAL" && o.saslExternal !== true ? text("saslExternal", o.saslExternal) : null;
  // Zero means unset on the wire, so it means unset here: a caller writing
  // 0 asks for no idle timeout, not for one of zero milliseconds.
  const idle = o.idleTimeOutMs == null ? null : millis("idleTimeOutMs", o.idleTimeOutMs) || -1;
  const handshake = o.handshakeTimeoutMs == null ? null : millis("handshakeTimeoutMs", o.handshakeTimeoutMs);
  const budget = o.closeBudgetMs == null ? null : millis("closeBudgetMs", o.closeBudgetMs);
  const write = o.writeTimeoutMs == null ? null : millis("writeTimeoutMs", o.writeTimeoutMs);
  const offered = strings("offeredCapabilities", o.offeredCapabilities);
  const desired = strings("desiredCapabilities", o.desiredCapabilities);
  const resolved = optionalInteger("maxResolvedAddresses", o.maxResolvedAddresses, U64);
  const frame = optionalInteger("maxFrameSize", o.maxFrameSize, U32);
  const channels = optionalInteger("channelMax", o.channelMax, U16);
  return configured(native.connectionOptionsNew(containerId), (h) => {
    native.connectionOptionsSetHostname(h, hostname);
    if (frame !== null) {
      native.connectionOptionsSetMaxFrameSize(h, frame);
    }
    if (channels !== null) {
      native.connectionOptionsSetChannelMax(h, channels);
    }
    if (idle !== null) {
      native.connectionOptionsSetIdleTimeOutMs(h, idle);
    }
    if (handshake !== null) {
      native.connectionOptionsSetHandshakeTimeoutMs(h, handshake);
    }
    if (budget !== null) {
      native.connectionOptionsSetCloseBudgetMs(h, budget);
    }
    if (write !== null) {
      native.connectionOptionsSetWriteTimeoutMs(h, write);
    }
    if (resolved !== null) {
      native.connectionOptionsSetMaxResolvedAddresses(h, resolved);
    }
    for (const capability of offered) {
      native.connectionOptionsAddOfferedCapability(h, capability);
    }
    for (const capability of desired) {
      native.connectionOptionsAddDesiredCapability(h, capability);
    }
    if (mechanism === "ANONYMOUS") {
      native.connectionOptionsSetSaslAnonymous(h);
    } else if (mechanism === "PLAIN") {
      native.connectionOptionsSetSaslPlain(h, o.saslUser, o.saslPassword);
    } else if (mechanism === "EXTERNAL") {
      native.connectionOptionsSetSaslExternal(h, authzid);
    }
    if (o.tls != null) {
      withBuilt(buildTls, o.tls, (t) => native.connectionOptionsSetTls(h, t));
      if (tlsMode === null) {
        // `amqps`: TLS from the first octet, as on port 5671.
        native.connectionOptionsSetTlsMode(h, TLS_MODES.direct);
      }
    }
    if (tlsMode !== null) {
      native.connectionOptionsSetTlsMode(h, tlsMode);
    }
    if (tlsServerName !== null) {
      native.connectionOptionsSetTlsServerName(h, tlsServerName);
    }
    native.connectionOptionsValidate(h);
  });
}

/**
 * Opens a connection: the header exchange, the TLS and SASL dialogs if they
 * were asked for, and `open` on channel 0; resolves with the Connection.
 *
 * Every value is refused where it is configured rather than corrected:
 * `maxFrameSize: 511` is kind "Configuration" naming MIN-MAX-FRAME-SIZE,
 * and two SASL mechanisms at once say so, before a socket is opened.
 * `containerId` is "weida-amqp-js" by default. `idleTimeOutMs` null leaves
 * the library's default (60 s) and 0 advertises none. SASL is `saslUser`
 * with `saslPassword` (PLAIN), `saslAnonymous: true`, or `saslExternal`
 * (true, or an authorization identity). `tls` (a TlsClient) turns TLS on;
 * `tlsMode` is "direct" (`amqps`, the default with `tls`) or "layered"
 * (negotiated in-band, Part 5 section 5.2). `workerThreads` (1) sizes the
 * reactor this connection owns: one is enough for a client, whose driver is
 * a single task doing I/O.
 */
export async function connect(host, port, options = {}) {
  const o = optionsOf(options, CONNECT_OPTIONS, "connect");
  text("host", host);
  integer("port", port, U16);
  const threads = integer("workerThreads", o.workerThreads ?? 1, U64, 1);
  o.signal?.throwIfAborted();
  const handle = connectionOptions(o);
  let reactor;
  try {
    reactor = adopt(Reactor, native.contextOwned(threads));
  } catch (error) {
    native.drop(handle);
    throw error;
  }
  try {
    const connection = await op(
      reactor,
      () => native.connectionConnect(reactor[HANDLE], host, port, handle),
      native.connectionConnectOpWait,
      native.connectionConnectOpFd,
      o.signal,
    );
    return adopt(Connection, connection);
  } finally {
    native.drop(handle);
    reactor.drop();
  }
}

// ---- the connection ----

const BEGIN_OPTIONS = [
  "incomingWindow",
  "outgoingWindow",
  "handleMax",
  "offeredCapabilities",
  "desiredCapabilities",
  "signal",
];
const CONDITION_OPTIONS = ["condition", "description", "signal"];

/** One connection; every call that waits resolves once its operation has
 * finished. */
export class Connection extends Handle {
  constructor() {
    super();
    noConstructor("Connection", "connect()");
  }

  /** Begins a session, resolving once the answering `begin` has arrived.
   * The windows and the handle maximum are the library's defaults where
   * not given. */
  async begin(options = {}) {
    const o = optionsOf(options, BEGIN_OPTIONS, "begin");
    const incoming = optionalInteger("incomingWindow", o.incomingWindow, U32);
    const outgoing = optionalInteger("outgoingWindow", o.outgoingWindow, U32);
    const handles = optionalInteger("handleMax", o.handleMax, U32);
    const offered = strings("offeredCapabilities", o.offeredCapabilities);
    const desired = strings("desiredCapabilities", o.desiredCapabilities);
    const defaults =
      incoming === null && outgoing === null && handles === null && offered.length === 0 && desired.length === 0;
    const build = () =>
      configured(native.sessionOptionsNew(), (h) => {
        if (incoming !== null) {
          native.sessionOptionsSetIncomingWindow(h, incoming);
        }
        if (outgoing !== null) {
          native.sessionOptionsSetOutgoingWindow(h, outgoing);
        }
        if (handles !== null) {
          native.sessionOptionsSetHandleMax(h, handles);
        }
        for (const capability of offered) {
          native.sessionOptionsAddOfferedCapability(h, capability);
        }
        for (const capability of desired) {
          native.sessionOptionsAddDesiredCapability(h, capability);
        }
      });
    const handle = await op(
      this,
      () =>
        defaults
          ? native.connectionBegin(this[HANDLE], null)
          : withBuilt(build, null, (s) => native.connectionBegin(this[HANDLE], s)),
      native.connectionBeginOpWait,
      native.connectionBeginOpFd,
      o.signal,
    );
    const session = adopt(Session, handle);
    session[PARENT] = this;
    return session;
  }

  /** Closes the connection: `close` is the last frame ever written, and
   * everything already handed to the driver goes out before it. A
   * `condition` (an `amqp:...` symbol) and its `description` close with an
   * error. Idempotent. */
  async close(options = {}) {
    const o = optionsOf(options, CONDITION_OPTIONS, "close");
    const condition = optionalText("condition", o.condition);
    const description = optionalText("description", o.description);
    await op(
      this,
      () => native.connectionClose(this[HANDLE], condition, description),
      native.connectionCloseOpWait,
      native.connectionCloseOpFd,
      o.signal,
    );
  }

  /** Waits for the connection to leave "open" and reports why: "closed",
   * "closed: <condition>" or "failed: <reason>". What an application does
   * instead of a reconnect loop this package does not have: the reason is
   * here, and redialling is the caller's. */
  async closed(options = {}) {
    const o = optionsOf(options, ["signal"], "closed");
    const state = await op(
      this,
      () => native.connectionClosed(this[HANDLE]),
      native.connectionClosedOpWait,
      native.connectionClosedOpFd,
      o.signal,
    );
    const kind = nameOf(CONNECTION_STATES, state.kind);
    if (kind === "closed") {
      return state.condition === null ? "closed" : `closed: ${conditionText(state.condition)}`;
    }
    if (kind === "failed") {
      return `failed: ${state.failure ?? ""}`;
    }
    return kind;
  }

  /** What the peer said in its `open`, frozen: `containerId`, `hostname`,
   * `maxFrameSize` (the number this client's frames are bounded by),
   * `channelMax` (how many sessions it may begin), `idleTimeOutMs` (null for
   * none), `offeredCapabilities`, `desiredCapabilities` and
   * `outgoingFrameSize`. */
  remote() {
    const raw = native.connectionRemote(this[HANDLE]);
    Object.freeze(raw.offeredCapabilities);
    Object.freeze(raw.desiredCapabilities);
    return Object.freeze(raw);
  }

  /** "open", "closing", "closed" or "failed". */
  state() {
    return nameOf(CONNECTION_STATES, native.connectionState(this[HANDLE]).kind);
  }

  /** Whether a session may still be begun on this connection. */
  isUsable() {
    return native.connectionState(this[HANDLE]).usable;
  }

  /** The options the connection was made with, as the library holds them,
   * frozen: every value a connect takes, the library's defaults filled in;
   * the password is never handed back, and the TLS terms were spent
   * building the connection (`tlsMode` says whether it is encrypted). */
  options() {
    const raw = native.connectionGetOptions(this[HANDLE]);
    return Object.freeze({
      containerId: raw.containerId,
      hostname: raw.hostname,
      maxFrameSize: raw.maxFrameSize,
      channelMax: raw.channelMax,
      idleTimeOutMs: raw.idleTimeOutMs,
      advertisedIdleTimeOutMs: raw.advertisedIdleTimeOutMs,
      offeredCapabilities: Object.freeze(raw.offeredCapabilities),
      desiredCapabilities: Object.freeze(raw.desiredCapabilities),
      tlsMode: raw.tlsMode === C.WEIDA_AMQP_TLS_MODE_NONE ? null : nameOf(TLS_MODES, raw.tlsMode),
      tlsServerName: raw.tlsServerName,
      saslMechanism: raw.saslMechanism,
      saslUser: raw.saslUsername,
      saslAuthzid: raw.saslAuthzid,
      handshakeTimeoutMs: raw.handshakeTimeoutMs,
      closeBudgetMs: raw.closeBudgetMs,
      writeTimeoutMs: raw.writeTimeoutMs,
      maxResolvedAddresses: raw.maxResolvedAddresses,
      maxSessions: raw.maxSessions,
    });
  }
}

// ---- the session ----

/** One session: the two channel numberings and the window links ride on.
 * It carries the frame half of AMQP's flow control, and every link on it
 * competes for that window, so a caller that wants two independent windows
 * begins two sessions. */
export class Session extends Handle {
  constructor() {
    super();
    noConstructor("Session", "Connection.begin()");
  }

  /**
   * Attaches a link, resolving once the answering `attach` has arrived:
   * until then nothing is known about what the peer actually created.
   * `role` is "sender" or "receiver". `address` names the terminus of this
   * end (a sender's target, a receiver's source); `source` and `target` give
   * whole termini (durability, filters, ...) and take its place, the other
   * end's being the library's default unless given. The options:
   * `sndSettleMode` ("unsettled", "settled", "mixed"), `rcvSettleMode`
   * ("first", "second"), `maxMessageSize`, `dynamic` (ask the peer to
   * create the node), `initialDeliveryCount`, `offeredCapabilities`,
   * `desiredCapabilities`, `signal`.
   */
  async attach(name, role, address = null, options = {}) {
    const { signal, ...rest } = optionsOf(options, [...ATTACH_OPTIONS, "signal"], "attach");
    const handle = await op(
      this,
      () =>
        withBuilt(
          () => linkOptions(name, role, address, rest),
          null,
          (h) => native.sessionAttach(this[HANDLE], h),
        ),
      native.sessionAttachOpWait,
      native.sessionAttachOpFd,
      signal,
    );
    const link = adopt(Link, handle);
    link[PARENT] = this;
    link[RESTORED] = new Map();
    return link;
  }

  /** Replenishes this session's incoming window and tells the peer; `echo`
   * asks it to answer with its own flow. The window shrinks as transfers
   * arrive and grows again only when the receiver says so; this is the
   * saying so. */
  async flow(options = {}) {
    const o = optionsOf(options, ["echo", "signal"], "flow");
    await op(
      this,
      () => native.sessionFlow(this[HANDLE], Boolean(o.echo)),
      native.sessionFlowOpWait,
      native.sessionFlowOpFd,
      o.signal,
    );
  }

  /** Ends the session, with a `condition` and `description` when given.
   * Idempotent. */
  async end(options = {}) {
    const o = optionsOf(options, CONDITION_OPTIONS, "end");
    const condition = optionalText("condition", o.condition);
    const description = optionalText("description", o.description);
    await op(
      this,
      () => native.sessionEnd(this[HANDLE], condition, description),
      native.sessionEndOpWait,
      native.sessionEndOpFd,
      o.signal,
    );
  }

  /** The channel this session writes into every frame it sends. */
  async outgoingChannel() {
    return native.sessionOutgoingChannel(this[HANDLE]);
  }

  /** The channel the peer writes into every frame it sends, a different
   * number in general; null before the answering begin. */
  async incomingChannel() {
    const handle = this[HANDLE];
    return read(() => native.sessionIncomingChannel(handle));
  }

  /** The flow-control variables (Windows). */
  async windows() {
    const handle = this[HANDLE];
    return windowsFrom(await read(() => native.sessionWindows(handle)));
  }

  /** "beginning", "begun", "ending", "discarding" or "ended". */
  async state() {
    const handle = this[HANDLE];
    return nameOf(SESSION_STATES, (await read(() => native.sessionGetState(handle))).kind);
  }

  /** Whether the session window has room for one more transfer frame. */
  async maySend() {
    const handle = this[HANDLE];
    return read(() => native.sessionMaySend(handle));
  }

  /** The next session event, frozen: `{ kind: "ended", error }` (`error`
   * the `{ condition, description }` either end ended with, or null); null
   * once the session has ended and every event was taken. */
  async nextEvent(options = {}) {
    const o = optionsOf(options, ["signal"], "nextEvent");
    const handle = this[HANDLE];
    const event = await call(
      this,
      () => native.sessionNextEvent(handle),
      () => native.sessionEventsFd(handle),
      o.signal,
    );
    return event === null ? null : Object.freeze({ kind: event.kind, error: errorOf(event.condition) });
  }

  /** The session's events as an async iterator, until it has ended. */
  async *events(options = {}) {
    for (let e = await this.nextEvent(options); e !== null; e = await this.nextEvent(options)) {
      yield e;
    }
  }
}

// ---- the link ----

/** The event of a link as the addon decoded it, frozen. */
function linkEvent(raw) {
  switch (raw.kind) {
    case "delivery":
      return Object.freeze({ kind: "delivery", delivery: deliveryFrom(raw.delivery) });
    case "outcome":
      return Object.freeze({
        kind: "outcome",
        deliveryId: raw.deliveryId,
        outcome: outcomeFrom(raw.outcome),
        settled: raw.settled,
      });
    case "flow":
      return Object.freeze({ kind: "flow", credit: creditFrom(raw.credit) });
    default:
      return Object.freeze({ kind: "detached", error: errorOf(raw.condition) });
  }
}

/** The message of a send: `body` and the Message options, or a Message
 * built already (then without options). */
function messageOf(body, fields) {
  if (body instanceof Message) {
    if (Object.keys(fields).length > 0) {
      throw new TypeError("a Message is sent as it is; its fields are not given again");
    }
    return body;
  }
  return new Message(body, fields);
}

/**
 * One link; every call that waits resolves once its operation has
 * finished. `for await (const delivery of link)` is the receive loop, and it
 * ends when the link detaches; leaving it early leaves the link usable.
 */
export class Link extends Handle {
  constructor() {
    super();
    noConstructor("Link", "Session.attach()");
  }

  // -- reads

  /** The link's name, which is its identity between the two containers. */
  async name() {
    return native.linkName(this[HANDLE]);
  }

  /** "sender" or "receiver". */
  async role() {
    return nameOf(ROLES, native.linkRole(this[HANDLE]));
  }

  /** This end's handle: the number it writes into every frame it sends. */
  async outputHandle() {
    return native.linkOutputHandle(this[HANDLE]);
  }

  /** The peer's handle, or null before the answering attach: a different
   * number in general, which is why the answer is correlated by name. */
  async inputHandle() {
    const handle = this[HANDLE];
    return read(() => native.linkInputHandle(handle));
  }

  /** What the answering attach said (Negotiated), or null before it. */
  async negotiated() {
    const handle = this[HANDLE];
    const raw = await read(() => native.linkNegotiated(handle));
    return raw === null ? null : negotiatedFrom(raw);
  }

  /** The source the peer says is in place, or null before the answering
   * attach or where it refused to provide one. */
  async remoteSource() {
    const handle = this[HANDLE];
    const raw = await read(() => native.linkRemoteSource(handle));
    return raw === null ? null : sourceFrom(raw);
  }

  /** The target the peer says is in place, as `remoteSource`. */
  async remoteTarget() {
    const handle = this[HANDLE];
    const raw = await read(() => native.linkRemoteTarget(handle));
    return raw === null ? null : targetFrom(raw);
  }

  /** This link's credit (Credit). */
  async credit() {
    const handle = this[HANDLE];
    return creditFrom(await read(() => native.linkCredit(handle)));
  }

  /** "attaching", "attached", "detaching" or "detached". */
  async state() {
    const handle = this[HANDLE];
    return nameOf(LINK_STATES, (await read(() => native.linkGetState(handle))).kind);
  }

  /** Whether a message could go out right now. Three conditions because the
   * protocol has three: attached, link credit, and room in the session
   * window; a generous grant with a full window sends nothing. */
  async maySend() {
    const handle = this[HANDLE];
    return read(() => native.linkMaySend(handle));
  }

  /** The deliveries this end still holds state for, in delivery-id order,
   * each frozen `{ deliveryId, deliveryTag, ours, theirs, settledHere,
   * settledThere }` (`ours` and `theirs` an outcome's name or null). Empty
   * is the answer an application usually wants: nothing outstanding in
   * either direction. */
  async unsettled() {
    const handle = this[HANDLE];
    const raw = await read(() => native.linkUnsettled(handle));
    return Object.freeze(
      raw.map((p) =>
        Object.freeze({
          deliveryId: p.deliveryId,
          deliveryTag: p.deliveryTag,
          ours: p.ours === null ? null : p.ours.name,
          theirs: p.theirs === null ? null : p.theirs.name,
          settledHere: p.settledHere,
          settledThere: p.settledThere,
        }),
      ),
    );
  }

  // -- credit

  /** A receiver: grants credit for `credit` more messages. Sets rather than
   * adds: what goes on the wire is the absolute limit, so granting 10 twice
   * grants 10. */
  async grantCredit(credit, options = {}) {
    const o = optionsOf(options, ["signal"], "grantCredit");
    const n = integer("credit", credit, U32);
    await unit(this, () => native.linkGrantCredit(this[HANDLE], n), "GrantCredit", o.signal);
  }

  /** A receiver: asks the sender to drain: consume the credit that is left
   * and report, which turns "wait for a message" into "wait for a definite
   * answer". */
  async drain(options = {}) {
    const o = optionsOf(options, ["signal"], "drain");
    await unit(this, () => native.linkDrain(this[HANDLE]), "Drain", o.signal);
  }

  /** A receiver: stops the link with flow(link-credit=0, echo=true).
   * Transfers already in flight may still arrive; the echoed flow is the
   * marker after which no further transfer will come. */
  async stop(options = {}) {
    const o = optionsOf(options, ["signal"], "stop");
    await unit(this, () => native.linkStop(this[HANDLE]), "Stop", o.signal);
  }

  /** A receiver: grows the session's incoming window back and tells the
   * peer (Session.flow for the link that holds the credit). */
  async replenishSessionWindow(options = {}) {
    const o = optionsOf(options, ["signal"], "replenishSessionWindow");
    await unit(this, () => native.linkReplenishSessionWindow(this[HANDLE]), "ReplenishSessionWindow", o.signal);
  }

  // -- sending

  /**
   * A sender: sends one message and waits for its terminal state: an
   * Outcome, or null on a link whose snd-settle-mode is "settled", where the
   * sender forgets the delivery as it sends it and no answer is coming.
   * `body` is bytes (one `data` section), a string with `text: true` (an
   * `amqp-value`), or a Message; the options are those of Message, and
   * `signal`.
   */
  async send(body, options = {}) {
    const { signal, ...fields } = options ?? {};
    const sent = await sendMessage(this, messageOf(body, fields), signal);
    return sent.settled ? null : this.settled(sent.deliveryId, { signal });
  }

  /** A sender: sends one message without waiting for its outcome; resolves
   * with a frozen `{ deliveryId, deliveryTag, frames }`, for a caller that
   * wants many in flight and waits for each with `settled`. The credit and
   * the window still bound how many are in flight. */
  async sendNowait(body, options = {}) {
    const { signal, ...fields } = options ?? {};
    const sent = await sendMessage(this, messageOf(body, fields), signal);
    return Object.freeze({ deliveryId: sent.deliveryId, deliveryTag: sent.deliveryTag, frames: sent.frames });
  }

  /** A sender: sends the octets of an encoded message as they are (a
   * forwarder's send: the bare message is not re-encoded), and waits for
   * its terminal state as `send` does. */
  async sendPayload(payload, options = {}) {
    const o = optionsOf(options, ["signal"], "sendPayload");
    const octets = bytes("payload", payload);
    const sent = await op(
      this,
      () => native.linkSendPayload(this[HANDLE], octets),
      native.linkSendPayloadOpWait,
      native.linkSendPayloadOpFd,
      o.signal,
    );
    return sent.settled ? null : this.settled(sent.deliveryId, { signal: o.signal });
  }

  /**
   * Waits for one delivery's terminal state. Rejects with kind
   * "Configuration" for a delivery this end is not holding (settled on send,
   * already settled, or never sent from here), because waiting for an
   * answer that cannot arrive is the one thing a request API must not let a
   * caller do. An outcome that arrived as an aborted wait gave up is kept
   * for the next `settled` of that delivery.
   */
  async settled(deliveryId, options = {}) {
    const o = optionsOf(options, ["signal"], "settled");
    const id = integer("deliveryId", deliveryId, U32);
    const kept = this[RESTORED].get(id);
    if (kept !== undefined) {
      this[RESTORED].delete(id);
      return kept;
    }
    o.signal?.throwIfAborted();
    const handle = native.linkSettled(this[HANDLE], id);
    try {
      const raw = await call(
        this,
        () => native.linkSettledOpWait(handle),
        () => native.linkSettledOpFd(handle),
        o.signal,
      );
      return outcomeFrom(raw);
    } catch (error) {
      // The op may have taken the outcome as its wait was given up: keep
      // it, rather than drop it with the op.
      try {
        const raw = native.linkSettledOpWait(handle);
        if (raw !== native.AGAIN) {
          this[RESTORED].set(id, outcomeFrom(raw));
        }
      } catch {
        // It did not: the op's own failure, or nothing yet.
      }
      throw error;
    } finally {
      native.drop(handle);
    }
  }

  // -- receiving

  /** A receiver: the next delivery, or null once the link has detached and
   * every delivery was taken. Aborting the wait loses nothing: the take
   * stays in flight in the library and the next call gets the delivery. */
  async nextDelivery(options = {}) {
    const o = optionsOf(options, ["signal"], "nextDelivery");
    const handle = this[HANDLE];
    const raw = await call(
      this,
      () => native.linkNextDelivery(handle),
      () => native.linkEventsFd(handle),
      o.signal,
    );
    return raw === null ? null : deliveryFrom(raw);
  }

  async *[Symbol.asyncIterator]() {
    for (let d = await this.nextDelivery(); d !== null; d = await this.nextDelivery()) {
      yield d;
    }
  }

  /**
   * The next event of any kind, frozen: `{ kind: "delivery", delivery }`,
   * `{ kind: "outcome", deliveryId, outcome, settled }` (the peer's answer to
   * a delivery this end sent; `settled` false for a provisional one under
   * rcv-settle-mode "second"), `{ kind: "flow", credit }` (the peer's flow)
   * or `{ kind: "detached", error }`; null once the link has detached and
   * every event was taken. Reading an outcome here is what takes it: a
   * `send` or `settled` waiting for the same delivery then has nothing to
   * wait for, so one link is read either way, not both.
   */
  async nextEvent(options = {}) {
    const o = optionsOf(options, ["signal"], "nextEvent");
    const handle = this[HANDLE];
    const raw = await call(
      this,
      () => native.linkNextEvent(handle),
      () => native.linkEventsFd(handle),
      o.signal,
    );
    return raw === null ? null : linkEvent(raw);
  }

  /** The link's events as an async iterator, until it has detached. */
  async *events(options = {}) {
    for (let e = await this.nextEvent(options); e !== null; e = await this.nextEvent(options)) {
      yield e;
    }
  }

  // -- settling

  /** A receiver: accepts a delivery: the message was processed and the
   * sender may retire it. */
  async accept(deliveryId, options = {}) {
    const o = optionsOf(options, ["signal"], "accept");
    const id = integer("deliveryId", deliveryId, U32);
    await unit(this, () => native.linkAccept(this[HANDLE], id), "Accept", o.signal);
  }

  /** A receiver: rejects a delivery as invalid and unprocessable, with a
   * `condition` and `description` when given. Not redelivered by this node,
   * and it increments delivery-count, which a redelivery limit counts. */
  async reject(deliveryId, options = {}) {
    const o = optionsOf(options, CONDITION_OPTIONS, "reject");
    const id = integer("deliveryId", deliveryId, U32);
    const condition = optionalText("condition", o.condition);
    const description = optionalText("description", o.description);
    await unit(this, () => native.linkReject(this[HANDLE], id, condition, description), "Reject", o.signal);
  }

  /** A receiver: releases a delivery, unchanged and available again;
   * delivery-count is not incremented. */
  async release(deliveryId, options = {}) {
    const o = optionsOf(options, ["signal"], "release");
    const id = integer("deliveryId", deliveryId, U32);
    await unit(this, () => native.linkRelease(this[HANDLE], id), "Release", o.signal);
  }

  /** A receiver: makes a delivery available again, with a note. Both flags
   * are tri-state because the specification gives them no default: null
   * leaves the node's own policy in charge, which is not false. */
  async modify(deliveryId, options = {}) {
    const o = optionsOf(options, ["deliveryFailed", "undeliverableHere", "signal"], "modify");
    const id = integer("deliveryId", deliveryId, U32);
    const flag = (v) => (v == null ? -1 : v ? 1 : 0);
    await unit(
      this,
      () => native.linkModify(this[HANDLE], id, flag(o.deliveryFailed), flag(o.undeliverableHere)),
      "Modify",
      o.signal,
    );
  }

  /** Settles every delivery this end holds in `first..last` with one
   * disposition of `outcome` ("accepted", "rejected", "released",
   * "modified"; the options `condition`, `description`, `deliveryFailed`,
   * `undeliverableHere`, `messageAnnotations` as that outcome takes them).
   * Deliveries in the range this end no longer holds are simply not there,
   * which is idempotence rather than an error. */
  async settleRange(first, last, outcome, options = {}) {
    const { signal, ...fields } = optionsOf(
      options,
      ["condition", "description", "deliveryFailed", "undeliverableHere", "messageAnnotations", "signal"],
      "settleRange",
    );
    const from = integer("first", first, U32);
    const to = integer("last", last, U32);
    await unit(
      this,
      () =>
        withBuilt(
          () => buildOutcome(outcome, fields),
          null,
          (h) => native.linkSettle(this[HANDLE], from, to, h),
        ),
      "Settle",
      signal,
    );
  }

  /** Detaches the link, destroying the endpoint at both ends; `closed:
   * false` keeps the terminus (Part 2 section 2.6.4's distinction). A
   * `condition` and `description` detach with an error. Idempotent. */
  async detach(options = {}) {
    const o = optionsOf(options, ["closed", ...CONDITION_OPTIONS], "detach");
    const condition = optionalText("condition", o.condition);
    const description = optionalText("description", o.description);
    const closed = o.closed === undefined ? true : Boolean(o.closed);
    await unit(this, () => native.linkDetach(this[HANDLE], closed, condition, description), "Detach", o.signal);
  }
}

/** Awaits an op of `link` that yields nothing: `start` and the op's
 * functions `link<name>OpWait` and `link<name>OpFd`. */
async function unit(link, start, name, signal) {
  await op(link, start, native[`link${name}OpWait`], native[`link${name}OpFd`], signal);
}

/** Sends `message` on `link`, resolving with what the send reported. */
function sendMessage(link, message, signal) {
  return op(
    link,
    () => withBuilt(buildMessage, message, (m) => native.linkSend(link[HANDLE], m)),
    native.linkSendOpWait,
    native.linkSendOpFd,
    signal,
  );
}
