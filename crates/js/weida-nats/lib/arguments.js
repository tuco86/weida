// The arguments of the package's calls, read and refused where they are
// given: the options of a connect, subjects, header blocks, durations and
// counts, and the C builders they become (the Python package's
// weida_nats/_options.py and _convert.py, in camelCase).
//
// The options of a connect are every CONNECT field and every bound, read
// from one object by name; one function reads them, so `connect` and
// `Connection.connectSharing` cannot come to differ about what an option is
// called or what it defaults to. The defaults are not written here at all:
// they are libweida_nats's ConnectionOptions::new. An unknown option is
// refused with NatsError kind "Configuration" naming every option there is:
// an options object that silently ignores what it does not recognise is a
// configuration surface where a typo means "the default, forever". The
// library's own validate runs here too, so a refusal arrives before
// anything is dialled.
//
// The credential forms are alternatives, and the library makes that
// structural with one credential setting, so this reads at most one of them:
// `token`; `user` and `password`; `jwt`, signing the nonce when `signer` is
// given; `nkeySigner`, which always signs (lib/signers.js).
import { fileURLToPath } from "node:url";

import native from "./native.js";
import {
  bytes,
  certPem,
  configured,
  describe,
  integer,
  isBytes,
  keyPem,
  millis,
  text,
} from "./shared/convert.js";

const C = native.CONSTANTS;

const U32 = 0xffffffff;
const U64 = 2n ** 64n - 1n;

/** The largest queue length handed to the library: `subscriptionQueue`,
 * `outgoingQueue` and `requestMany`'s `maxReplies`. The library builds
 * bounded channels of that capacity and a channel cannot hold more than
 * `usize::MAX >> 3`; it refuses a larger one itself, and this refuses it
 * where it is given. */
export const MAX_QUEUE = 2n ** 61n - 1n;

/** The NatsError kind "Configuration" of a value this package refuses. */
export function refused(message) {
  return native.errorWith(C.WEIDA_NATS_ECONFIGURATION, message, null, null, 0);
}

/** A RangeError of a shared conversion as the "Configuration" the Python
 * package raises for a number the library would not accept; a TypeError
 * (the wrong kind of value) stays one. */
function asConfiguration(convert) {
  try {
    return convert();
  } catch (error) {
    if (error instanceof RangeError) {
      throw refused(error.message);
    }
    throw error;
  }
}

/** A duration in milliseconds: rounded, finite and not negative, else
 * "Configuration". */
export function ms(name, value) {
  return asConfiguration(() => millis(name, value));
}

/** An integer within `min..max` (a number, or a BigInt), else
 * "Configuration". */
export function count(name, value, max, min = 0) {
  return asConfiguration(() => integer(name, value, max, min));
}

const flag = (value) => Boolean(value);

// option: [setter of weida_nats_connection_options, how the value is read].
// The setter takes the value last.
export const SETTERS = Object.freeze({
  name: [native.connectionOptionsSetName, (n, v) => (v == null ? null : text(n, v))],
  verbose: [native.connectionOptionsSetVerbose, (n, v) => flag(v)],
  pedantic: [native.connectionOptionsSetPedantic, (n, v) => flag(v)],
  headers: [native.connectionOptionsSetHeaders, (n, v) => flag(v)],
  noResponders: [native.connectionOptionsSetNoResponders, (n, v) => flag(v)],
  echo: [native.connectionOptionsSetEcho, (n, v) => (v ? 1 : 0)],
  requireTls: [native.connectionOptionsSetRequireTls, (n, v) => flag(v)],
  tlsServerName: [native.connectionOptionsSetTlsServerName, (n, v) => (v == null ? null : text(n, v))],
  pingIntervalMs: [native.connectionOptionsSetPingIntervalMs, ms],
  maxPingsOut: [native.connectionOptionsSetMaxPingsOut, (n, v) => count(n, v, U32)],
  inboxPrefix: [native.connectionOptionsSetInboxPrefix, text],
  maxSubscriptions: [native.connectionOptionsSetMaxSubscriptions, (n, v) => count(n, v, U64)],
  maxPendingRequests: [native.connectionOptionsSetMaxPendingRequests, (n, v) => count(n, v, U64)],
  subscriptionQueue: [native.connectionOptionsSetSubscriptionQueue, (n, v) => count(n, v, MAX_QUEUE)],
  maxQueuedBytes: [native.connectionOptionsSetMaxQueuedBytes, (n, v) => count(n, v, U64)],
  outgoingQueue: [native.connectionOptionsSetOutgoingQueue, (n, v) => count(n, v, MAX_QUEUE)],
  refusalQueue: [native.connectionOptionsSetRefusalQueue, (n, v) => count(n, v, U64)],
  maxConnectUrls: [native.connectionOptionsSetMaxConnectUrls, (n, v) => count(n, v, U32)],
  maxHeaderEntries: [native.connectionOptionsSetMaxHeaderEntries, (n, v) => count(n, v, U32)],
  maxControlLine: [native.connectionOptionsSetMaxControlLine, (n, v) => count(n, v, U64)],
  maxInboundControlLine: [native.connectionOptionsSetMaxInboundControlLine, (n, v) => count(n, v, U64)],
  maxInfoLine: [native.connectionOptionsSetMaxInfoLine, (n, v) => count(n, v, U64)],
  maxInboundPayload: [native.connectionOptionsSetMaxInboundPayload, (n, v) => count(n, v, U64)],
  handshakeTimeoutMs: [native.connectionOptionsSetHandshakeTimeoutMs, ms],
  writeTimeoutMs: [native.connectionOptionsSetWriteTimeoutMs, ms],
  maxResolvedAddresses: [native.connectionOptionsSetMaxResolvedAddresses, (n, v) => count(n, v, U64)],
});

export const CREDENTIALS = Object.freeze(["token", "user", "password", "jwt", "signer", "nkeySigner"]);

/** Every option a connect reads besides `tls`, `workerThreads` and
 * `signal`: the Python package's 32 keywords. */
export const KEYWORDS = Object.freeze([...Object.keys(SETTERS), ...CREDENTIALS]);

/** Folds the credential options into the one form a CONNECT carries and
 * returns the signer that form needs, or null. */
function credentials(handle, options) {
  const { token, user, password, jwt, signer, nkeySigner } = options;
  const named = [token != null, user != null || password != null, jwt != null, nkeySigner != null];
  if (named.filter(Boolean).length > 1) {
    throw refused(
      "a CONNECT carries one credential form: give token, or user and password, or jwt, or nkeySigner - not several",
    );
  }
  if (token != null) {
    native.connectionOptionsSetCredentialsToken(handle, text("token", token));
    return null;
  }
  if (user != null || password != null) {
    if (user == null || password == null) {
      throw refused(
        "user and password go together: CONNECT.user without CONNECT.pass is a credential the server cannot check",
      );
    }
    native.connectionOptionsSetCredentialsUserPassword(handle, text("user", user), text("password", password));
    return null;
  }
  if (jwt != null) {
    native.connectionOptionsSetCredentialsJwt(handle, text("jwt", jwt), signer != null);
    return signer ?? null;
  }
  if (nkeySigner != null) {
    native.connectionOptionsSetCredentialsNkey(handle);
    return nkeySigner;
  }
  if (signer != null) {
    throw refused("signer signs the nonce for a jwt credential; give jwt as well, or use nkeySigner for the NKey form");
  }
  return null;
}

/**
 * The C options of `options` (an object whose undefined entries are
 * absent), validated by the library, and the signer the credential form
 * needs (or null): `{ handle, signer }`, the handle the caller's to drop.
 * Throws "Configuration" naming what is wrong, a TypeError for a value of
 * the wrong kind.
 */
export function nativeOptions(options) {
  const given = Object.entries(options).filter(([, value]) => value !== undefined);
  for (const [key] of given) {
    if (!KEYWORDS.includes(key)) {
      throw refused(`${key} is not a connection option. The options are: ${KEYWORDS.join(", ")}`);
    }
  }
  for (const key of ["signer", "nkeySigner"]) {
    if (options[key] != null && typeof options[key] !== "function") {
      throw new TypeError("a signer is called with the server's nonce as bytes, so it must be a function");
    }
  }
  let signer = null;
  const handle = configured(native.connectionOptionsNew(), (h) => {
    for (const [key, value] of given) {
      if (CREDENTIALS.includes(key) || (key === "echo" && value === null)) {
        continue;
      }
      const [setter, read] = SETTERS[key];
      setter(h, read(key, value));
    }
    signer = credentials(h, options);
    native.connectionOptionsValidate(h);
  });
  return { handle, signer };
}

// ---- subjects, headers and the TLS terms ----

/** A subject, reply subject or queue group: a string, or bytes passed as
 * they are (the ABI takes UTF-8 only, and the library refuses other octets
 * as kind "InvalidArgument"). */
export function subjectOf(name, value) {
  if (typeof value === "string") {
    return text(name, value);
  }
  if (!isBytes(value)) {
    throw new TypeError(`${name} is a string or bytes, not ${describe(value)}`);
  }
  const octets = bytes(name, value);
  if (octets.includes(0)) {
    throw new RangeError(`${name} holds a null byte`);
  }
  return octets;
}

/** A header argument as `[name, value]` pairs, in order: an iterable of
 * pairs (the one spelling that can repeat a name), a Map or a plain object
 * (insertion order is the order sent). */
export function headersOf(value) {
  let items;
  if (value instanceof Map) {
    items = value.entries();
  } else if (typeof value?.[Symbol.iterator] === "function" && typeof value !== "string") {
    items = value;
  } else if (value !== null && typeof value === "object") {
    items = Object.entries(value);
  } else {
    throw new TypeError("headers is an array of [name, value] pairs, a Map or an object");
  }
  return Array.from(items, (item) => {
    if (!Array.isArray(item) || item.length !== 2) {
      throw new TypeError("headers is an array of [name, value] pairs, a Map or an object");
    }
    return [text("header name", item[0]), text("header value", item[1])];
  });
}

/** The weida_nats_headers block of `pairs` for one publish. */
export function buildHeaders(pairs) {
  return configured(native.headersNew(), (h) => {
    for (const [name, value] of pairs) {
      native.headersPush(h, name, value);
    }
  });
}

/** The weida_nats_tls_client of a TlsConfig `t`, for one connect. */
export function buildTls(t) {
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
    if (t.serverName !== null) {
      native.tlsClientSetServerName(h, t.serverName);
    }
    native.tlsClientSetVerify(h, t.verify ? C.WEIDA_NATS_TLS_VERIFY_PEER : C.WEIDA_NATS_TLS_VERIFY_NONE);
  });
}

