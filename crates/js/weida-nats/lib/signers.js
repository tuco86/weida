// Nonce signing: the server's nonce, answered by the caller's signer (the
// Python package's weida_nats/_nonce.py). The Rust library calls a Signer
// synchronously on the handshake; a C ABI takes no callback, so the request
// arrives on a queue (docs/c/nats.md, "The nonce queue"), which must be
// served while the connect that needs it is awaited: a connect that only
// waited on its own descriptor would hang until the queue's bound refused the
// request. Here the queue's descriptor is watched beside the connect op's,
// through the same waiter thread, for as long as the connect is awaited.
//
// A signer is a function taking the server's nonce as bytes (a Uint8Array),
// unchanged, and returning, or resolving with, the base64url signature as a
// string, or a `[signature, publicKey]` pair, which an NKey CONNECT needs
// since it carries the key the server verifies against. It runs on the
// JavaScript thread. The signing is the caller's: a messaging library that
// held a private key and chose an algorithm would be making the
// application's security decision for it. A throw, a rejection or an answer
// of another shape refuses the request: the connect fails with kind
// "Signature", its `cause` what the signer threw or the TypeError of the
// shape.
import native from "./native.js";
import { NatsError } from "./errors.js";
import { describe } from "./shared/convert.js";
import { HANDLE, Handle, adopt } from "./shared/handle.js";
import { call } from "./shared/wait.js";

/** How long a nonce request waits for its answer before the library
 * refuses it. The connect itself is bounded by `handshakeTimeoutMs`, which
 * ends the exchange first unless it was raised. */
export const BOUND_MS = 30_000;

const SIGNER = Symbol("weida-nats.signer");
const FAILURE = Symbol("weida-nats.failure");

/** `[signature, publicKey]` of what a signer returned (`publicKey` null for
 * a bare signature), or a TypeError naming the shape. */
export function answerOf(result) {
  if (typeof result === "string") {
    return [result, null];
  }
  if (
    Array.isArray(result) &&
    result.length === 2 &&
    typeof result[0] === "string" &&
    typeof result[1] === "string"
  ) {
    return [result[0], result[1]];
  }
  throw new TypeError(
    `a signer returns the base64url signature as a string, or a [signature, publicKey] pair; it returned ${Array.isArray(result) ? `an array of ${result.length}` : describe(result)}`,
  );
}

/** The nonce queue of one connect and the signer that answers it. */
export class NonceQueue extends Handle {}

/** One request of the queue: the server's nonce, answered once. */
class NonceRequest extends Handle {}

/** A queue (bound BOUND_MS) answered by `signer`, for one connect. */
export function nonceQueue(signer) {
  const queue = adopt(NonceQueue, native.nonceQueueNew(BOUND_MS));
  queue[SIGNER] = signer;
  queue[FAILURE] = undefined;
  return queue;
}

/** Answers one request with what the signer returned, or resolved with; a
 * throw, a rejection or an answer of another shape refuses it, and the
 * connect's failure is chained to that. */
async function answer(queue, request) {
  const handle = request[HANDLE];
  try {
    const [signature, publicKey] = answerOf(await queue[SIGNER](native.nonceRequestNonce(handle)));
    native.nonceRequestAnswer(handle, signature, publicKey);
  } catch (failure) {
    queue[FAILURE] = failure;
    try {
      native.nonceRequestRefuse(handle);
    } catch {
      // The bound expired first: the library refused it already.
    }
  } finally {
    request.drop();
  }
}

/** Takes and answers the queue's requests until `signal` aborts or the
 * queue is dropped. */
async function serve(queue, signal) {
  const handle = queue[HANDLE];
  for (;;) {
    let request;
    try {
      request = await call(
        queue,
        () => native.nonceQueueRecv(handle),
        () => native.nonceQueueFd(handle),
        signal,
      );
    } catch {
      return;
    }
    await answer(queue, adopt(NonceRequest, request));
  }
}

/** Runs the connect `run` starts while `queue` (or none) is served. A
 * failure of the connect is chained (`cause`) to what the signer threw or
 * answered. */
export async function served(queue, run) {
  if (queue === null) {
    return run();
  }
  const stop = new AbortController();
  void serve(queue, stop.signal);
  try {
    return await run();
  } catch (error) {
    if (error instanceof NatsError && queue[FAILURE] !== undefined && error.cause === undefined) {
      Object.defineProperty(error, "cause", {
        value: queue[FAILURE],
        writable: true,
        configurable: true,
      });
    }
    throw error;
  } finally {
    stop.abort();
  }
}
