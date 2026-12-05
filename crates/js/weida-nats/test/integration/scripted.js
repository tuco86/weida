// The NATS server the tests of this package play against, scripted in
// JavaScript (the Python package's tests/integration/scripted.py): a
// listener on a loopback port the kernel chose with the server half written
// by hand, because that is the only way to assert what the client put on the
// wire and in what order. A real nats-server proves interoperability
// (interop.test.js); this proves the sequence.
//
// It routes: SUB is recorded, a publication is delivered to every matching
// subscription by the sid that subscription chose (one copy per queue
// group), a request whose subject nobody is subscribed to gets the
// `NATS/1.0 503` answer where the client negotiated it, and
// `UNSUB <sid> <max>` stops delivery at the count. None of it is client
// behaviour: nothing here decodes what the client decodes or decides what
// the client decides.
//
// It runs on the test's own event loop: the client never blocks the
// JavaScript thread, so nothing needs a thread of its own.
import net from "node:net";

/** An INFO that offers everything this client can claim: headers, so
 * `noResponders` is negotiable, and protocol level 1. */
export const FULL_INFO = Object.freeze({
  server_id: "SCRIPTED",
  server_name: "scripted",
  version: "2.14.0",
  proto: 1,
  max_payload: 1048576,
  headers: true,
});

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const CRLF = Buffer.from("\r\n");

const bufferOf = (value) => (typeof value === "string" ? Buffer.from(value) : Buffer.from(value));

/** Subject matching: `*` is exactly one token, `>` is one or more. The
 * server's rule, because this is the server. */
export function matches(pattern, subject) {
  const tokens = String(pattern).split(".");
  const parts = String(subject).split(".");
  for (let i = 0; i < tokens.length; i++) {
    if (tokens[i] === ">") {
      return i < parts.length;
    }
    if (i >= parts.length || (tokens[i] !== "*" && tokens[i] !== parts[i])) {
      return false;
    }
  }
  return tokens.length === parts.length;
}

/** `NATS/1.0[ status]` and its `name: value` lines. */
export function headerBlock(entries = [], status = null) {
  let out = "NATS/1.0";
  if (status !== null) {
    out += ` ${status}`;
  }
  out += "\r\n";
  for (const [name, value] of entries) {
    out += `${name}: ${value}\r\n`;
  }
  return Buffer.from(`${out}\r\n`);
}

/** The inverse, for asserting what the client sent. */
function parseHeaderBlock(raw) {
  const [line, ...rest] = decoder.decode(raw).split("\r\n");
  const tail = line.slice("NATS/1.0".length).trim();
  const status = tail ? Number(tail.split(" ")[0]) : null;
  const entries = rest
    .filter((entry) => entry !== "")
    .map((entry) => {
      const at = entry.indexOf(":");
      return [entry.slice(0, at), entry.slice(at + 1).trim()];
    });
  return { entries, status };
}

/** `MSG <subject> <sid> [reply-to] <#bytes>`. */
export function msg(subject, sid, payload = Buffer.alloc(0), replyTo = null) {
  const data = bufferOf(payload);
  const reply = replyTo === null ? "" : ` ${bufferOf(replyTo)}`;
  return Buffer.concat([
    Buffer.from(`MSG ${bufferOf(subject)} ${sid}${reply} ${data.length}\r\n`),
    data,
    CRLF,
  ]);
}

/** `HMSG <subject> <sid> [reply-to] <#header bytes> <#total bytes>`. */
export function hmsg(subject, sid, payload = Buffer.alloc(0), headers = [], status = null, replyTo = null) {
  const block = headerBlock(headers ?? [], status);
  const data = bufferOf(payload);
  const reply = replyTo === null ? "" : ` ${bufferOf(replyTo)}`;
  return Buffer.concat([
    Buffer.from(`HMSG ${bufferOf(subject)} ${sid}${reply} ${block.length} ${block.length + data.length}\r\n`),
    block,
    data,
    CRLF,
  ]);
}

/** One operation the client sent, flat enough to assert on. */
export class Op {
  constructor(verb, fields = {}) {
    this.verb = verb;
    this.subject = fields.subject ?? null;
    this.sid = fields.sid ?? null;
    this.replyTo = fields.replyTo ?? null;
    this.queueGroup = fields.queueGroup ?? null;
    this.payload = fields.payload ?? Buffer.alloc(0);
    this.headers = fields.headers ?? null;
    this.status = fields.status ?? null;
    this.maxMsgs = fields.maxMsgs ?? null;
    this.connect = fields.connect ?? null;
  }

  /** The operation as one assertable line; `-` stands for an absent
   * optional argument, which is what the protocol's argument-count rule
   * turns on. */
  render() {
    const t = (raw) => (raw === null ? "-" : decoder.decode(raw));
    switch (this.verb) {
      case "PUB":
        return `PUB ${t(this.subject)} ${t(this.replyTo)} ${t(this.payload)}`;
      case "HPUB":
        return `HPUB ${t(this.subject)} ${t(this.replyTo)} ${this.status ?? "-"} ${t(this.payload)}`;
      case "SUB":
        return `SUB ${t(this.subject)} ${t(this.queueGroup)} ${this.sid}`;
      case "UNSUB":
        return `UNSUB ${this.sid} ${this.maxMsgs ?? "-"}`;
      default:
        return this.verb;
    }
  }
}

/** The client side of one accepted connection, read a line or a count of
 * bytes at a time. */
class Wire {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.ended = false;
    this.wake = null;
    socket.on("data", (chunk) => {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      this.wake?.();
    });
    const end = () => {
      this.ended = true;
      this.wake?.();
    };
    socket.on("end", end);
    socket.on("close", end);
    socket.on("error", end);
  }

  async #more() {
    if (this.ended) {
      return false;
    }
    await new Promise((resolve) => {
      this.wake = resolve;
    });
    this.wake = null;
    return true;
  }

  /** The next line without its CRLF, or null at the end. */
  async line() {
    for (;;) {
      const at = this.buffer.indexOf(CRLF);
      if (at >= 0) {
        const out = this.buffer.subarray(0, at);
        this.buffer = this.buffer.subarray(at + 2);
        return out;
      }
      if (!(await this.#more())) {
        return null;
      }
    }
  }

  /** `count` bytes and the CRLF after them. */
  async payload(count) {
    while (this.buffer.length < count + 2) {
      if (!(await this.#more())) {
        throw new Error("EOF inside a payload");
      }
    }
    const out = Buffer.from(this.buffer.subarray(0, count));
    if (!this.buffer.subarray(count, count + 2).equals(CRLF)) {
      throw new Error("a payload is followed by CRLF");
    }
    this.buffer = this.buffer.subarray(count + 2);
    return out;
  }
}

/** A NATS server for one client at a time, on a port the kernel chose. */
export class Server {
  /** Starts a server whose INFO is `info` (FULL_INFO by default). */
  static async start(info = FULL_INFO) {
    const server = new Server(info);
    await new Promise((resolve, reject) => {
      server.listener.once("error", reject);
      server.listener.listen(0, "127.0.0.1", resolve);
    });
    server.port = server.listener.address().port;
    return server;
  }

  constructor(info) {
    this.info = { ...info };
    this.connect = null;
    this.failures = [];
    this.sockets = new Set();
    this.subscriptions = [];
    this.responders = [];
    this.queue = [];
    this.waiting = [];
    this.writer = null;
    this.listener = net.createServer((socket) => {
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      this.serve(socket).catch((failure) => this.failures.push(failure));
    });
  }

  /** Ends every connection and the listener. NATS has no CLOSE verb, so a
   * server going away is the transport ending. */
  stop() {
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.listener.close();
  }

  async serve(socket) {
    this.writer = socket;
    this.subscriptions = [];
    // The server speaks first: INFO before anything the client may send.
    socket.write(`INFO ${JSON.stringify(this.info)}\r\n`);
    const wire = new Wire(socket);
    for (;;) {
      const line = await wire.line();
      if (line === null) {
        return;
      }
      const op = await this.read(wire, socket, line);
      if (op === null) {
        continue;
      }
      this.route(op);
      this.push(op);
    }
  }

  async read(wire, socket, line) {
    const parts = decoder.decode(line).split(/\s+/).filter(Boolean);
    if (parts.length === 0) {
      return null;
    }
    const verb = parts[0].toUpperCase();
    const raw = (i) => Buffer.from(parts[i]);
    switch (verb) {
      case "PING":
        socket.write("PONG\r\n");
        return new Op("PING");
      case "PONG":
        return new Op("PONG");
      case "CONNECT":
        this.connect = JSON.parse(decoder.decode(line.subarray("CONNECT ".length)));
        return new Op("CONNECT", { connect: this.connect });
      case "SUB":
        // `SUB <subject> [queue group] <sid>`.
        return new Op("SUB", {
          subject: raw(1),
          queueGroup: parts.length === 4 ? raw(2) : null,
          sid: Number(parts.at(-1)),
        });
      case "UNSUB":
        return new Op("UNSUB", { sid: Number(parts[1]), maxMsgs: parts.length === 3 ? Number(parts[2]) : null });
      case "PUB":
        // `PUB <subject> [reply-to] <#bytes>`.
        return new Op("PUB", {
          subject: raw(1),
          replyTo: parts.length === 4 ? raw(2) : null,
          payload: await wire.payload(Number(parts.at(-1))),
        });
      case "HPUB": {
        // `HPUB <subject> [reply-to] <#header bytes> <#total bytes>`.
        const headerLength = Number(parts.at(-2));
        const body = await wire.payload(Number(parts.at(-1)));
        const { entries, status } = parseHeaderBlock(body.subarray(0, headerLength));
        return new Op("HPUB", {
          subject: raw(1),
          replyTo: parts.length === 5 ? raw(2) : null,
          payload: Buffer.from(body.subarray(headerLength)),
          headers: entries,
          status,
        });
      }
      default:
        throw new Error(`the client wrote an unknown operation: ${decoder.decode(line)}`);
    }
  }

  route(op) {
    if (op.verb === "SUB") {
      this.subscriptions.push({
        pattern: decoder.decode(op.subject),
        queueGroup: op.queueGroup === null ? null : decoder.decode(op.queueGroup),
        sid: op.sid,
        delivered: 0,
        maxMsgs: null,
      });
      return;
    }
    if (op.verb === "UNSUB") {
      for (const subscription of [...this.subscriptions]) {
        if (subscription.sid !== op.sid) {
          continue;
        }
        if (op.maxMsgs === null || subscription.delivered >= op.maxMsgs) {
          this.subscriptions.splice(this.subscriptions.indexOf(subscription), 1);
        } else {
          subscription.maxMsgs = op.maxMsgs;
        }
      }
      return;
    }
    if (op.verb !== "PUB" && op.verb !== "HPUB") {
      return;
    }
    const subject = decoder.decode(op.subject);
    let answered = false;
    for (const { subject: pattern, payload, headers } of this.responders) {
      if (matches(pattern, subject) && op.replyTo !== null) {
        this.deliver(decoder.decode(op.replyTo), payload, headers);
        answered = true;
      }
    }
    // The reply subject travels with the publication: it is what a
    // responder answers to.
    const delivered = this.deliver(subject, op.payload, op.headers, null, op.replyTo);
    if (delivered || answered || op.replyTo === null) {
      return;
    }
    // No interest in the request's subject, so the fast no-responder
    // answer, which is only sent where the client negotiated it.
    if (this.connect?.no_responders && this.connect?.headers) {
      this.deliver(decoder.decode(op.replyTo), Buffer.alloc(0), null, 503);
    }
  }

  /** One copy per matching subscription, one per queue group. */
  deliver(subject, payload, headers, status = null, replyTo = null) {
    const chosen = [];
    const groups = new Set();
    for (const subscription of this.subscriptions) {
      if (!matches(subscription.pattern, subject)) {
        continue;
      }
      if (subscription.queueGroup !== null) {
        if (groups.has(subscription.queueGroup)) {
          continue;
        }
        groups.add(subscription.queueGroup);
      }
      chosen.push(subscription);
    }
    for (const subscription of chosen) {
      this.writer.write(
        (headers && headers.length > 0) || status !== null
          ? hmsg(subject, subscription.sid, payload, headers, status, replyTo)
          : msg(subject, subscription.sid, payload, replyTo),
      );
      subscription.delivered += 1;
      if (subscription.maxMsgs !== null && subscription.delivered >= subscription.maxMsgs) {
        this.subscriptions.splice(this.subscriptions.indexOf(subscription), 1);
      }
    }
    return chosen.length > 0;
  }

  push(op) {
    const waiter = this.waiting.shift();
    if (waiter) {
      waiter(op);
    } else {
      this.queue.push(op);
    }
  }

  // ---- what a test drives ----

  /** Answers every request published to `subject` with `payload`. */
  respondTo(subject, payload = Buffer.alloc(0), headers = null) {
    this.responders.push({ subject, payload, headers });
  }

  /** The next operation the client sent. */
  op() {
    const queued = this.queue.shift();
    if (queued) {
      return Promise.resolve(queued);
    }
    return new Promise((resolve) => this.waiting.push(resolve));
  }

  /** Operations up to and including the first with this verb. The
   * handshake writes a CONNECT and a PING before anything a test asked for,
   * and a test that cares about neither says so with this. */
  async opsUntil(verb) {
    const got = [];
    for (;;) {
      got.push(await this.op());
      if (got.at(-1).verb === verb) {
        return got;
      }
    }
  }

  /** Raw octets to the client, for the cases a helper does not cover. */
  send(data) {
    this.writer.write(bufferOf(data));
  }

  sendMsg(subject, sid, payload = Buffer.alloc(0), replyTo = null) {
    this.writer.write(msg(subject, sid, payload, replyTo));
  }

  sendInfo(info) {
    this.writer.write(`INFO ${JSON.stringify(info)}\r\n`);
  }
}

/** A request's mandatory reply window for a request that is expected to be
 * answered: an hour is more than any CI job lasts, so the job's own budget
 * is what ends a hang (the Python package's waits.PATIENT). */
export const PATIENT_MS = 3_600_000;

export const bytes = (text) => encoder.encode(text);
export const textOf = (b) => decoder.decode(b);
