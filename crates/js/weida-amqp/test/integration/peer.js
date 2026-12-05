// A scripted AMQP 1.0 peer for the tests to talk to (the Python package's
// tests/integration/peer.py): not a broker, it holds no nodes and remembers
// nothing beyond one link. It is the other end of the exchanges the tests
// need, written by hand so the assertions are about what this package put
// on the wire, and its encoder is independent of the package's own: a
// delivery whose sections are hand-made octets is read by a decoder that
// has never seen the package's encoder.
//
// The frame encoder is deliberately minimal: the eight-octet header, a
// described list for the performative, and the few field layouts these
// tests need; the reader of a performative's fields knows the scalars and
// skips a described list. It is not a codec and must not grow into one.
import net from "node:net";
import tls from "node:tls";

// Part 2 section 2.7's descriptors.
export const OPEN = 0x10;
export const BEGIN = 0x11;
export const ATTACH = 0x12;
export const FLOW = 0x13;
export const TRANSFER = 0x14;
export const DISPOSITION = 0x15;
export const DETACH = 0x16;
export const END = 0x17;
export const CLOSE = 0x18;
export const ERROR = 0x1d;

// Part 3 section 3.4's outcomes, and section 3.2's body sections.
export const ACCEPTED = 0x24;
export const REJECTED = 0x25;
export const RELEASED = 0x26;
export const MODIFIED = 0x27;
export const DATA = 0x75;
export const AMQP_VALUE = 0x77;

export const HEADER = Buffer.from("AMQP\x00\x01\x00\x00", "latin1");
export const SASL_HEADER = Buffer.from("AMQP\x03\x01\x00\x00", "latin1");
export const TLS_HEADER = Buffer.from("AMQP\x02\x01\x00\x00", "latin1");

// Part 5 section 5.3.3's performatives.
const SASL_MECHANISMS = 0x40;
const SASL_INIT = 0x41;
const SASL_OUTCOME = 0x44;

const u32 = (n) => {
  const b = Buffer.alloc(4);
  b.writeUInt32BE(n);
  return b;
};

function variable(small, large, octets) {
  return octets.length < 256
    ? Buffer.concat([Buffer.from([small, octets.length]), octets])
    : Buffer.concat([Buffer.from([large]), u32(octets.length), octets]);
}

export const encodeString = (text) => variable(0xa1, 0xb1, Buffer.from(text, "utf8"));
export const encodeSymbol = (text) => variable(0xa3, 0xb3, Buffer.from(text, "ascii"));
export const encodeBinary = (octets) => variable(0xa0, 0xb0, Buffer.from(octets));
export const encodeUint = (n) =>
  n === 0 ? Buffer.from([0x43]) : n < 256 ? Buffer.from([0x52, n]) : Buffer.concat([Buffer.from([0x70]), u32(n)]);
export const encodeUshort = (n) => Buffer.from([0x60, n >> 8, n & 0xff]);
export const encodeBool = (flag) => Buffer.from([flag ? 0x41 : 0x42]);
export const NULL = Buffer.from([0x40]);

/** A `list32`, always: these tests care about correctness, not
 * compactness. */
export function encodeListFull(items) {
  const body = Buffer.concat(items);
  return Buffer.concat([Buffer.from([0xd0]), u32(body.length + 4), u32(items.length), body]);
}

/** `0x00`, a `smallulong` descriptor, and the list it describes. */
export function described(code, items) {
  return Buffer.concat([Buffer.from([0x00, 0x53, code]), encodeListFull(items)]);
}

/** An `error` (Part 2 section 2.8.14): a condition and a description. */
export function error(condition, description) {
  return described(ERROR, [encodeSymbol(condition), encodeString(description)]);
}

/** One frame: `kind` 0 is AMQP, 1 is SASL (Part 2 section 2.3.1). */
export function frame(channel, body, payload = Buffer.alloc(0), kind = 0) {
  const size = 8 + body.length + payload.length;
  const head = Buffer.alloc(8);
  head.writeUInt32BE(size, 0);
  head[4] = 2;
  head[5] = kind;
  head.writeUInt16BE(channel, 6);
  return Buffer.concat([head, body, payload]);
}

/** One `data` section, as a message body. */
export function dataSection(payload) {
  return Buffer.concat([Buffer.from([0x00, 0x53, DATA]), encodeBinary(payload)]);
}

/** One `amqp-value` section holding a string. */
export function valueSection(text) {
  return Buffer.concat([Buffer.from([0x00, 0x53, AMQP_VALUE]), encodeString(text)]);
}

/** The offset of the first element of a described list, and where the
 * list ends. Both list constructors have to be read: the client encodes
 * canonically, `list8` for a performative that fits and `list32` for one
 * that does not, and a reader that assumed one form would be right against
 * this client and wrong against a broker's. */
function listItems(body, at = 3) {
  const kind = body[at];
  if (kind === 0x45) {
    return [at + 1, at + 1, 0];
  }
  if (kind === 0xc0) {
    return [at + 3, at + 2 + body[at + 1], body[at + 2]];
  }
  if (kind === 0xd0) {
    return [at + 9, at + 5 + body.readUInt32BE(at + 1), body.readUInt32BE(at + 5)];
  }
  throw new Error(`not a described list: 0x${kind.toString(16)}`);
}

/** One field at `at`: `[value, next]`, for the scalars a performative of
 * these tests carries; a described value is `{ descriptor, fields }`. */
function field(body, at) {
  const code = body[at];
  switch (code) {
    case 0x40:
      return [null, at + 1];
    case 0x41:
      return [true, at + 1];
    case 0x42:
      return [false, at + 1];
    case 0x56:
      return [body[at + 1] !== 0, at + 2];
    case 0x43:
    case 0x44:
      return [0, at + 1];
    case 0x50:
    case 0x52:
    case 0x53:
      return [body[at + 1], at + 2];
    case 0x60:
      return [body.readUInt16BE(at + 1), at + 3];
    case 0x70:
      return [body.readUInt32BE(at + 1), at + 5];
    case 0x80:
      return [Number(body.readBigUInt64BE(at + 1)), at + 9];
    case 0xa0:
    case 0xa1:
    case 0xa3: {
      const octets = body.subarray(at + 2, at + 2 + body[at + 1]);
      return [code === 0xa0 ? Buffer.from(octets) : octets.toString("utf8"), at + 2 + body[at + 1]];
    }
    case 0xb0:
    case 0xb1:
    case 0xb3: {
      const length = body.readUInt32BE(at + 1);
      const octets = body.subarray(at + 5, at + 5 + length);
      return [code === 0xb0 ? Buffer.from(octets) : octets.toString("utf8"), at + 5 + length];
    }
    case 0x00: {
      const [descriptor, after] = field(body, at + 1);
      const [first, end, count] = listItems(body, after);
      return [{ descriptor, fields: fields(body, first, count) }, end];
    }
    default:
      throw new Error(`the scripted peer does not read constructor 0x${code.toString(16)}`);
  }
}

function fields(body, at, count) {
  const out = [];
  for (let i = 0; i < count; i++) {
    let value;
    [value, at] = field(body, at);
    out.push(value);
  }
  return out;
}

/** The fields of a performative, in order. */
export function performativeFields(body) {
  const [first, , count] = listItems(body);
  return fields(body, first, count);
}

/** The first field of a described list, as a string: attach's `name`,
 * which the answer has to echo. */
export function firstString(body) {
  const [name] = performativeFields(body);
  if (typeof name !== "string") {
    throw new Error("the first field is not a string");
  }
  return name;
}

/** One accepted connection, read a frame at a time. */
export class Peer {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.ended = false;
    this.wake = null;
    this.channel = 4;
    this.handle = 11;
    this.deliveryId = 0;
    this.onData = (chunk) => {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      this.wake?.();
    };
    this.onEnd = () => {
      this.ended = true;
      this.wake?.();
    };
    socket.on("data", this.onData);
    socket.on("end", this.onEnd);
    socket.on("close", this.onEnd);
    socket.on("error", this.onEnd);
  }

  /** Stops reading the socket, for one that changes hands (layered TLS). */
  detach() {
    this.socket.off("data", this.onData);
    this.socket.off("end", this.onEnd);
    this.socket.off("close", this.onEnd);
    this.socket.off("error", this.onEnd);
  }

  async exactly(count) {
    while (this.buffer.length < count) {
      if (this.ended) {
        throw new Error("EOF: the client closed the connection");
      }
      await new Promise((resolve) => {
        this.wake = resolve;
      });
      this.wake = null;
    }
    const out = this.buffer.subarray(0, count);
    this.buffer = this.buffer.subarray(count);
    return out;
  }

  /** Waits until the client has closed the socket. */
  async closed() {
    while (!this.ended) {
      await new Promise((resolve) => {
        this.wake = resolve;
      });
      this.wake = null;
    }
  }

  async readFrame() {
    const head = await this.exactly(8);
    const size = head.readUInt32BE(0);
    const body = await this.exactly(size - 8);
    return { channel: head.readUInt16BE(6), body: Buffer.from(body) };
  }

  /** The next frame's descriptor code and its raw body; an empty frame is
   * the keep-alive and passed over. */
  async readPerformative() {
    for (;;) {
      const { body } = await this.readFrame();
      if (body.length === 0) {
        continue;
      }
      if (body[0] !== 0x00) {
        throw new Error(`not a performative: ${body.subarray(0, 4).toString("hex")}`);
      }
      return { code: body[2], body };
    }
  }

  /** The next performative, which must be `code`, as its fields. */
  async expect(code) {
    const performative = await this.readPerformative();
    if (performative.code !== code) {
      throw new Error(`expected 0x${code.toString(16)}, got 0x${performative.code.toString(16)}`);
    }
    return performativeFields(performative.body);
  }

  write(data) {
    this.socket.write(data);
  }

  /** The SASL layer of a server that offers `mechanism` and accepts the
   * client's init: returns `[mechanism, initialResponse]` as the client
   * sent them. Call it before `handshake`. */
  async sasl(mechanism) {
    const header = await this.exactly(8);
    if (!Buffer.from(header).equals(SASL_HEADER)) {
      throw new Error(`expected the SASL header, got ${Buffer.from(header).toString("hex")}`);
    }
    this.write(SASL_HEADER);
    // An array of one symbol: the element constructor is shared.
    const element = encodeSymbol(mechanism).subarray(1);
    const array = Buffer.concat([Buffer.from([0xf0]), u32(element.length + 5), u32(1), Buffer.from([0xa3]), element]);
    this.write(frame(0, described(SASL_MECHANISMS, [array]), Buffer.alloc(0), 1));
    const { body } = await this.readFrame();
    if (body[2] !== SASL_INIT) {
      throw new Error(`expected sasl-init, got 0x${body[2].toString(16)}`);
    }
    const [chosen, response] = performativeFields(body);
    this.write(frame(0, described(SASL_OUTCOME, [Buffer.from([0x50, 0x00])]), Buffer.alloc(0), 1));
    return [chosen, response];
  }

  async handshake() {
    const header = await this.exactly(8);
    if (!Buffer.from(header).equals(HEADER)) {
      throw new Error(`expected the AMQP header, got ${Buffer.from(header).toString("hex")}`);
    }
    this.write(HEADER);
    await this.expect(OPEN);
    // container-id, hostname, max-frame-size, channel-max
    this.write(frame(0, described(OPEN, [encodeString("scripted-peer"), NULL, encodeUint(65536), encodeUshort(15)])));
  }

  async answerBegin(incomingWindow = 400) {
    await this.expect(BEGIN);
    this.write(
      frame(
        this.channel,
        described(BEGIN, [
          encodeUshort(0), // remote-channel: the client's
          encodeUint(0), // next-outgoing-id
          encodeUint(incomingWindow),
          encodeUint(400), // outgoing-window
          encodeUint(255), // handle-max
        ]),
      ),
    );
  }

  /**
   * The answering attach, in the role opposite the client's: `roleIsSender`
   * is this peer's role, so a client that attached as a sender gets false.
   * The name is echoed rather than chosen: the answer is correlated by name,
   * because the two ends pick their handles independently, so an answer
   * naming something else is an unsolicited attach.
   */
  async answerAttach(roleIsSender, name = null) {
    const { body } = await this.readPerformative();
    if (body[2] !== ATTACH) {
      throw new Error(`expected attach, got 0x${body[2].toString(16)}`);
    }
    const items = [
      encodeString(name ?? firstString(body)),
      encodeUint(this.handle),
      // `role` is a boolean and true means receiver (Part 2 section
      // 2.7.3), so a peer that is the sender encodes false.
      encodeBool(!roleIsSender),
      Buffer.from([0x50, 0x02]), // snd-settle-mode: mixed
      Buffer.from([0x50, 0x00]), // rcv-settle-mode: first
      described(0x28, [encodeString("q")]), // source
      described(0x29, [encodeString("q")]), // target
      NULL, // unsettled
      encodeBool(false), // incomplete-unsettled
      roleIsSender ? encodeUint(0) : NULL, // initial-delivery-count
    ];
    this.write(frame(this.channel, described(ATTACH, items)));
  }

  /** A flow carrying link credit, for a client that is the sender. A frame
   * names the link by the sending end's handle: each end numbers
   * independently. */
  grantCredit(credit, deliveryCount = 0) {
    const items = [
      encodeUint(0), // next-incoming-id
      encodeUint(400), // incoming-window
      encodeUint(0), // next-outgoing-id
      encodeUint(400), // outgoing-window
      encodeUint(this.handle),
      encodeUint(deliveryCount),
      encodeUint(credit),
      encodeUint(0), // available
      encodeBool(false), // drain
      encodeBool(false), // echo
    ];
    this.write(frame(this.channel, described(FLOW, items)));
  }

  /** The next transfer, with the payload that followed it: everything
   * after the described list, whose own size field says where that is. */
  async readTransfer() {
    const { body } = await this.readPerformative();
    if (body[2] !== TRANSFER) {
      throw new Error(`expected transfer, got 0x${body[2].toString(16)}`);
    }
    const [, end] = listItems(body);
    return body.subarray(end);
  }

  /** A disposition from the receiver, settled, of `outcome` (a descriptor
   * code), or of the octets of a whole described state. */
  settle(outcome = ACCEPTED, first = 0, last = null) {
    const items = [
      encodeBool(true), // role: receiver
      encodeUint(first),
      last === null ? NULL : encodeUint(last),
      encodeBool(true), // settled
      typeof outcome === "number" ? described(outcome, []) : outcome,
    ];
    this.write(frame(this.channel, described(DISPOSITION, items)));
  }

  /** A transfer from this peer, for a client that is the receiver. */
  sendTransfer(payload, { deliveryId = null, settled = false } = {}) {
    let id = deliveryId;
    if (id === null) {
      id = this.deliveryId;
      this.deliveryId += 1;
    }
    const items = [
      encodeUint(this.handle),
      encodeUint(id),
      encodeBinary(Buffer.from(`t-${id}`)),
      encodeUint(0), // message-format
      encodeBool(settled),
      encodeBool(false), // more
    ];
    this.write(frame(this.channel, described(TRANSFER, items), payload));
  }

  /** A detach from this peer, closed, with an `error` when given. */
  sendDetach(errorOctets = null) {
    this.write(
      frame(this.channel, described(DETACH, [encodeUint(this.handle), encodeBool(true), errorOctets ?? NULL])),
    );
  }

  /** An end from this peer, with an `error` when given. */
  sendEnd(errorOctets = null) {
    this.write(frame(this.channel, described(END, [errorOctets ?? NULL])));
  }

  /** Reads until the client's close and answers it. */
  async expectClose() {
    for (;;) {
      const { code } = await this.readPerformative();
      if (code === CLOSE) {
        break;
      }
    }
    this.write(frame(0, described(CLOSE, [NULL])));
  }
}

/** The servers not closed yet. */
const live = new Set();

/** Closes every server a test left open (a test that failed before its own
 * `close()`), so the test process can end: `after(closeAll)` in each file. */
export function closeAll() {
  for (const server of [...live]) {
    server.close();
  }
}

/**
 * A listener on a free loopback port that runs `script(peer)` for each
 * connection. With `tls` (node:tls server options) it speaks TLS: from the
 * first octet (`direct`, what `amqps` means) or, with `layered`, after the
 * TLS protocol header exchanged in the clear on the same socket (Part 5
 * section 5.2). `failures` collects what a script threw, `connections`
 * counts them, and `close()` ends the listener and every open socket.
 */
export class Server {
  static async start(script, { tls: tlsOptions = null, layered = false } = {}) {
    const server = new Server();
    server.failures = [];
    server.connections = 0;
    server.sockets = new Set();
    live.add(server);
    const run = async (socket) => {
      try {
        await script(new Peer(socket));
      } catch (failure) {
        server.failures.push(failure);
      } finally {
        socket.destroy();
      }
    };
    const upgrade = async (socket) => {
      const plain = new Peer(socket);
      try {
        const header = await plain.exactly(8);
        if (!Buffer.from(header).equals(TLS_HEADER)) {
          throw new Error(`expected the TLS header, got ${Buffer.from(header).toString("hex")}`);
        }
        plain.detach();
        socket.write(TLS_HEADER);
        const secure = new tls.TLSSocket(socket, { isServer: true, ...tlsOptions });
        await new Promise((resolve, reject) => {
          secure.once("secure", resolve);
          secure.once("error", reject);
        });
        await run(secure);
      } catch (failure) {
        server.failures.push(failure);
        socket.destroy();
      }
    };
    const serve = (socket) => {
      server.connections += 1;
      server.sockets.add(socket);
      socket.once("close", () => server.sockets.delete(socket));
      void (layered ? upgrade(socket) : run(socket));
    };
    if (tlsOptions === null || layered) {
      server.listener = net.createServer(serve);
    } else {
      server.listener = tls.createServer(tlsOptions, serve).on("tlsClientError", (failure) => {
        server.failures.push(failure);
      });
    }
    await new Promise((resolve, reject) => {
      server.listener.once("error", reject);
      server.listener.listen(0, "127.0.0.1", resolve);
    });
    server.port = server.listener.address().port;
    return server;
  }

  close() {
    live.delete(this);
    this.listener.close();
    for (const socket of this.sockets) {
      socket.destroy();
    }
  }
}
