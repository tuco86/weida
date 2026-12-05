// A scripted MQTT 5.0 peer: the broker side of a few packets, over a
// socket (the Python package's tests/integration/peer.py). No broker is
// needed for what these tests are about (a TLS handshake, the AUTH rounds of
// enhanced authentication, a publish that is never acknowledged), and none
// could be made to misbehave on cue. The peer reads one packet at a time and
// answers what the test tells it to; everything else is the test's own
// assertions about what the client sent.
import net from "node:net";
import tls from "node:tls";

export const CONNECT = 1;
export const CONNACK = 2;
export const PUBLISH = 3;
export const PUBACK = 4;
export const SUBSCRIBE = 8;
export const SUBACK = 9;
export const UNSUBSCRIBE = 10;
export const UNSUBACK = 11;
export const DISCONNECT = 14;
export const AUTH = 15;

// The value of each property a CONNECT or AUTH carries, by identifier
// (3.1.2.11).
const PROPERTY_TYPES = {
  0x01: "byte", 0x02: "u32", 0x03: "str", 0x08: "str", 0x09: "bin", 0x0b: "varint",
  0x11: "u32", 0x12: "str", 0x13: "u16", 0x15: "str", 0x16: "bin", 0x17: "byte",
  0x18: "u32", 0x19: "byte", 0x1a: "str", 0x1c: "str", 0x1f: "str", 0x21: "u16",
  0x22: "u16", 0x23: "u16", 0x24: "byte", 0x25: "byte", 0x26: "pair", 0x27: "u32",
  0x28: "byte", 0x29: "byte", 0x2a: "byte",
};

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export function bytes(text) {
  return encoder.encode(text);
}

function concat(...parts) {
  return Buffer.concat(parts.map((p) => Buffer.from(p)));
}

export function varint(value) {
  const out = [];
  for (;;) {
    const byte = value & 0x7f;
    value >>>= 7;
    out.push(byte | (value ? 0x80 : 0));
    if (!value) {
      return Uint8Array.from(out);
    }
  }
}

function u16(n) {
  return Uint8Array.of(n >> 8, n & 0xff);
}

export function string(text) {
  const data = bytes(text);
  return concat(u16(data.length), data);
}

export function binary(data) {
  return concat(u16(data.length), data);
}

export function packet(kind, flags, body) {
  return concat(Uint8Array.of((kind << 4) | flags), varint(body.length), body);
}

/** A property block from `[identifier, encoded value]` pairs. */
export function properties(...items) {
  const body = concat(...items.flatMap(([id, value]) => [Uint8Array.of(id), value]));
  return concat(varint(body.length), body);
}

export function connack({ sessionPresent = false, reason = 0, props = Uint8Array.of(0) } = {}) {
  return packet(CONNACK, 0, concat(Uint8Array.of(sessionPresent ? 1 : 0, reason), props));
}

export function auth(reason, method, data = null) {
  const items = [[0x15, string(method)]];
  if (data !== null) {
    items.push([0x16, binary(data)]);
  }
  return packet(AUTH, 0, concat(Uint8Array.of(reason), properties(...items)));
}

export function suback(packetId, ...codes) {
  return packet(SUBACK, 0, concat(u16(packetId), Uint8Array.of(0), Uint8Array.from(codes)));
}

export function unsuback(packetId, ...codes) {
  return packet(UNSUBACK, 0, concat(u16(packetId), Uint8Array.of(0), Uint8Array.from(codes)));
}

/** A PUBLISH; at QoS 1 and 2 it carries `packetId`. */
export function publish(topic, payload, { qos = 0, packetId = 0 } = {}) {
  const id = qos > 0 ? u16(packetId) : Uint8Array.of();
  return packet(PUBLISH, qos << 1, concat(string(topic), id, Uint8Array.of(0), payload));
}

function readVarint(body, offset) {
  let value = 0;
  let shift = 0;
  for (;;) {
    const byte = body[offset++];
    value |= (byte & 0x7f) << shift;
    if (!(byte & 0x80)) {
      return [value, offset];
    }
    shift += 7;
  }
}

/** The properties at `offset`, as a Map of identifier to the list of its
 * values (strings, Uint8Arrays, numbers or [name, value] pairs). */
function readProperties(body, offset) {
  const [length, start] = readVarint(body, offset);
  const end = start + length;
  const found = new Map();
  let at = start;
  while (at < end) {
    const id = body[at++];
    const kind = PROPERTY_TYPES[id];
    let value;
    if (kind === "byte") {
      value = body[at];
      at += 1;
    } else if (kind === "u16") {
      value = body.readUInt16BE(at);
      at += 2;
    } else if (kind === "u32") {
      value = body.readUInt32BE(at);
      at += 4;
    } else if (kind === "varint") {
      [value, at] = readVarint(body, at);
    } else if (kind === "str" || kind === "bin") {
      const size = body.readUInt16BE(at);
      const raw = body.subarray(at + 2, at + 2 + size);
      value = kind === "str" ? decoder.decode(raw) : new Uint8Array(raw);
      at += 2 + size;
    } else {
      const keySize = body.readUInt16BE(at);
      const key = decoder.decode(body.subarray(at + 2, at + 2 + keySize));
      at += 2 + keySize;
      const valueSize = body.readUInt16BE(at);
      value = [key, decoder.decode(body.subarray(at + 2, at + 2 + valueSize))];
      at += 2 + valueSize;
    }
    if (!found.has(id)) {
      found.set(id, []);
    }
    found.get(id).push(value);
  }
  return [found, end];
}

/** The client identifier, flags and properties of a CONNECT's body. */
export function parseConnect(body) {
  const size = body.readUInt16BE(0);
  let offset = 2 + size + 1; // protocol name, version
  const flags = body[offset];
  offset += 1 + 2; // flags, keep alive
  const [props, after] = readProperties(body, offset);
  const idSize = body.readUInt16BE(after);
  return {
    clientId: decoder.decode(body.subarray(after + 2, after + 2 + idSize)),
    properties: props,
    flags,
  };
}

/** The reason code and properties of an AUTH's body. */
export function parseAuth(body) {
  if (body.length === 0) {
    return { reason: 0, properties: new Map() };
  }
  return { reason: body[0], properties: readProperties(body, 1)[0] };
}

/** One accepted connection, read a packet at a time. */
export class Peer {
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

  /** The next packet as `{ kind, flags, body }`. */
  async read() {
    const [first] = await this.exactly(1);
    let length = 0;
    let shift = 0;
    for (;;) {
      const [byte] = await this.exactly(1);
      length |= (byte & 0x7f) << shift;
      if (!(byte & 0x80)) {
        break;
      }
      shift += 7;
    }
    return { kind: first >> 4, flags: first & 0x0f, body: Buffer.from(await this.exactly(length)) };
  }

  send(data) {
    this.socket.write(data);
  }

  /** Reads and ignores everything until the client closes. */
  async drain() {
    try {
      for (;;) {
        await this.read();
      }
    } catch {
      // The client went.
    }
  }
}

/** A listener on a free loopback port that hands each connection to an
 * async script; with `tlsOptions` it speaks TLS (node:tls). `failures`
 * collects what a script threw, for the test to look at. */
export class Server {
  static async start(script, tlsOptions = null) {
    const server = new Server();
    server.failures = [];
    server.connections = 0;
    const serve = (socket) => {
      server.connections += 1;
      void (async () => {
        try {
          await script(new Peer(socket));
        } catch (failure) {
          server.failures.push(failure);
        } finally {
          socket.destroy();
        }
      })();
    };
    server.listener =
      tlsOptions === null
        ? net.createServer(serve)
        : tls.createServer(tlsOptions, serve).on("tlsClientError", () => {});
    await new Promise((resolve, reject) => {
      server.listener.once("error", reject);
      server.listener.listen(0, "127.0.0.1", resolve);
    });
    server.address = `127.0.0.1:${server.listener.address().port}`;
    return server;
  }

  close() {
    this.listener.close();
  }
}
