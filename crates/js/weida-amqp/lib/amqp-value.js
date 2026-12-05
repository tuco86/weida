// AMQP values at the C ABI's boundary: JavaScript values to the canonical
// encoding the library takes, and the encoding it returns back to
// JavaScript values (the Python package's weida_amqp/_amqp_value.py).
//
// The library carries every value that is not a scalar of the message
// builder (annotations, the footer, terminus filters and properties, a
// default outcome, a body that is not `data`) as encoded bytes and
// interprets none of them (docs/c/amqp.md, "Decisions"). This module is the
// small codec the JavaScript side needs for those bytes: the shapes a
// program writes and reads, not the type system of weida-amqp-codec.
//
// | JavaScript                                   | AMQP                                       |
// | -------------------------------------------- | ------------------------------------------ |
// | null                                         | null                                       |
// | boolean                                      | boolean                                    |
// | a safe integer number; a BigInt              | long (a BigInt above the long range: ulong) |
// | any other number                             | double                                     |
// | string                                       | string (a map key in an annotation-like section: symbol) |
// | AmqpSymbol                                   | symbol                                     |
// | Uint8Array, another ArrayBuffer view, ArrayBuffer | binary                                |
// | Uuid                                         | uuid                                       |
// | Array                                        | list                                       |
// | a plain object (string keys), a Map          | map                                        |
// | Described                                    | a described value                          |
//
// Decoding returns the same shapes: the integer types as a number (a long,
// ulong or timestamp past Number.MAX_SAFE_INTEGER as a BigInt), a float or
// double as a number, symbol as AmqpSymbol, uuid as Uuid, timestamp as its
// milliseconds, an array as an Array, a decimal as its octets, a char as a
// one-character string, and a map whose keys are all strings or symbols as a
// plain object keyed by their text (any other map as a Map).

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

/** An AMQP `symbol`: ASCII text that encodes as a symbol, not a string. */
export class AmqpSymbol {
  constructor(value) {
    if (typeof value !== "string") {
      throw new TypeError(`a symbol is a string, not ${value === null ? "null" : typeof value}`);
    }
    if (!/^[\x00-\x7f]*$/.test(value)) {
      throw new RangeError(`a symbol is ASCII: ${JSON.stringify(value)} is not`);
    }
    this.value = value;
    Object.freeze(this);
  }

  toString() {
    return this.value;
  }

  toJSON() {
    return this.value;
  }
}

/** A described value: a descriptor (an AmqpSymbol or an integer) and the
 * value it describes, as filters and outcomes are. */
export class Described {
  constructor(descriptor, value) {
    this.descriptor = descriptor;
    this.value = value;
    Object.freeze(this);
  }
}

const UUID_TEXT = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/** An AMQP `uuid`: its 16 octets, from the canonical text
 * (`"6ba7b810-9dad-11d1-80b4-00c04fd430c8"`) or the octets. */
export class Uuid {
  constructor(value) {
    let octets;
    if (typeof value === "string") {
      if (!UUID_TEXT.test(value)) {
        throw new RangeError(`${JSON.stringify(value)} is not a uuid in its canonical text`);
      }
      const hex = value.replaceAll("-", "");
      octets = new Uint8Array(16);
      for (let i = 0; i < 16; i++) {
        octets[i] = Number.parseInt(hex.slice(2 * i, 2 * i + 2), 16);
      }
    } else if (value instanceof Uint8Array || value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
      const view =
        value instanceof ArrayBuffer
          ? new Uint8Array(value)
          : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
      if (view.length !== 16) {
        throw new RangeError(`a uuid is 16 octets, not ${view.length}`);
      }
      octets = Uint8Array.from(view);
    } else {
      throw new TypeError("a uuid is its canonical text or its 16 octets");
    }
    /** The 16 octets, a copy. */
    this.bytes = octets;
    Object.freeze(this);
  }

  /** The canonical text, lower case. */
  toString() {
    const hex = Array.from(this.bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
  }

  toJSON() {
    return this.toString();
  }
}

const I64_MIN = -(2n ** 63n);
const I64_MAX = 2n ** 63n - 1n;
const U64_MAX = 2n ** 64n - 1n;

/** A growable buffer of octets. */
class Writer {
  constructor() {
    this.buffer = new Uint8Array(64);
    this.view = new DataView(this.buffer.buffer);
    this.length = 0;
  }

  reserve(n) {
    if (this.length + n <= this.buffer.length) {
      return;
    }
    let size = this.buffer.length * 2;
    while (size < this.length + n) {
      size *= 2;
    }
    const grown = new Uint8Array(size);
    grown.set(this.buffer.subarray(0, this.length));
    this.buffer = grown;
    this.view = new DataView(grown.buffer);
  }

  byte(b) {
    this.reserve(1);
    this.buffer[this.length++] = b;
  }

  octets(data) {
    this.reserve(data.length);
    this.buffer.set(data, this.length);
    this.length += data.length;
  }

  u32(n) {
    this.reserve(4);
    this.view.setUint32(this.length, n);
    this.length += 4;
  }

  /** `code` and an 8-octet value written by `write(view, offset)`. */
  fixed8(code, write) {
    this.byte(code);
    this.reserve(8);
    write(this.view, this.length);
    this.length += 8;
  }

  result() {
    return this.buffer.slice(0, this.length);
  }
}

function variable(out, small, large, data) {
  if (data.length < 256) {
    out.byte(small);
    out.byte(data.length);
  } else {
    out.byte(large);
    out.u32(data.length);
  }
  out.octets(data);
}

function isPlainObject(value) {
  if (value === null || typeof value !== "object") {
    return false;
  }
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function viewOf(value) {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
}

function encodeBigInt(out, value) {
  if (value >= I64_MIN && value <= I64_MAX) {
    out.fixed8(0x81, (view, at) => view.setBigInt64(at, value));
  } else if (value >= 0n && value <= U64_MAX) {
    out.fixed8(0x80, (view, at) => view.setBigUint64(at, value));
  } else {
    throw new RangeError(`${value} does not fit an AMQP long or ulong`);
  }
}

function encodeMapEntries(out, entries, symbolKeys) {
  const body = new Writer();
  let count = 0;
  for (const [key, item] of entries) {
    encodeInto(body, symbolKeys && typeof key === "string" ? new AmqpSymbol(key) : key, symbolKeys);
    encodeInto(body, item, symbolKeys);
    count += 2;
  }
  out.byte(0xd1);
  out.u32(body.length + 4);
  out.u32(count);
  out.octets(body.buffer.subarray(0, body.length));
}

function encodeInto(out, value, symbolKeys) {
  if (value === null) {
    out.byte(0x40);
  } else if (typeof value === "boolean") {
    out.byte(value ? 0x41 : 0x42);
  } else if (value instanceof AmqpSymbol) {
    variable(out, 0xa3, 0xb3, encoder.encode(value.value));
  } else if (typeof value === "bigint") {
    encodeBigInt(out, value);
  } else if (typeof value === "number") {
    if (Number.isSafeInteger(value)) {
      out.fixed8(0x81, (view, at) => view.setBigInt64(at, BigInt(value)));
    } else {
      out.fixed8(0x82, (view, at) => view.setFloat64(at, value));
    }
  } else if (typeof value === "string") {
    variable(out, 0xa1, 0xb1, encoder.encode(value));
  } else if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    variable(out, 0xa0, 0xb0, viewOf(value));
  } else if (value instanceof Uuid) {
    out.byte(0x98);
    out.octets(value.bytes);
  } else if (Array.isArray(value)) {
    if (value.length === 0) {
      out.byte(0x45);
      return;
    }
    const items = new Writer();
    for (const item of value) {
      encodeInto(items, item, symbolKeys);
    }
    out.byte(0xd0);
    out.u32(items.length + 4);
    out.u32(value.length);
    out.octets(items.buffer.subarray(0, items.length));
  } else if (value instanceof Map) {
    encodeMapEntries(out, value.entries(), symbolKeys);
  } else if (value instanceof Described) {
    out.byte(0x00);
    encodeInto(out, value.descriptor, symbolKeys);
    encodeInto(out, value.value, symbolKeys);
  } else if (isPlainObject(value)) {
    encodeMapEntries(out, Object.entries(value), symbolKeys);
  } else {
    const what = value === undefined ? "undefined" : (value?.constructor?.name ?? typeof value);
    throw new TypeError(`${what} has no AMQP encoding`);
  }
}

/** The encoding of `value`. `symbolKeys` makes the string keys of every map
 * symbols, which is what annotations, footers and filters have. */
export function encode(value, { symbolKeys = false } = {}) {
  const out = new Writer();
  encodeInto(out, value, Boolean(symbolKeys));
  return out.result();
}

/** The encoding of a map-valued argument (annotations, the footer, a
 * filter, node properties): a plain object or a Map, its string keys
 * symbols. */
export function encodeMap(name, value) {
  if (!(value instanceof Map) && !isPlainObject(value)) {
    throw new TypeError(`${name} is a map: a plain object or a Map`);
  }
  return encode(value, { symbolKeys: true });
}

// ---- decoding ----

const FIXED = new Map([
  [0x50, 1], [0x51, 1], [0x52, 1], [0x53, 1], [0x54, 1], [0x55, 1], [0x56, 1],
  [0x60, 2], [0x61, 2],
  [0x70, 4], [0x71, 4], [0x72, 4], [0x73, 4], [0x74, 4],
  [0x80, 8], [0x81, 8], [0x82, 8], [0x83, 8], [0x84, 8],
  [0x94, 16], [0x98, 16],
]); // prettier-ignore

function cutShort() {
  return new RangeError("a value is cut short");
}

/** A 64-bit integer as a number where it is safe, else as a BigInt. */
function integer64(value) {
  return value >= -BigInt(Number.MAX_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)
    ? Number(value)
    : value;
}

/** The value of the constructor `code` of a scalar at `at`: `[value, next]`. */
function scalar(code, data, view, at) {
  switch (code) {
    case 0x40:
      return [null, at];
    case 0x41:
      return [true, at];
    case 0x42:
      return [false, at];
    case 0x43:
    case 0x44:
      return [0, at];
    case 0x45:
      return [[], at];
    default:
      break;
  }
  const width = FIXED.get(code);
  if (width !== undefined) {
    if (at + width > data.length) {
      throw cutShort();
    }
    const next = at + width;
    switch (code) {
      case 0x56:
        return [data[at] !== 0, next];
      case 0x50:
      case 0x52:
      case 0x53:
        return [data[at], next];
      case 0x51:
      case 0x54:
      case 0x55:
        return [view.getInt8(at), next];
      case 0x60:
        return [view.getUint16(at), next];
      case 0x61:
        return [view.getInt16(at), next];
      case 0x70:
        return [view.getUint32(at), next];
      case 0x71:
        return [view.getInt32(at), next];
      case 0x72:
        return [view.getFloat32(at), next];
      case 0x73:
        return [String.fromCodePoint(view.getUint32(at)), next];
      case 0x80:
        return [integer64(view.getBigUint64(at)), next];
      case 0x81:
      case 0x83:
        return [integer64(view.getBigInt64(at)), next];
      case 0x82:
        return [view.getFloat64(at), next];
      case 0x98:
        return [new Uuid(data.subarray(at, next)), next];
      default:
        // decimal32, decimal64, decimal128: their octets
        return [data.slice(at, next), next];
    }
  }
  if (code === 0xa0 || code === 0xa1 || code === 0xa3 || code === 0xb0 || code === 0xb1 || code === 0xb3) {
    const four = code >= 0xb0;
    if (at + (four ? 4 : 1) > data.length) {
      throw cutShort();
    }
    const length = four ? view.getUint32(at) : data[at];
    const start = at + (four ? 4 : 1);
    const end = start + length;
    if (end > data.length) {
      throw cutShort();
    }
    const octets = data.subarray(start, end);
    if (code === 0xa0 || code === 0xb0) {
      return [data.slice(start, end), end];
    }
    let text;
    try {
      text = decoder.decode(octets);
    } catch {
      throw new RangeError("a string is not UTF-8");
    }
    return [code === 0xa1 || code === 0xb1 ? text : new AmqpSymbol(text), end];
  }
  throw new RangeError(`constructor 0x${code.toString(16).padStart(2, "0")} is not an AMQP type`);
}

/** The map of decoded `[key, value]` pairs: a plain object where every key
 * is a string or a symbol and no two share a text, else a Map. */
function mapOf(pairs) {
  const texts = new Set();
  let plain = true;
  for (const [key] of pairs) {
    const text = typeof key === "string" ? key : key instanceof AmqpSymbol ? key.value : null;
    if (text === null || texts.has(text)) {
      plain = false;
      break;
    }
    texts.add(text);
  }
  if (!plain) {
    return new Map(pairs);
  }
  const object = {};
  for (const [key, item] of pairs) {
    Object.defineProperty(object, String(key), {
      value: item,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  }
  return object;
}

function decodeAt(data, view, at) {
  if (at >= data.length) {
    throw cutShort();
  }
  const code = data[at];
  at += 1;
  if (code === 0x00) {
    const [descriptor, afterDescriptor] = decodeAt(data, view, at);
    const [value, next] = decodeAt(data, view, afterDescriptor);
    return [new Described(descriptor, value), next];
  }
  if (code === 0xc0 || code === 0xd0 || code === 0xc1 || code === 0xd1 || code === 0xe0 || code === 0xf0) {
    const width = code === 0xc0 || code === 0xc1 || code === 0xe0 ? 1 : 4;
    if (at + 2 * width > data.length) {
      throw cutShort();
    }
    const size = width === 1 ? data[at] : view.getUint32(at);
    const count = width === 1 ? data[at + width] : view.getUint32(at + width);
    const end = at + width + size;
    if (end > data.length) {
      throw cutShort();
    }
    at += 2 * width;
    if (code === 0xe0 || code === 0xf0) {
      if (at >= data.length) {
        throw cutShort();
      }
      let element = data[at];
      at += 1;
      let descriptor;
      let described = false;
      if (element === 0x00) {
        // A described array: the descriptor, then the element constructor.
        [descriptor, at] = decodeAt(data, view, at);
        if (at >= data.length) {
          throw cutShort();
        }
        element = data[at];
        at += 1;
        described = true;
      }
      const items = [];
      for (let i = 0; i < count; i++) {
        let item;
        [item, at] = scalar(element, data, view, at);
        items.push(described ? new Described(descriptor, item) : item);
      }
      return [items, end];
    }
    const items = [];
    for (let i = 0; i < count; i++) {
      let item;
      [item, at] = decodeAt(data, view, at);
      items.push(item);
    }
    if (code === 0xc0 || code === 0xd0) {
      return [items, end];
    }
    if (count % 2 !== 0) {
      throw new RangeError("a map holds an odd number of values");
    }
    const pairs = [];
    for (let i = 0; i < count; i += 2) {
      pairs.push([items[i], items[i + 1]]);
    }
    return [mapOf(pairs), end];
  }
  return scalar(code, data, view, at);
}

/** The one value the octets `data` encode; a RangeError where they are not
 * exactly one. */
export function decode(data) {
  if (!(data instanceof ArrayBuffer || ArrayBuffer.isView(data))) {
    throw new TypeError("decode takes bytes (a Uint8Array)");
  }
  const octets = viewOf(data);
  const view = new DataView(octets.buffer, octets.byteOffset, octets.byteLength);
  const [value, at] = decodeAt(octets, view, 0);
  if (at !== octets.length) {
    throw new RangeError("octets follow the value");
  }
  return value;
}
