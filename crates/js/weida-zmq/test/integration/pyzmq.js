// libzmq as the interop peer, through pyzmq in a Python subprocess
// (pyzmq_peer.py), the reference the Python package's interop suite runs
// against (docs/libraries/zmq-js.md section 8). Which Python: the one
// WEIDA_ZMQ_PYTHON names (a command line, words split on spaces), else
// `uv run --offline --no-project --with pyzmq python` where uv is on PATH,
// which answers only from uv's cache, so a test run never downloads. Where
// neither imports zmq, every interop test skips with the command that makes
// one available.
import { spawn, spawnSync } from "node:child_process";
import process from "node:process";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";

const PEER = fileURLToPath(new URL("./pyzmq_peer.py", import.meta.url));

function python() {
  const named = process.env.WEIDA_ZMQ_PYTHON;
  if (named) {
    return named.split(" ").filter(Boolean);
  }
  return ["uv", "run", "--offline", "--no-project", "--with", "pyzmq", "python"];
}

const COMMAND = python();

function probe() {
  const [program, ...args] = COMMAND;
  const result = spawnSync(
    program,
    [...args, "-c", "import json, zmq; print(json.dumps([zmq.__version__, zmq.zmq_version(), zmq.has('curve')]))"],
    { encoding: "utf8" },
  );
  if (result.error || result.status !== 0) {
    return null;
  }
  const [pyzmq, libzmq, curve] = JSON.parse(result.stdout.trim().split("\n").at(-1));
  return { pyzmq, libzmq, curve };
}

/** pyzmq's and libzmq's versions and whether CURVE is there, or null. */
export const PYZMQ = probe();

/** node:test's options of a test that needs pyzmq. */
export const needsPyzmq = {
  skip:
    PYZMQ === null
      ? "pyzmq is absent: set WEIDA_ZMQ_PYTHON to a Python that imports zmq, or put pyzmq in uv's cache once with: uv run --no-project --with pyzmq python -c 'import zmq'"
      : false,
};

/** The same, for a test that also needs libzmq's CURVE (libsodium). */
export const needsCurve = {
  skip: needsPyzmq.skip || (PYZMQ.curve ? false : "the installed libzmq has no CURVE; it needs libsodium"),
};

const hex = (frame) => Buffer.from(frame.buffer, frame.byteOffset, frame.byteLength).toString("hex");
const unhex = (text) => new Uint8Array(Buffer.from(text, "hex"));

/** One pyzmq process: requests answered in order. */
export class Pyzmq {
  constructor() {
    const [program, ...args] = COMMAND;
    this.child = spawn(program, [...args, PEER], { stdio: ["pipe", "pipe", "inherit"] });
    this.answers = createInterface({ input: this.child.stdout })[Symbol.asyncIterator]();
    this.queue = Promise.resolve();
  }

  /** Sends `request` and resolves with its answer; a failure in the peer
   * rejects with its words. */
  request(request) {
    const answer = this.queue.then(async () => {
      this.child.stdin.write(`${JSON.stringify(request)}\n`);
      const { value, done } = await this.answers.next();
      if (done) {
        throw new Error(`the pyzmq peer ended before answering ${JSON.stringify(request)}`);
      }
      const parsed = JSON.parse(value);
      if (parsed.error) {
        throw new Error(`pyzmq: ${parsed.error}`);
      }
      return parsed;
    });
    this.queue = answer.catch(() => {});
    return answer;
  }

  async socket(kind) {
    const { id } = await this.request({ op: "socket", kind });
    return new Foreign(this, id, kind);
  }

  async close() {
    await this.request({ op: "close" });
    await new Promise((resolve) => {
      if (this.child.exitCode !== null) {
        resolve();
      } else {
        this.child.once("exit", resolve);
      }
    });
  }
}

/** A socket of the pyzmq peer. */
export class Foreign {
  constructor(peer, id, kind) {
    this.peer = peer;
    this.id = id;
    this.kind = kind;
  }

  async bind() {
    return (await this.peer.request({ op: "bind", id: this.id })).endpoint;
  }

  async connect(endpoint) {
    await this.peer.request({ op: "connect", id: this.id, endpoint });
  }

  async subscribe(prefix) {
    await this.peer.request({ op: "subscribe", id: this.id, prefix: hex(prefix) });
  }

  /** A socket attribute of pyzmq's (`plain_server`, `curve_secretkey`, ...);
   * bytes go as bytes. */
  async set(name, value) {
    await this.peer.request({ op: "set", id: this.id, name, value: value instanceof Uint8Array ? hex(value) : value });
  }

  async send(frames) {
    await this.peer.request({ op: "send", id: this.id, frames: frames.map(hex) });
  }

  async recv() {
    return (await this.peer.request({ op: "recv", id: this.id })).frames.map(unhex);
  }

  async tryRecv() {
    const { frames } = await this.peer.request({ op: "try_recv", id: this.id });
    return frames === null ? null : frames.map(unhex);
  }
}
