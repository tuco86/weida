// A scripted peer (the Python package's tests/integration/peer.py): a
// listening socket that reads one request head and answers with the bytes
// a test wrote, for what the package's own server would never send (a
// close-delimited body, a malformed head, a connection that drops
// mid-body), and a raw client for what its own client would never send.
import net from "node:net";

const encoder = new TextEncoder();
const CRLF2 = "\r\n\r\n";

export const bytes = (value) => (typeof value === "string" ? encoder.encode(value) : value);

/** Accepts connections one after another; for each, reads a request head
 * (up to the blank line), records it, sends the next script entry and
 * closes. An entry is a string or bytes, or an array of them sent one
 * after the other. */
export class Server {
  static async start(...script) {
    const peer = new Server(script);
    await new Promise((resolve) => peer.listener.listen(0, "127.0.0.1", resolve));
    peer.port = peer.listener.address().port;
    peer.url = `http://127.0.0.1:${peer.port}/`;
    return peer;
  }

  constructor(script) {
    this.script = script;
    /** The request heads, as latin-1 text. */
    this.requests = [];
    this.listener = net.createServer((socket) => this.#serve(socket));
  }

  #serve(socket) {
    const entry = this.script.shift();
    let head = "";
    let answered = false;
    socket.on("error", () => {});
    socket.on("data", (data) => {
      if (answered) {
        return;
      }
      head += data.toString("latin1");
      if (!head.includes(CRLF2)) {
        return;
      }
      answered = true;
      this.requests.push(head);
      for (const part of Array.isArray(entry) ? entry : [entry ?? ""]) {
        socket.write(bytes(part));
      }
      socket.end();
    });
  }

  close() {
    this.listener.close();
  }
}

/** Sends `request` on a fresh connection and resolves with everything the
 * server answered until it closed, as latin-1 text. */
export function rawExchange(port, request) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    const socket = net.connect(port, "127.0.0.1", () => socket.write(bytes(request)));
    socket.on("data", (data) => chunks.push(data));
    socket.on("error", (error) => {
      if (error.code === "ECONNRESET") {
        resolve(Buffer.concat(chunks).toString("latin1"));
      } else {
        reject(error);
      }
    });
    socket.on("close", () => resolve(Buffer.concat(chunks).toString("latin1")));
  });
}

/** The value of the field `name` in the head of `answer`, or null. */
export function header(answer, name) {
  const head = answer.split(CRLF2)[0].split("\r\n").slice(1);
  for (const line of head) {
    const at = line.indexOf(":");
    if (at > 0 && line.slice(0, at).trim().toLowerCase() === name) {
      return line.slice(at + 1).trim();
    }
  }
  return null;
}
