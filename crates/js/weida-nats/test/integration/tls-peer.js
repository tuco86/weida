// A NATS server that speaks TLS, scripted with node:tls (the Python
// package's tests/integration/tls_peer.py). NATS upgrades the connection in
// place: the server sends its INFO in the clear (`tls_required`), then the
// client starts the handshake and everything after it is encrypted. This
// peer answers CONNECT and PING, records SUB, and delivers a PUB to the
// subscriptions that match it by exact subject, which is enough to prove an
// encrypted round trip. A handshake the client refuses is recorded in
// `failures`; one that completes in `seen` (`{ version, clientCertificate,
// connect }`).
import net from "node:net";
import tls from "node:tls";

export class Server {
  /** `options`: node:tls server options (`key`, `cert`, and for a client
   * certificate `requestCert`, `rejectUnauthorized`, `ca`). */
  static async start(options, info = {}) {
    const server = new Server(options, info);
    await new Promise((resolve, reject) => {
      server.listener.once("error", reject);
      server.listener.listen(0, "127.0.0.1", resolve);
    });
    server.port = server.listener.address().port;
    return server;
  }

  constructor(options, info) {
    this.info = {
      server_id: "TLS",
      server_name: "tls-peer",
      version: "2.14.0",
      proto: 1,
      max_payload: 1048576,
      headers: true,
      tls_required: true,
      ...info,
    };
    this.seen = [];
    this.failures = [];
    this.sockets = new Set();
    this.listener = net.createServer((socket) => {
      this.sockets.add(socket);
      socket.on("close", () => this.sockets.delete(socket));
      socket.on("error", () => {});
      socket.write(`INFO ${JSON.stringify(this.info)}\r\n`);
      const secure = new tls.TLSSocket(socket, { isServer: true, ...options });
      secure.on("error", (error) => this.failures.push(String(error)));
      secure.on("secure", () => this.serve(secure));
    });
  }

  serve(secure) {
    const record = {
      version: secure.getProtocol(),
      clientCertificate: secure.getPeerCertificate(),
      connect: null,
    };
    this.seen.push(record);
    const subscriptions = [];
    let buffer = Buffer.alloc(0);
    secure.on("data", (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      for (;;) {
        const at = buffer.indexOf("\r\n");
        if (at < 0) {
          return;
        }
        const line = buffer.subarray(0, at).toString();
        const parts = line.split(/\s+/).filter(Boolean);
        const verb = (parts[0] ?? "").toUpperCase();
        if (verb === "PUB") {
          const size = Number(parts.at(-1));
          if (buffer.length < at + 2 + size + 2) {
            return;
          }
          const payload = buffer.subarray(at + 2, at + 2 + size);
          buffer = buffer.subarray(at + 2 + size + 2);
          for (const [subject, sid] of subscriptions) {
            if (subject === parts[1]) {
              secure.write(
                Buffer.concat([Buffer.from(`MSG ${subject} ${sid} ${payload.length}\r\n`), payload, Buffer.from("\r\n")]),
              );
            }
          }
          continue;
        }
        buffer = buffer.subarray(at + 2);
        if (verb === "CONNECT") {
          record.connect = JSON.parse(line.slice("CONNECT ".length));
        } else if (verb === "PING") {
          secure.write("PONG\r\n");
        } else if (verb === "SUB") {
          subscriptions.push([parts[1], parts.at(-1)]);
        }
      }
    });
  }

  close() {
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.listener.close();
  }
}
