// The test application (the Python package's tests/integration/apps.py): a
// server loop written the way a program writes it, answering every exchange
// its server accepts, each in its own task, until the server closes.
//
// - `/three`: `abc`, naming the method, path, version and scheme it saw in
//   fields;
// - `/echo`: the request body collected under 8 MiB, with the request's
//   `x-in` field answered as `x-out`;
// - `/stream`: `one`, `two`, `three` as three writes with no length, then
//   the trailer `x-end: done`;
// - `/trailers`: the request body read by chunks, and its `x-in` trailer
//   answered as the body;
// - `/forget`: an exchange nobody answers (the 500 of a dropped exchange);
// - `/refuse`: a status the library refuses, which fails the respond;
// - anything else: 404.
//
// What a handler saw that it should not have (an unexpected failure) is in
// `errors`, which every test asserts empty.
import * as http from "../../lib/index.js";
import { deferred, within } from "../../../shared/testing/waits.js";

const encoder = new TextEncoder();

/** Every position distinct enough that a reordered or truncated echo
 * cannot compare equal. */
export function pattern(n) {
  const out = new Uint8Array(n);
  for (let i = 0; i < n; i++) {
    out[i] = i % 251;
  }
  return out;
}

function threeFields(exchange) {
  return {
    "x-method": exchange.method,
    "x-path": exchange.path,
    "x-version": exchange.version,
    "x-scheme": exchange.scheme,
  };
}

export class App {
  constructor(server) {
    this.server = server;
    this.errors = [];
    this.refused = [];
    // Resolved when `/refuse` has been recorded: the library answers the
    // client 500 before the failed respond returns to the handler, so the
    // client can see its response first.
    this.refusal = deferred();
    this.done = this.#serve();
  }

  async #serve() {
    const tasks = new Set();
    for await (const exchange of this.server) {
      const task = this.#one(exchange);
      tasks.add(task);
      task.then(() => tasks.delete(task));
    }
    await Promise.all(tasks);
  }

  async #one(exchange) {
    try {
      await this.#handle(exchange);
    } catch (error) {
      this.errors.push(error);
    } finally {
      exchange.drop();
    }
  }

  async #handle(exchange) {
    switch (exchange.path) {
      case "/three":
        await exchange.respond(200, { headers: threeFields(exchange), body: encoder.encode("abc") });
        break;
      case "/echo": {
        const body = await exchange.read(8 << 20);
        const inbound = exchange.headers.get("x-in");
        await exchange.respond(200, { headers: inbound === null ? null : { "x-out": inbound }, body });
        break;
      }
      case "/stream": {
        const writer = await exchange.respondStream(200);
        for (const part of ["one", "two", "three"]) {
          await writer.write(encoder.encode(part));
        }
        await writer.finish({ trailers: { "x-end": "done" } });
        break;
      }
      case "/trailers": {
        for await (const _ of exchange.body) {
          // read to the end
        }
        const trailers = exchange.trailers;
        await exchange.respond(200, {
          body: encoder.encode(trailers === null ? "none" : trailers.get("x-in", "")),
        });
        break;
      }
      case "/forget":
        break;
      case "/refuse":
        try {
          await exchange.respond(1000);
        } catch (error) {
          if (!(error instanceof http.HttpError)) {
            throw error;
          }
          this.refused.push(error);
          this.refusal.resolve();
        }
        break;
      default:
        await exchange.respond(404, { body: new Uint8Array(0) });
    }
  }

  async stop() {
    await this.server.close();
    await within("the application to leave its loop", this.done);
  }
}

/** A plain server on loopback with the application running. */
export async function start(options = null, context = null) {
  const server = new http.Server(options, { context });
  const address = await server.bindTcp("127.0.0.1:0");
  return { server, app: new App(server), address, base: `http://127.0.0.1:${address.port}` };
}
