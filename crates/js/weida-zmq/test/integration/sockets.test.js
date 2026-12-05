// The context and the eleven socket types over the three transports. The
// Python package's tests/integration/test_sockets.py: a REQ/REP round trip
// over each transport the library implements, the endpoint surface of all
// eleven types, the three context constructors, failures as kinds that
// carry libzmq's errno name, and the peer snapshot.
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import process from "node:process";

import * as zmq from "../../lib/index.js";
import { scenario } from "../../../shared/testing/waits.js";

const bytes = (s) => new TextEncoder().encode(s);
const windows = process.platform === "win32";
const ipcOnly = { skip: windows ? "ipc:// is Unix only" : false };

const ALL_SOCKET_TYPES = [
  ["ReqSocket", "REQ"],
  ["RepSocket", "REP"],
  ["DealerSocket", "DEALER"],
  ["RouterSocket", "ROUTER"],
  ["PubSocket", "PUB"],
  ["SubSocket", "SUB"],
  ["XPubSocket", "XPUB"],
  ["XSubSocket", "XSUB"],
  ["PushSocket", "PUSH"],
  ["PullSocket", "PULL"],
  ["PairSocket", "PAIR"],
];

/** A temporary directory for `ipc://` paths, removed after `body`. */
async function inTemporary(body) {
  const dir = mkdtempSync(join(tmpdir(), "weida-zmq-js-"));
  try {
    return await body(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

for (const [transport, options] of [
  ["tcp", {}],
  ["ipc", ipcOnly],
  ["inproc", {}],
]) {
  scenario(`req rep round trip over ${transport}`, options, () =>
    inTemporary(async (dir) => {
      const endpoint = {
        tcp: "tcp://127.0.0.1:0",
        ipc: `ipc://${dir}/round-trip.sock`,
        inproc: "inproc://round-trip",
      }[transport];
      const context = new zmq.Context();
      const server = new zmq.RepSocket(context);
      const client = new zmq.ReqSocket(context);
      await client.connect(await server.bind(endpoint));

      await client.send(bytes("Hello"));
      assert.ok((await server.recv()).equals([bytes("Hello")]));
      await server.send(bytes("World"));
      assert.ok((await client.recv()).equals([bytes("World")]));

      // A second exchange on the same pair: the REQ state machine is back in
      // step rather than stuck after the first.
      await client.send(bytes("again"));
      assert.ok((await server.recv()).equals([bytes("again")]));
      await server.send(bytes("and again"));
      assert.ok((await client.recv()).equals([bytes("and again")]));

      await client.close();
      await server.close();
      // close() tears the connections down; the socket's slot under
      // ZMQ_MAX_SOCKETS is the object's, and comes back when it is dropped.
      // A shutdown before that reports the sockets still held, which is a
      // number rather than an error.
      assert.equal(await context.shutdown(), 2);
      client.drop();
      server.drop();
      assert.equal(await context.shutdown(), 0);
    }),
  );
}

scenario("a bound tcp endpoint reports the port the kernel chose", async () => {
  const context = new zmq.Context();
  const socket = new zmq.RepSocket(context);
  const bound = await socket.bind("tcp://127.0.0.1:0");
  assert.ok(bound.startsWith("tcp://127.0.0.1:"));
  assert.notEqual(bound, "tcp://127.0.0.1:0");
  assert.equal(await socket.lastEndpoint(), bound);
  context.drop();
});

scenario("a multipart message crosses whole", async () => {
  const context = new zmq.Context();
  const server = new zmq.RepSocket(context);
  const client = new zmq.ReqSocket(context);
  await client.connect(await server.bind("inproc://multipart"));
  await client.send([bytes("one"), bytes(""), bytes("three")]);
  assert.ok((await server.recv()).equals([bytes("one"), bytes(""), bytes("three")]));
  await server.send([bytes("a"), bytes("b")]);
  assert.ok((await client.recv()).equals([bytes("a"), bytes("b")]));
  context.drop();
});

for (const [name, kind] of ALL_SOCKET_TYPES) {
  scenario(`${name} binds, connects and disconnects`, ipcOnly, () =>
    inTemporary(async (dir) => {
      const context = new zmq.Context();
      const socket = new zmq[name](context);
      assert.equal(socket.socketType, kind);
      assert.equal(await socket.lastEndpoint(), null);

      const bound = await socket.bind(`ipc://${dir}/${name}.sock`);
      assert.equal(await socket.lastEndpoint(), bound);
      await socket.unbind(bound);

      const other = new zmq[name](context);
      // PAIR takes exactly one peer, so every type connects at most once.
      const second = await other.bind(`inproc://${name}`);
      await socket.connect(second);
      const discarded = await socket.disconnect(second);
      assert.ok(discarded instanceof zmq.Discarded);
      assert.equal(discarded.outgoing, 0);
      assert.equal(discarded.incoming, 0);

      await socket.close();
      await other.close();
      context.drop();
    }),
  );
}

scenario("the context has the three constructors", async () => {
  const owned = new zmq.Context({ maxSockets: 17, workerThreads: 2, closeBudgetMs: 500 });
  assert.equal(owned.maxSockets, 17);
  assert.equal(owned.workerThreads, 2);
  assert.equal(owned.closeBudgetMs, 500);

  // Context.sharing is its own context: its own ceiling and its own inproc
  // namespace.
  const shared = zmq.Context.sharing(owned, { maxSockets: 3 });
  assert.equal(shared.maxSockets, 3);
  const socket = new zmq.PairSocket(shared);
  assert.equal(await socket.bind("inproc://shared"), "inproc://shared");
  // The same name is free in the other context, which is what "two contexts
  // are two ZeroMQ instances" means.
  const twin = new zmq.PairSocket(owned);
  assert.equal(await twin.bind("inproc://shared"), "inproc://shared");
  assert.equal(shared.socketCount, 1);
  assert.equal(owned.socketCount, 1);

  // Context.current() wants an ambient reactor, which a JavaScript process
  // does not have. It says so with libzmq's name for it.
  assert.throws(() => zmq.Context.current(), { kind: "EMTHREAD", zmqErrno: "EMTHREAD" });
  owned.drop();
  shared.drop();
});

scenario("the context may shut down twice and stays readable", async () => {
  const context = new zmq.Context();
  assert.equal(context.socketCount, 0);
  assert.equal(await context.shutdown(), 0);
  assert.equal(context.terminated, true);
  // It stays readable after the shutdown, and a socket is refused.
  assert.equal(context.maxSockets, zmq.DEFAULT_MAX_SOCKETS);
  assert.throws(() => new zmq.PairSocket(context), { kind: "ETERM" });
  assert.equal(await context.shutdown(), 0);
  context.drop();
});

scenario("the req state machine reports efsm", async () => {
  // EFSM is recoverable by discarding the socket, which Lazy Pirate needs.
  const context = new zmq.Context();
  const client = new zmq.ReqSocket(context);
  const server = new zmq.RepSocket(context);
  await client.connect(await server.bind("inproc://efsm"));
  await assert.rejects(client.recv(), { kind: "EFSM", zmqErrno: "EFSM" });
  assert.equal(await client.awaitingReply(), false);
  await client.send(bytes("request"));
  assert.equal(await client.awaitingReply(), true);
  await assert.rejects(client.send(bytes("a second request")), { kind: "EFSM" });
  assert.ok((await server.recv()).equals([bytes("request")]));
  assert.equal(await server.owesReply(), true);
  context.drop();
});

scenario("an ipc endpoint is a path that exists", ipcOnly, () =>
  inTemporary(async (dir) => {
    const path = join(dir, "socket");
    const context = new zmq.Context();
    const socket = new zmq.RepSocket(context);
    assert.equal(await socket.bind(`ipc://${path}`), `ipc://${path}`);
    assert.ok(statSync(path).isSocket());
    context.drop();
  }),
);

scenario("a peer snapshot says what the handshake and the kernel say", ipcOnly, () =>
  inTemporary(async (dir) => {
    const context = new zmq.Context();
    const router = new zmq.RouterSocket(context);
    const endpoint = await router.bind(`ipc://${dir}/peers.sock`);
    const options = new zmq.SocketOptions();
    options.set("ZMQ_ROUTING_ID", bytes("worker-1"));
    const dealer = new zmq.DealerSocket(context, options);
    await dealer.connect(endpoint);
    await dealer.send(bytes("hello"));
    await router.recv();

    const [accepted, ...others] = await router.peers();
    assert.equal(others.length, 0);
    assert.ok(accepted instanceof zmq.Peer);
    assert.ok(accepted.connected && accepted.announced);
    assert.ok(accepted.routingId.equals(new zmq.RoutingId(bytes("worker-1"))));
    assert.equal(accepted.endpoint, null, "it arrived on a bound endpoint");
    // What the kernel says about a local peer, which is an observation and
    // never a reason to authorize.
    const { uid, gid, pid } = accepted.credentials;
    assert.deepEqual([uid, gid], [process.getuid(), process.getgid()]);
    assert.ok(pid === null || pid === process.pid, String(pid));

    const [dialled] = await dealer.peers();
    assert.equal(dialled.endpoint, endpoint);
    assert.equal(dialled.userId, null);
    const keys = await router.routingKeys();
    assert.ok(keys.some((k) => new zmq.RoutingId(k.key).equals(bytes("worker-1")) && !k.generated));
    context.drop();
  }),
);
