// Credentials on the CONNECT line, and the signers that answer the server's
// nonce. The Python package's tests/integration/test_credentials.py, where
// its two surfaces are one here: a signer may return its answer or a promise
// of it.
//
// The scripted server's INFO carries a nonce, and the CONNECT it records is
// what the client wrote. A signer is the caller's function: it receives the
// nonce as bytes, unchanged, and answers with the signature, which the
// library puts on the line. The connect is bounded by the nonce queue being
// served while it runs: a connect that only waited on its own descriptor
// would hang until the queue's bound refused the request, and every test
// here that resolves is the proof that it does not.
import assert from "node:assert/strict";

import * as nats from "../../lib/index.js";
import native from "../../lib/native.js";
import { HANDLE } from "../../lib/shared/handle.js";
import { nonceQueue } from "../../lib/signers.js";
import { FULL_INFO, Server, bytes, textOf } from "./scripted.js";
import { scenario } from "../../../shared/testing/waits.js";

const NONCE = "bm9uY2UtMTIz";

async function withServer(info, body) {
  const server = await Server.start(info);
  try {
    return await body(server);
  } finally {
    server.stop();
  }
}

/** A scripted server whose INFO asks for authentication and carries a
 * nonce. */
const challenging = (body) => withServer({ ...FULL_INFO, auth_required: true, nonce: NONCE }, body);
const plain = (body) => withServer(FULL_INFO, body);

async function connectAndClose(server, options) {
  const conn = await nats.connect("127.0.0.1", server.port, options);
  await conn.close();
}

// Plain credentials

scenario("a token", () =>
  plain(async (server) => {
    await connectAndClose(server, { token: "s3cret" });
    assert.equal(server.connect.auth_token, "s3cret");
  }),
);

scenario("a user and a password", () =>
  plain(async (server) => {
    await connectAndClose(server, { user: "alice", password: "hunter2" });
    assert.equal(server.connect.user, "alice");
    assert.equal(server.connect.pass, "hunter2");
  }),
);

scenario("a jwt without a signer signs nothing", () =>
  plain(async (server) => {
    await connectAndClose(server, { jwt: "eyJ.payload.sig" });
    assert.equal(server.connect.jwt, "eyJ.payload.sig");
    assert.equal("sig" in server.connect, false);
  }),
);

// Signers

scenario("an nkey signer gets the nonce unchanged and answers a pair", () =>
  challenging(async (server) => {
    const seen = [];
    const sign = (nonce) => {
      seen.push(nonce);
      return ["SIGNATURE", "UPUBLICKEY"];
    };
    await connectAndClose(server, { nkeySigner: sign });
    assert.equal(seen.length, 1);
    assert.ok(seen[0] instanceof Uint8Array);
    assert.equal(textOf(seen[0]), NONCE);
    assert.equal(server.connect.sig, "SIGNATURE");
    assert.equal(server.connect.nkey, "UPUBLICKEY");
  }),
);

scenario("a jwt signer answers a bare signature", () =>
  challenging(async (server) => {
    await connectAndClose(server, { jwt: "eyJ.payload.sig", signer: () => "SIGNATURE" });
    assert.equal(server.connect.jwt, "eyJ.payload.sig");
    assert.equal(server.connect.sig, "SIGNATURE");
  }),
);

scenario("an asynchronous signer is awaited", () =>
  challenging(async (server) => {
    const sign = async () => {
      await new Promise((resolve) => setImmediate(resolve));
      return "SIGNATURE";
    };
    await connectAndClose(server, { jwt: "eyJ", signer: sign });
    assert.equal(server.connect.sig, "SIGNATURE");
  }),
);

scenario("an asynchronous nkey signer is awaited", () =>
  challenging(async (server) => {
    const seen = [];
    const sign = async (nonce) => {
      await new Promise((resolve) => setImmediate(resolve));
      seen.push(textOf(nonce));
      return ["SIGNATURE", "UPUBLICKEY"];
    };
    await connectAndClose(server, { nkeySigner: sign });
    assert.deepEqual(seen, [NONCE]);
    assert.equal(server.connect.nkey, "UPUBLICKEY");
  }),
);

scenario("a signer that throws fails the connect with what it threw as the cause", () =>
  challenging(async (server) => {
    class Refused extends Error {}
    const sign = () => {
      throw new Refused("the key is locked");
    };
    await assert.rejects(nats.connect("127.0.0.1", server.port, { nkeySigner: sign }), (error) => {
      assert.ok(error instanceof nats.NatsError);
      assert.equal(error.kind, "Signature");
      assert.ok(error.cause instanceof Refused);
      return true;
    });
  }),
);

scenario("a rejected signer is the cause the same way", () =>
  challenging(async (server) => {
    const sign = async () => {
      throw new RangeError("no such key");
    };
    await assert.rejects(nats.connect("127.0.0.1", server.port, { nkeySigner: sign }), (error) => {
      assert.equal(error.kind, "Signature");
      assert.ok(error.cause instanceof RangeError);
      return true;
    });
  }),
);

scenario("an answer of another shape fails the connect", async () => {
  for (const answer of [null, bytes("bytes"), 5, ["only one"], ["a", "b", "c"]]) {
    await challenging(async (server) => {
      await assert.rejects(nats.connect("127.0.0.1", server.port, { nkeySigner: () => answer }), (error) => {
        assert.equal(error.kind, "Signature", String(answer));
        assert.ok(error.cause instanceof TypeError);
        return true;
      });
    });
  }
});

scenario("an nkey answer without a public key fails the connect", () =>
  challenging(async (server) => {
    await assert.rejects(nats.connect("127.0.0.1", server.port, { nkeySigner: () => "SIGNATURE" }), {
      kind: "Signature",
    });
  }),
);

scenario("a nonce queue has a descriptor and nothing waiting", async () => {
  // Its descriptor is a socket pair, which is why this is not a unit test.
  const queue = nonceQueue(() => "sig");
  try {
    assert.ok(native.nonceQueueFd(queue[HANDLE]) >= 0);
    assert.equal(native.nonceQueueRecv(queue[HANDLE]), native.AGAIN);
  } finally {
    queue.drop();
  }
  assert.throws(() => native.nonceQueueRecv(queue[HANDLE]), { kind: "Closed" });
});
