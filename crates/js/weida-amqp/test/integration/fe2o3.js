// The foreign peer of the interop tests: fe2o3-amqp 0.18.4's acceptor, run
// as the Rust example crates/amqp/weida-amqp/examples/fe2o3_peer.rs for one
// connection (the Python package's tests/integration/test_interop.py). It
// needs no broker and no C toolchain; where the example has not been built,
// the tests skip with the one command that builds it. It is found as the
// Python suite finds it: under $CARGO_TARGET_DIR, else the workspace's
// target/, in the debug or the release profile.
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { isAbsolute, join } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

import { within } from "../../../shared/testing/waits.js";

export const BUILD = "cargo build -p weida-amqp --example fe2o3_peer";

const root = fileURLToPath(new URL("../../../../../", import.meta.url));

/** The built example, or null. */
export function peerBinary() {
  const name = process.platform === "win32" ? "fe2o3_peer.exe" : "fe2o3_peer";
  const roots = [];
  const target = process.env.CARGO_TARGET_DIR;
  if (target) {
    roots.push(isAbsolute(target) ? target : join(root, target));
  }
  roots.push(join(root, "target"));
  for (const dir of roots) {
    for (const profile of ["debug", "release"]) {
      const candidate = join(dir, profile, "examples", name);
      if (existsSync(candidate)) {
        return candidate;
      }
    }
  }
  return null;
}

const binary = peerBinary();

/** node:test's options for a test that needs the peer. */
export const needsPeer = binary === null ? { skip: `the fe2o3-amqp peer has not been built: ${BUILD}` } : {};

/** One fe2o3-amqp connection, as a child process. It announces the port it
 * listens on (`PORT <n>` on its first line) rather than taking one, so two
 * tests never collide on a fixed number. */
export class Fe2o3 {
  static async start(role) {
    const peer = new Fe2o3();
    peer.child = spawn(binary, [role], { stdio: ["ignore", "pipe", "pipe"] });
    peer.stderr = "";
    peer.child.stderr.setEncoding("utf8").on("data", (chunk) => {
      peer.stderr += chunk;
    });
    peer.exited = new Promise((resolve) => peer.child.once("exit", (code) => resolve(code)));
    const line = await within(
      "the peer's port",
      new Promise((resolve, reject) => {
        let out = "";
        peer.child.stdout.setEncoding("utf8").on("data", (chunk) => {
          out += chunk;
          if (out.includes("\n")) {
            resolve(out.slice(0, out.indexOf("\n")));
          }
        });
        peer.child.once("exit", () => reject(new Error(`the peer exited before its port: ${peer.stderr}`)));
      }),
    );
    if (!line.startsWith("PORT ")) {
      throw new Error(`the peer announced ${JSON.stringify(line)}`);
    }
    peer.port = Number(line.split(" ")[1]);
    return peer;
  }

  /** Waits for the peer to exit and asserts it was satisfied: its own
   * assertion (an accepted outcome) is what makes the test's. */
  async finish() {
    const code = await within("the peer to exit", this.exited);
    if (code !== 0) {
      throw new Error(`the peer exited ${code}: ${this.stderr}`);
    }
  }

  kill() {
    if (this.child.exitCode === null) {
      this.child.kill();
    }
  }
}
