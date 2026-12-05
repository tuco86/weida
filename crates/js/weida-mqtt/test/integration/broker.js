// The broker the interop tests run against: rumqttd 0.20.0 on 127.0.0.1:21884,
// the listener of crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml, probed
// once per test file. Where nothing answers, the tests that need it skip
// with the command that starts one (the JavaScript half of what `#[ignore]`
// does for the Rust interop suites). Not 1883: that is where a developer's
// own broker lives, and a test that silently measured against that would be
// the worst possible outcome.
import net from "node:net";
import process from "node:process";

export const BROKER = "127.0.0.1:21884";

const START_IT = `no MQTT broker on ${BROKER}. Start one with:
  cargo install rumqttd --version 0.20.0
  rumqttd -c crates/mqtt/weida-mqtt/tests/interop/rumqttd.toml -q`;

function answers(address, timeoutMs = 300) {
  const [host, port] = [address.slice(0, address.lastIndexOf(":")), Number(address.slice(address.lastIndexOf(":") + 1))];
  return new Promise((resolve) => {
    const socket = net.connect({ host, port });
    const done = (ok) => {
      socket.destroy();
      resolve(ok);
    };
    socket.setTimeout(timeoutMs, () => done(false));
    socket.once("connect", () => done(true));
    socket.once("error", () => done(false));
  });
}

const reachable = await answers(BROKER);

/** node:test options of a test that needs the broker: skipped with the
 * command that starts one where it does not answer. */
export const needsBroker = reachable ? {} : { skip: START_IT };

/** A Client Identifier no other run has used. Sessions outlive a test run
 * by design, so a fixed identifier makes the second run of a session test
 * start against state the first one left. */
export function clientId() {
  return `w3js-${process.hrtime.bigint().toString(16)}`;
}
