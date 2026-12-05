// Throwaway certificates for the TLS tests: two authorities (`ca`,
// `other`), a server certificate for `localhost` and `127.0.0.1`, one for
// `elsewhere.test` only, and a client certificate, all signed by `ca`, made
// with the `openssl` command line into a fresh temporary directory (the
// Python package's tests/integration/tls_material.py). Node has no way of
// its own to issue a certificate.
import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const SERVER_EXTENSIONS =
  "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n";
const ELSEWHERE_EXTENSIONS = "basicConstraints=CA:FALSE\nsubjectAltName=DNS:elsewhere.test\nextendedKeyUsage=serverAuth\n";
const CLIENT_EXTENSIONS = "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n";

function openssl(dir, ...args) {
  const result = spawnSync("openssl", args, { cwd: dir, encoding: "utf8" });
  if (result.error) {
    throw result.error;
  }
  if (result.status !== 0) {
    throw new Error(`openssl ${args.join(" ")} failed: ${result.stderr}`);
  }
}

function authority(dir, name) {
  openssl(dir, "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
    "-keyout", `${name}.key`, "-out", `${name}.pem`, "-days", "30", "-subj", `/CN=weida test ${name}`,
    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign");
}

function leaf(dir, name, subject, extensions, ca) {
  writeFileSync(join(dir, `${name}.ext`), extensions);
  openssl(dir, "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
    "-keyout", `${name}.key`, "-out", `${name}.csr`, "-subj", `/CN=${subject}`);
  openssl(dir, "x509", "-req", "-in", `${name}.csr`, "-CA", `${ca}.pem`, "-CAkey", `${ca}.key`,
    "-CAcreateserial", "-out", `${name}.pem`, "-days", "30", "-extfile", `${name}.ext`);
}

/** The paths of `ca.pem`, `ca.key`, `other.pem`, `other.key`, `server.pem`,
 * `server.key`, `elsewhere.pem`, `elsewhere.key`, `client.pem` and
 * `client.key` by file name, or null where the `openssl` command line is
 * absent. */
export function certificates() {
  if (spawnSync("openssl", ["version"]).error) {
    return null;
  }
  const dir = mkdtempSync(join(tmpdir(), "weida-http-tls-"));
  authority(dir, "ca");
  authority(dir, "other");
  leaf(dir, "server", "localhost", SERVER_EXTENSIONS, "ca");
  leaf(dir, "elsewhere", "elsewhere.test", ELSEWHERE_EXTENSIONS, "ca");
  leaf(dir, "client", "weida-http-test-client", CLIENT_EXTENSIONS, "ca");
  return Object.fromEntries(
    readdirSync(dir)
      .filter((file) => file.endsWith(".pem") || file.endsWith(".key"))
      .map((file) => [file, join(dir, file)]),
  );
}
