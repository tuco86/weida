// Throwaway certificates for the TLS tests of every package of crates/js:
// two authorities (`ca`, `other`), a server certificate for `localhost` and
// `127.0.0.1`, one for `elsewhere.test` only, and a client certificate, all
// signed by `ca`, made with the `openssl` command line into a fresh
// temporary directory (as the Python packages' tests/integration/
// tls_material.py). Node has no way of its own to issue a certificate.
//
// The command is `openssl` on PATH or, on Windows, where none is on PATH,
// the one Git for Windows ships (its native mingw64 build first, then the
// MSYS one in usr), found from `where git` and then %ProgramFiles%\Git: the
// Windows runner has Git, not a separate OpenSSL.
//
// Test code, outside lib/: never copied into a package's lib/shared/ nor
// packed; a package's tests import it from here.
import { spawnSync } from "node:child_process";
import { mkdtempSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import process from "node:process";

/** The subject CN of `client.pem`. */
export const CLIENT_SUBJECT = "weida-js-test-client";

const SERVER_EXTENSIONS =
  "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n";
const ELSEWHERE_EXTENSIONS = "basicConstraints=CA:FALSE\nsubjectAltName=DNS:elsewhere.test\nextendedKeyUsage=serverAuth\n";
const CLIENT_EXTENSIONS = "basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n";

/** The openssl commands to try, in order. */
function candidates() {
  const found = ["openssl"];
  if (process.platform !== "win32") {
    return found;
  }
  const roots = [];
  const git = spawnSync("where", ["git"], { encoding: "utf8" });
  if (git.status === 0) {
    // <root>\cmd\git.exe or <root>\bin\git.exe
    roots.push(...git.stdout.split(/\r?\n/).filter(Boolean).map((exe) => dirname(dirname(exe.trim()))));
  }
  for (const base of [process.env.ProgramW6432, process.env.ProgramFiles, process.env["ProgramFiles(x86)"]]) {
    if (base) {
      roots.push(join(base, "Git"));
    }
  }
  for (const root of roots) {
    found.push(join(root, "mingw64", "bin", "openssl.exe"), join(root, "usr", "bin", "openssl.exe"));
  }
  return found;
}

/** The first openssl command that runs, or null. */
function command() {
  return candidates().find((exe) => spawnSync(exe, ["version"]).status === 0) ?? null;
}

function openssl(exe, dir, ...args) {
  const result = spawnSync(exe, args, { cwd: dir, encoding: "utf8" });
  if (result.error) {
    throw result.error;
  }
  if (result.status !== 0) {
    throw new Error(`${exe} ${args.join(" ")} failed: ${result.stderr}`);
  }
}

function authority(exe, dir, name) {
  openssl(exe, dir, "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
    "-keyout", `${name}.key`, "-out", `${name}.pem`, "-days", "30", "-subj", `/CN=weida test ${name}`,
    "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign");
}

function leaf(exe, dir, name, subject, extensions, ca) {
  writeFileSync(join(dir, `${name}.ext`), extensions);
  openssl(exe, dir, "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
    "-keyout", `${name}.key`, "-out", `${name}.csr`, "-subj", `/CN=${subject}`);
  openssl(exe, dir, "x509", "-req", "-in", `${name}.csr`, "-CA", `${ca}.pem`, "-CAkey", `${ca}.key`,
    "-CAcreateserial", "-out", `${name}.pem`, "-days", "30", "-extfile", `${name}.ext`);
}

/** The paths of `ca.pem`, `ca.key`, `other.pem`, `other.key`, `server.pem`,
 * `server.key`, `elsewhere.pem`, `elsewhere.key`, `client.pem` and
 * `client.key` by file name, or null where no `openssl` command line is
 * found. */
export function certificates() {
  const exe = command();
  if (exe === null) {
    return null;
  }
  const dir = mkdtempSync(join(tmpdir(), "weida-js-tls-"));
  authority(exe, dir, "ca");
  authority(exe, dir, "other");
  leaf(exe, dir, "server", "localhost", SERVER_EXTENSIONS, "ca");
  leaf(exe, dir, "elsewhere", "elsewhere.test", ELSEWHERE_EXTENSIONS, "ca");
  leaf(exe, dir, "client", CLIENT_SUBJECT, CLIENT_EXTENSIONS, "ca");
  return Object.fromEntries(
    readdirSync(dir)
      .filter((file) => file.endsWith(".pem") || file.endsWith(".key"))
      .map((file) => [file, join(dir, file)]),
  );
}
