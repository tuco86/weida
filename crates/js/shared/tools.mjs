// What the scripts of crates/js/shared share: the workspace, the shared
// copies, packing, installing and running under node, bun and deno. Plain
// Node, so one script serves every platform, Windows included.
//
// As a script, for the build scripts and the CI:
//   node tools.mjs version               the workspace version
//   node tools.mjs packages              "<name> <dir>" per package, in
//                                        publish order (packages())
//   node tools.mjs copy <package-dir>    writes <package-dir>/lib/shared/
//   node tools.mjs check <package-dir>   fails unless <package-dir>/lib/shared/
//                                        equals crates/js/shared/lib
import { spawnSync } from "node:child_process";
import {
  copyFileSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, dirname, isAbsolute, join, relative, resolve, sep } from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";

const windows = process.platform === "win32";

/** crates/js/shared and the workspace root. */
export const shared = dirname(fileURLToPath(import.meta.url));
export const root = resolve(shared, "../../..");

/** The [workspace.package] version of the root Cargo.toml, already valid
 * semver: every package is packed at it. */
export function workspaceVersion() {
  let section = null;
  for (const line of readFileSync(join(root, "Cargo.toml"), "utf8").split(/\r?\n/)) {
    if (line.startsWith("[")) {
      section = line.trim();
    } else if (section === "[workspace.package]") {
      const found = line.match(/^version\s*=\s*"([^"]+)"/);
      if (found) {
        return found[1];
      }
    }
  }
  throw new Error(`no [workspace.package] version in ${join(root, "Cargo.toml")}`);
}

/** $CARGO_TARGET_DIR/npm, where the tarballs stay; a relative
 * CARGO_TARGET_DIR is taken from the workspace root, as cargo does. */
export function npmOut() {
  const target = process.env.CARGO_TARGET_DIR || "target";
  const out = join(isAbsolute(target) ? target : join(root, target), "npm");
  mkdirSync(out, { recursive: true });
  return out;
}

/** Calls `body(dir)` with a fresh temporary directory, removed after (with
 * retries: on Windows a file a finished process had open can stay busy for a
 * moment). */
export function withFresh(prefix, body) {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  try {
    return body(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true, maxRetries: 5 });
  }
}

// ---- the shared copies ----

const sharedLib = join(shared, "lib");

/** Writes `<lib>/shared/`: a copy of crates/js/shared/lib. */
export function copyShared(lib) {
  const dest = join(lib, "shared");
  rmSync(dest, { recursive: true, force: true });
  mkdirSync(dest, { recursive: true });
  for (const name of readdirSync(sharedLib)) {
    copyFileSync(join(sharedLib, name), join(dest, name));
  }
}

/** Throws unless `<lib>/shared/` holds exactly the files of
 * crates/js/shared/lib, byte for byte. */
export function checkShared(lib) {
  const dest = join(lib, "shared");
  const problems = [];
  if (!existsSync(dest)) {
    problems.push(`${dest} does not exist`);
  } else {
    const want = readdirSync(sharedLib);
    const have = readdirSync(dest);
    for (const name of have.filter((n) => !want.includes(n))) {
      problems.push(`${join(dest, name)} is no file of ${sharedLib}`);
    }
    for (const name of want) {
      if (!have.includes(name)) {
        problems.push(`${join(dest, name)} is missing`);
      } else if (!readFileSync(join(dest, name)).equals(readFileSync(join(sharedLib, name)))) {
        problems.push(`${join(dest, name)} differs from ${join(sharedLib, name)}`);
      }
    }
  }
  if (problems.length > 0) {
    throw new Error(`the shared copies are not crates/js/shared/lib:\n  ${problems.join("\n  ")}`);
  }
}

// ---- running programs ----

/** Node runs a .cmd (npm.cmd on Windows) only through cmd.exe. */
function spawnArgs(command, args) {
  if (windows && /\.cmd$/i.test(command)) {
    return [[command, ...args.map((a) => `"${a}"`)].join(" "), [], true];
  }
  return [command, args, false];
}

function spawn(command, args, options) {
  const [cmd, argv, shell] = spawnArgs(command, args);
  const result = spawnSync(cmd, argv, { shell, ...options });
  if (result.error) {
    throw result.error;
  }
  if (result.status !== 0) {
    throw new Error(`${[command, ...args].join(" ")} failed with ${result.status ?? result.signal}`);
  }
  return result;
}

/** Runs `command` with its output on this process's, as a timed step like
 * the CI's `step`; throws when it fails. */
export function run(command, args, options = {}) {
  const line = [command, ...args].join(" ");
  const start = Date.now();
  console.log(`== ${line}`);
  try {
    spawn(command, args, { stdio: "inherit", ...options });
  } catch (error) {
    console.log(`== ${line} failed after ${Math.round((Date.now() - start) / 1000)} s`);
    throw error;
  }
  console.log(`== ${line}: ${Math.round((Date.now() - start) / 1000)} s`);
}

/** Runs `command` and returns its standard output; throws when it fails. */
export function output(command, args, options = {}) {
  return spawn(command, args, { stdio: ["ignore", "pipe", "inherit"], encoding: "utf8", ...options })
    .stdout;
}

export const npm = windows ? "npm.cmd" : "npm";

/** The absolute path of the executable `name` on PATH. */
function which(name) {
  for (const dir of (process.env.PATH ?? "").split(delimiter)) {
    const path = join(dir, windows ? `${name}.exe` : name);
    if (dir && existsSync(path)) {
      return path;
    }
  }
  throw new Error(`${name} is not on PATH`);
}

/**
 * Runs `script` with `args` in `cwd` under node, bun and deno (`deno run
 * --allow-read --allow-env --allow-ffi`), with `env` added and PATH reduced
 * to the three runtimes' directories and the system's own (/usr/bin and /bin;
 * %SystemRoot%\System32 and %SystemRoot%), so no Rust toolchain is in reach.
 */
export function runEverywhere(script, args, cwd, env = {}) {
  const runtimes = [
    [which("node"), []],
    [which("bun"), []],
    [which("deno"), ["run", "--allow-read", "--allow-env", "--allow-ffi"]],
  ];
  const system = windows
    ? [join(process.env.SystemRoot, "System32"), process.env.SystemRoot]
    : ["/usr/bin", "/bin"];
  const path = [...new Set(runtimes.map(([exe]) => dirname(exe))), ...system].join(delimiter);
  // Windows names are case-insensitive: drop every spelling of PATH first.
  const base = Object.fromEntries(
    Object.entries(process.env).filter(([key]) => key.toUpperCase() !== "PATH"),
  );
  for (const [exe, before] of runtimes) {
    run(exe, [...before, script, ...args], { cwd, env: { ...base, ...env, PATH: path } });
  }
}

// ---- packing and installing ----

/** Whether the package in `dir` has an addon (its C sources in src/), and so
 * imports the shared copies as lib/shared/. */
export function hasAddon(dir) {
  return existsSync(join(dir, "src"));
}

/**
 * Packs the package in `dir` at `version` into npmOut() and returns the
 * tarball's path. The packed package.json is `version`, with every peer
 * dependency (each a package of this workspace) pinned to it; a package with
 * an addon gets a fresh lib/shared/, whatever the directory holds (publish-npm
 * packs a checkout that never ran build.sh); every prebuild present is
 * packed. `name`, when given, replaces the package's name (combine.mjs's
 * stand-in).
 */
export function pack(dir, version, name) {
  if (!existsSync(join(dir, "prebuilds"))) {
    throw new Error(`${join(dir, "prebuilds")} is missing; run the package's build.sh (build.ps1) first`);
  }
  return withFresh("weida-js-pack-", (staging) => {
    const manifest = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
    manifest.name = name ?? manifest.name;
    manifest.version = version;
    for (const peer of Object.keys(manifest.peerDependencies ?? {})) {
      manifest.peerDependencies[peer] = version;
    }
    writeFileSync(join(staging, "package.json"), `${JSON.stringify(manifest, null, 2)}\n`);
    for (const item of ["README.md", "lib", "prebuilds"]) {
      cpSync(join(dir, item), join(staging, item), { recursive: true });
    }
    if (hasAddon(dir)) {
      copyShared(join(staging, "lib"));
    }
    const out = npmOut();
    const [packed] = JSON.parse(output(npm, ["pack", "--json", "--pack-destination", out], { cwd: staging }));
    const tarball = join(out, packed.filename);
    console.log(`packed ${tarball}`);
    return tarball;
  });
}

/** Makes `dir` a fresh npm project with `tarballs` installed offline. */
export function install(dir, tarballs) {
  mkdirSync(dir, { recursive: true });
  run(npm, ["init", "-y"], { cwd: dir, stdio: "ignore" });
  run(npm, ["install", "--offline", "--no-audit", "--no-fund", ...tarballs], { cwd: dir });
}

/** The package.json of the package `name` installed in the project `dir`. */
export function installed(dir, name) {
  return JSON.parse(readFileSync(join(dir, "node_modules", name, "package.json"), "utf8"));
}

/**
 * The packages of crates/js: every directory with a package.json (crates/js/
 * shared has none), as `{ dir, name }`, in publish order: weida-native-full,
 * then the protocol packages by name, then weida, which names all of them as
 * optional peers.
 */
export function packages() {
  const js = join(root, "crates", "js");
  const rank = (name) => (name === "weida-native-full" ? 0 : name === "weida" ? 2 : 1);
  return readdirSync(js, { withFileTypes: true })
    .filter((entry) => entry.isDirectory() && existsSync(join(js, entry.name, "package.json")))
    .map((entry) => {
      const dir = join(js, entry.name);
      return { dir, name: JSON.parse(readFileSync(join(dir, "package.json"), "utf8")).name };
    })
    .sort((a, b) => rank(a.name) - rank(b.name) || a.name.localeCompare(b.name));
}

/**
 * Packs the package in `dir` (pack) and proves the tarball works with no
 * Rust toolchain present: it installs offline into a fresh empty project at
 * the workspace version, its shared copies equal crates/js/shared/lib, and
 * its smoke.mjs runs there under node, bun and deno (runEverywhere), once
 * without an argument and once with `full`, finding the workspace version in
 * WEIDA_WORKSPACE_VERSION. Returns the tarball's path.
 */
export function packageCheck(dir) {
  const { name } = JSON.parse(readFileSync(join(dir, "package.json"), "utf8"));
  const version = workspaceVersion();
  const tarball = pack(dir, version);
  withFresh("weida-js-package-", (project) => {
    install(project, [tarball]);
    const found = installed(project, name).version;
    if (found !== version) {
      throw new Error(`the installed ${name} is ${found}, not the workspace version ${version}`);
    }
    if (hasAddon(dir)) {
      checkShared(join(project, "node_modules", name, "lib"));
    }
    copyFileSync(join(dir, "smoke.mjs"), join(project, "smoke.mjs"));
    for (const args of [[], ["full"]]) {
      runEverywhere("smoke.mjs", args, project, { WEIDA_WORKSPACE_VERSION: version });
    }
  });
  console.log(`${name} ${version} runs from its tarball under node, bun and deno: ${tarball}`);
  return tarball;
}

if (process.argv[1] && realpathSync(process.argv[1]) === realpathSync(fileURLToPath(import.meta.url))) {
  const [command, dir] = process.argv.slice(2);
  if (command === "version") {
    console.log(workspaceVersion());
  } else if (command === "packages") {
    for (const p of packages()) {
      console.log(`${p.name} ${relative(root, p.dir).split(sep).join("/")}`);
    }
  } else if (command === "copy" && dir) {
    copyShared(join(resolve(dir), "lib"));
  } else if (command === "check" && dir) {
    checkShared(join(resolve(dir), "lib"));
    console.log(`${join(resolve(dir), "lib", "shared")} equals ${sharedLib}`);
  } else {
    console.error("usage: node tools.mjs version | packages | copy <package-dir> | check <package-dir>");
    process.exit(2);
  }
}
