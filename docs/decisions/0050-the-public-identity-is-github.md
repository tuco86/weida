# 0050 — The public identity is GitHub

- **Status:** accepted
- **Date:** 2026-12-08
- **Amends:** [0019](0019-jvm-binding.md) §4.5 item 2 (the Maven coordinates and the Java
  package); [0049](0049-protocol-libraries-in-every-language.md) §4.11 items 1, 10, 11 and 12
  (the Go module path, its release assets, the private forge) and §4.12 items 4 and 5 (the
  release client, the Swift package's URL)
- **Related:** [0033](0033-the-website-moves-out.md); [libraries/weida-go.md](../libraries/weida-go.md)
  §5; [libraries/weida-swift.md](../libraries/weida-swift.md) §5;
  [libraries/weida-jvm.md](../libraries/weida-jvm.md)
- **Amended by:** [0051](0051-github-gets-main-from-a-push-mirror.md) (§4's "No push mirror on
  the forge")

## 1. The question

The work happens in a private Forgejo repository, `tuco86/weida` on git.doodleshnookie.net, where
the CI runs. `github.com/tuco86/weida` is its public copy, and crates.io, npmjs.org and pypi.org
already name it as the repository. The packages that `0.1.0-alpha.19` did not publish named the
forge or its domain instead: the Go module path and the forge release its archives were on, the
URL a Swift package depends on and the forge release of its XCFramework, and the Maven
coordinates `net.doodleshnookie` with the Java package `net.doodleshnookie.weida`. Fetching any of
them, reading its source or reporting a bug would have needed an account on the forge.

So the question is: **which name a published artifact carries for its source, its downloads and
its issues.**

## 2. The evidence

- **The forge repository is private.** An anonymous request answers 404; proxy.golang.org cannot
  resolve the forge's module path (`git ls-remote ... could not read Username`), so `go get`
  needed `GOPRIVATE` and git credentials, `weida-fetch` a token, and SwiftPM git credentials and a
  `.netrc` entry for the asset (0049 §4.11 item 12, §4.12 item 5).
- **The GitHub repository is public**, its issue tracker enabled, and GitHub serves a release's
  assets to anyone at `https://github.com/<owner>/<repo>/releases/download/<tag>/<asset>`, up to
  2 GiB each: the Go archives are 18 MiB compressed, the XCFramework zip 97 MB.
- **A published name cannot change without breaking every consumer.** The Go module path, the
  Maven groupId and the Java package are written into the consumer's source. Up to
  `0.1.0-alpha.19` none of the three was on its registry, so changing them cost a rename inside
  this repository only.
- **Maven Central verifies a namespace before it publishes.** `io.github.tuco86` is verified by
  a temporary public repository of the GitHub account; `net.doodleshnookie` needed a DNS record
  on a domain and was given up unverified.
- **GitHub tags its default branch when a release names a tag it lacks**, so a release job that
  creates the release before the tag is on GitHub would publish the wrong commit.

## 3. The options

1. **Make the forge repository public.** Loses the owner's choice to keep the forge private, and
   ties every consumer to a self-hosted server.
2. **Keep the forge names and document the credentials.** Loses every consumer without a forge
   account: the Go module and the Swift package could not be fetched by anyone else.
3. **Publish from GitHub.** Loses the forge as the single place a release is written: the publish
   jobs need a GitHub token and push the tags they release there themselves, and the module path
   and the coordinates change once, before their first publication.

## 4. The decision

**GitHub is the public identity of every published artifact; the forge stays private, the place
the work and the CI happen.** The owner decided it on 2026-12-08:

- **Go.** The module path is `github.com/tuco86/weida/crates/go/weida`. `publish-go` puts the
  archives on the GitHub release of `v<version>` and pushes the module tag
  `crates/go/weida/v<version>` to GitHub and to the forge; `weida-fetch` downloads from GitHub
  with no credentials, and its `WEIDA_FETCH_TOKEN` is gone.
- **Swift.** A consumer depends on `https://github.com/tuco86/weida.git`; `Package.swift` at the
  tag names the XCFramework on the GitHub release of that tag.
- **Release assets are on GitHub Releases**, made by `crates/github-release`, which replaces
  `crates/forge-release`; the forge gets no releases. Both publish jobs push the tag `v<version>`
  from the forge to GitHub before they make its release, leave it when GitHub has the same object
  and fail when GitHub has another under that name (`crates/github-release/remotes.sh`).
- **Maven Central.** The groupId is `io.github.tuco86`, the Java packages are
  `io.github.tuco86.weida` and below it (`.core`, `.nativefull`, `.<p>`), and the JNI names
  follow them.
- **Issues** go to `https://github.com/tuco86/weida/issues`, named by every manifest with a field
  for it that did not name one: pypi.org's `Issues`, npm's `bugs`, Hex's `Issues` link.
- **Credentials.** The publish jobs get `GITHUB_RELEASE_TOKEN`, a fine-grained token of `tuco86`
  for the repository `tuco86/weida` only, with Contents read and write; `FORGEJO_RELEASE_TOKEN`
  stays for the tags on the forge only.

Two answers of the owner bound it:

- **The website stays.** `weida.doodleshnookie.net` ([0033](0033-the-website-moves-out.md)) is
  public and needs no account, so it remains every `homepage`, `Documentation` and "Website"
  link. GitHub is the repository, the downloads and the issue tracker, not the website.
- **No push mirror on the forge.** GitHub receives `main` and the tags from the owner's checkout,
  whose `origin` has two push URLs, the forge and GitHub. The publish jobs still push the tags
  they release, so a release does not depend on that checkout having pushed.
  *Amended by [0051](0051-github-gets-main-from-a-push-mirror.md):* the forge has a push mirror of
  `main` and the tags to GitHub, so a clone whose `origin` names the forge only no longer leaves
  GitHub behind.

## 5. Follow-ups

- The identities ship with `0.1.0-alpha.20`. The tag `v0.1.0-alpha.19` keeps the old ones (its
  `Package.swift` names an asset on the forge), and its Go, Swift and Maven packages are never
  published.
- `GITHUB_RELEASE_TOKEN` is stored in `secret/zeughaus/git.doodleshnookie.net/tuco86/weida/shell`
  and granted to `tag v*` in the CI's `ci.toml`, and the namespace `io.github.tuco86` is verified
  on the Central Portal (2026-12-08).
