# 0051 — GitHub gets `main` from the forge's push mirror

- **Status:** accepted
- **Date:** 2026-12-14
- **Amends:** [0050](0050-the-public-identity-is-github.md) §4 (the answer "No push mirror on the
  forge")
- **Related:** [libraries/weida-go.md](../libraries/weida-go.md) §5

## 1. The question

0050 §4 left GitHub's copy of `main` and the tags to the owner's checkout, whose `origin` pushes to
the forge and to GitHub at once. On 2026-12-13 GitHub's `main` was three commits behind the forge
(`cb76e67` against `60c1466`): those commits reached the forge from a clone whose `origin` names
the forge only, and nothing told anyone. The tags matched, because the publish jobs push the tags
they release themselves.

So the question is: **what puts `main` on GitHub when a commit reaches the forge from a clone
without the second push URL.**

## 2. The evidence

- **Forgejo 16 has push mirrors with a branch filter.** A filtered mirror's remote pushes the named
  branches and `+refs/tags/*:refs/tags/*`, by force (`services/mirror/mirror_push.go`), after
  every push to the repository (`sync_on_commit`) and on an interval besides. Its first sync on
  2026-12-14 left the forge-only branch `b039-pipes` off GitHub.
- **The forge is private, GitHub is public.** An unfiltered mirror publishes every working branch
  and deletes on GitHub what is deleted on the forge.
- **A mirror overwrites GitHub.** A commit made on GitHub alone, a merged pull request, is gone at
  the next sync. Neither pull request GitHub has had (#1 and #2, drafts by cebor) was merged
  there; [0037](0037-layered-segments.md) took #2 apart rather than merging it.
- **A credential exists.** `GITHUB_RELEASE_TOKEN` (0050 §4) has Contents read and write on
  `tuco86/weida` alone, and the repository has no `.github/` workflows a push could need another
  permission for. A deploy key would not expire, but no token at hand has the Administration
  permission that registers one.

## 3. The options

1. **Keep 0050's answer.** Every clone that pushes to the forge needs the second push URL, and one
   without it leaves GitHub behind unnoticed.
2. **Mirror every ref.** Makes the forge's working branches public.
3. **Mirror `main` and the tags.** GitHub's `main` becomes the forge's, by force; nothing is
   merged on GitHub.

## 4. The decision

**The forge repository `tuco86/weida` has one push mirror to `https://github.com/tuco86/weida.git`
with the branch filter `main`**, so it sends `main` and every tag, on each push and every 8 hours,
over HTTPS with `GITHUB_RELEASE_TOKEN`. The owner decided it on 2026-12-14, with the token over a
deploy key:

- **Merges happen on the forge.** A pull request on GitHub is fetched (`refs/pull/<n>/head`),
  landed on the forge's `main`, and reaches GitHub through the mirror.
- **The publish jobs keep pushing the tags they release** (0050 §4), so a release does not depend
  on the mirror having synced.
- **The owner's checkout keeps its two push URLs.** A push the mirror repeats is a no-op.

## 5. Follow-ups

- **The token has a second holder.** Forgejo's API cannot change a push mirror's password, so the
  rotation of `GITHUB_RELEASE_TOKEN` (expires 2027-12-08) deletes the mirror and creates it again
  with the new token.
- **A failing sync alerts nobody.** It shows as `last_error` of
  `GET /api/v1/repos/tuco86/weida/push_mirrors` on the forge.
