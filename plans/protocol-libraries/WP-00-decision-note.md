# WP-00: the decision note

**Worker:** good. **Depends on:** the owner's answers to README §5. **Blocks:** everything.

## Goal

Record the architecture of README §1-§2 as decision note `docs/decisions/0049-protocol-libraries-in-every-language.md`,
with the owner's answers to README §5, and mark what it supersedes, so the work packages after
it implement a written decision rather than a conversation.

## Owns

- `docs/decisions/0049-protocol-libraries-in-every-language.md` (new)
- `docs/decisions/README.md` (the 0049 row; the status column of every note it amends)
- the status lines of the notes it amends (only the `Status:` line and, where the note has one,
  a one-line pointer at the top; never their body)
- `docs/c/README.md`: a new section "Protocol libraries" after R13 (the prefix rule, the shared
  machinery, the per-library error table, the version rule); R1-R13 stay as they are

## Change

1. Read `docs/decisions/0048-tls-crypto-on-aws-lc-rs.md` for the format (header block with
   Status, Date, Related; §1 question, §2 evidence, §3 options with named losses, §4 decision,
   §5 follow-ups) and `docs/decisions/README.md` for the row style.
2. Read the notes this one amends, so the amendments are exact:
   - `0013-competitor-libraries.md` §4.2 (no foreign library under `weida`), only if the owner
     answered yes to README §5 question 3;
   - `0014-parallel-libraries.md` §2 and `0030-which-runtimes-and-in-which-order.md` §3.1
     (PyO3 foundation for bindings);
   - `0045-the-c-abi-is-the-boundary.md` §4 (around lines 133-136: foreign-protocol Python
     bindings keep `weida-py-core`);
   - `0046-how-each-language-binds-libweida.md` (one `libweida`; Go and Swift link it
     statically).
3. Write the note. Evidence: the measured sizes and the survey facts of README §6; the static
   linking constraint (README §2 rule 4); the prefix constraint (rule 1); the four TLS shapes and
   three callbacks the C layer must normalise. Options at least: one fat library; per-protocol
   libraries only; per-protocol plus one full build (chosen); keeping PyO3 for Python. Decision:
   README §1 and §2 with the owner's answers to §5. Follow-ups: the work packages, by name.
4. Add the "Protocol libraries" section to `docs/c/README.md`: the prefix rule with the
   machinery names (`<prefix>_last_error_*`, `<prefix>_strerror`, `<prefix>_version`,
   `<prefix>_poll`, `<prefix>_poll_item`, `<PREFIX>_EAGAIN` ... `<PREFIX>_EPANIC` with the same
   values 100-104), each library's own R9 code table starting at 1, and the version rule.

## Acceptance

- The note reads as a decision someone outside the conversation can follow, in the format of
  0048, and every amended note's status names 0049.
- Every answer to README §5 appears in the note, with its reason.
- `docs/c/README.md` rules R1-R13 are unchanged in wording; the new section is additive.
- No other file changed.
