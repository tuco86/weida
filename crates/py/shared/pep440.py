"""The PEP 440 spelling of a Cargo version, once: the build hook and the
wheel smoke tests import it."""


def pep440(version: str) -> str:
    """`0.1.0` stays, `0.1.0-alpha.6` is `0.1.0a6`, and a trailing `-dev` adds
    `.dev0`."""
    dev = version.endswith("-dev")
    if dev:
        version = version[: -len("-dev")]
    base, _, pre = version.partition("-")
    if pre:
        kind, number = pre.split(".")
        base += {"alpha": "a", "beta": "b", "rc": "rc"}[kind] + number
    return base + ".dev0" if dev else base
