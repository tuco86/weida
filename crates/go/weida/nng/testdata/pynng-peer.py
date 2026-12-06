"""The NNG C library's side of interop_test.go, through pynng.

The JavaScript package's test/integration/pynng-peer.py, which the JVM and
BEAM packages run too. One scenario per run, named by the first argument,
with the URL second. The script prints `ready` once its socket listens, then
what it received, one line each; where the Go side has to finish reading
first, it waits for its standard input to end before it closes the socket.
Every pynng call blocks and nothing here has a timeout: go test's -timeout
is the hang guard, as the CI job's budget is for the Python package's
interop suite.
"""

import sys
import time

import pynng


def wait_for_pipe(sock):
    """A publication or a survey sent before the pipe exists reaches nobody."""
    while not sock.pipes:
        time.sleep(0.005)


def say(line):
    print(line, flush=True)


def main():
    scenario = sys.argv[1]
    url = sys.argv[2] if len(sys.argv) > 2 else None
    if scenario == "version":
        say(f"{pynng.__version__} {pynng.ffi.string(pynng.lib.nng_version()).decode()}")
    elif scenario == "req-dial":
        with pynng.Req0(dial=url) as peer:
            peer.send(b"from C")
            say(peer.recv().decode())
    elif scenario == "rep-listen":
        with pynng.Rep0(listen=url) as peer:
            say("ready")
            peer.send(b"re:" + peer.recv())
            sys.stdin.read()
    elif scenario == "pub-listen":
        with pynng.Pub0(listen=url) as peer:
            say("ready")
            wait_for_pipe(peer)
            peer.send(b"sports.result")
            peer.send(b"weather.rain")
            sys.stdin.read()
    elif scenario == "pull-listen":
        with pynng.Pull0(listen=url) as peer:
            say("ready")
            say(peer.recv().decode())
    elif scenario == "surveyor-listen":
        # The survey window is wide: the answer ends the wait early, so a wide
        # window costs nothing.
        with pynng.Surveyor0(listen=url, survey_time=30000) as peer:
            say("ready")
            wait_for_pipe(peer)
            peer.send(b"who is there")
            say(peer.recv().decode())
    else:
        raise SystemExit(f"no scenario {scenario}")


main()
