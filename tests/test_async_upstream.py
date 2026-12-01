"""Ordinary transfers make independent progress with a single routing worker on macOS."""

import socket
import struct
import sys

import pytest
from fixtures import px_port  # noqa: F401
from helpers import quit_px, run_px

pytestmark = pytest.mark.skipif(sys.platform != "darwin", reason="macOS upstream driver")


def read_headers(stream):
    status = stream.readline()
    while stream.readline() not in (b"\r\n", b""):
        pass
    return status


@pytest.mark.parametrize("event_loop", ["auto", "asyncio"])
def test_connect_during_http_response(px_port, tmp_path, event_loop):  # noqa: F811
    flags = f"--threads=1 --workers=1 --noproxy=* --event-loop={event_loop}"
    proc, cmd, log = run_px("upstream-io", px_port, tmp_path, flags)
    try:
        with socket.create_server(("127.0.0.1", 0)) as origin:
            origin.settimeout(5)
            host = f"127.0.0.1:{origin.getsockname()[1]}".encode()
            proxy = ("127.0.0.1", px_port)
            with socket.create_connection(proxy, timeout=5) as client, client.makefile("rb") as response:
                client.sendall(b"GET http://" + host + b"/ HTTP/1.1\r\nHost: " + host + b"\r\n\r\n")
                upstream, _ = origin.accept()
                with upstream, upstream.makefile("rb") as request:
                    upstream.settimeout(5)
                    assert read_headers(request).startswith(b"GET / ")
                    upstream.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\na")
                    assert read_headers(response).startswith(b"HTTP/1.1 200")
                    assert response.read(1) == b"a"

                    with socket.create_connection(proxy, timeout=5) as tunnel, tunnel.makefile("rb") as stream:
                        tunnel.sendall(b"CONNECT " + host + b" HTTP/1.1\r\nHost: " + host + b"\r\n\r\n")
                        assert read_headers(stream).startswith(b"HTTP/1.1 200")
                        peer, _ = origin.accept()
                        with peer:
                            peer.settimeout(5)
                            tunnel.sendall(b"x")
                            assert peer.recv(1) == b"x"
                            peer.sendall(b"y")
                            assert stream.read(1) == b"y"

                    # A reset must release the first upstream while it is still waiting for its last byte.
                    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                    response.close()
                    client.close()
                    assert upstream.recv(1) == b""
    finally:
        quit_px("upstream-io", proc, cmd, buffer=log)
        log.close()
