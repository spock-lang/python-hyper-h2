"""
Regression test: when a client refuses an in-flight PUSH_PROMISE on a locally
reset parent stream by sending RST_STREAM(REFUSED_STREAM) for the promised
stream ID, subsequent in-flight frames (HEADERS/DATA) on that refused promised
stream must be recognized as belonging to a locally reset stream rather than
treated as a new idle stream or crashing with StreamIDTooLowError (RFC 9113
Sections 5.1 and 6.6).
"""
from __future__ import annotations

import h2.config
import h2.connection
import h2.errors


def _make_connected_pair() -> tuple[h2.connection.H2Connection, h2.connection.H2Connection]:
    client = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=True),
    )
    server = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=False),
    )
    client.initiate_connection()
    server.initiate_connection()
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())
    return client, server


def test_in_flight_headers_after_refused_push_promise_single() -> None:
    client, server = _make_connected_pair()

    client.send_headers(
        1,
        [(":method", "GET"), (":path", "/"), (":scheme", "https"), (":authority", "example.com")],
        end_stream=True,
    )
    server.receive_data(client.data_to_send())

    # Server pushes stream 2 on parent 1 and immediately starts sending response on stream 2
    server.push_stream(
        1, 2,
        [(":method", "GET"), (":path", "/a.css"), (":scheme", "https"), (":authority", "example.com")],
    )
    server.send_headers(2, [(":status", "200")], end_stream=True)
    in_flight = server.data_to_send()

    # Concurrently, client resets parent stream 1 before seeing the PUSH_PROMISE
    client.reset_stream(1, error_code=h2.errors.ErrorCodes.CANCEL)
    _ = client.data_to_send()

    # Client receives PUSH_PROMISE(1->2) followed by HEADERS(2)
    events = client.receive_data(in_flight)
    assert events == []


def test_in_flight_headers_after_refused_push_promise_and_higher_push() -> None:
    client, server = _make_connected_pair()

    for sid in (1, 3):
        client.send_headers(
            sid,
            [(":method", "GET"), (":path", f"/{sid}"), (":scheme", "https"), (":authority", "example.com")],
            end_stream=True,
        )
    server.receive_data(client.data_to_send())

    # Client resets stream 3 concurrently
    client.reset_stream(3, error_code=h2.errors.ErrorCodes.CANCEL)
    _ = client.data_to_send()

    # Server pushes stream 2 on stream 3, then pushes stream 4 on stream 1,
    # then sends response headers on stream 2 before receiving RST_STREAM(3)
    server.push_stream(
        3, 2,
        [(":method", "GET"), (":path", "/p2"), (":scheme", "https"), (":authority", "example.com")],
    )
    server.push_stream(
        1, 4,
        [(":method", "GET"), (":path", "/p4"), (":scheme", "https"), (":authority", "example.com")],
    )
    server.send_headers(2, [(":status", "200")], end_stream=True)
    in_flight = server.data_to_send()

    # Client must NOT raise StreamIDTooLowError(2, 4)
    events = client.receive_data(in_flight)
    assert any(getattr(e, "pushed_stream_id", None) == 4 for e in events)
