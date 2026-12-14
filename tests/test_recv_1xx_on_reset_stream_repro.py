"""
Regression test: receiving an in-flight 1xx informational response HEADERS
frame on a stream that was locally reset via RST_STREAM must be treated as a
stream-level closed-stream event (RFC 9113 Section 5.1), not a fatal
connection-level ProtocolError.
"""
from __future__ import annotations

import h2.config
import h2.connection
import h2.errors


def test_recv_informational_headers_on_locally_reset_stream() -> None:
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

    # Client opens stream 1
    client.send_headers(
        1,
        [
            (":method", "GET"),
            (":path", "/"),
            (":scheme", "https"),
            (":authority", "example.com"),
        ],
        end_stream=True,
    )
    server.receive_data(client.data_to_send())

    # Server sends a 103 Early Hints informational response while in flight
    server.send_headers(1, [(":status", "103"), ("link", "</app.js>; rel=preload")])
    in_flight_1xx = server.data_to_send()

    # Concurrently, client resets stream 1 before receiving the 103 response
    client.reset_stream(1, error_code=h2.errors.ErrorCodes.CANCEL)
    _ = client.data_to_send()

    # Client now receives the in-flight 103 HEADERS frame on the locally reset stream.
    # Per RFC 9113 Section 5.1 this must NOT raise a connection-level ProtocolError.
    events = client.receive_data(in_flight_1xx)
    assert events == []
