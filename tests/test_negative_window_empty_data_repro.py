"""
Regression test: receiving a zero-length DATA frame (e.g. with END_STREAM set)
when a stream's inbound flow-control window is negative due to a decreased
SETTINGS_INITIAL_WINDOW_SIZE must be allowed per RFC 9113 Sections 6.9.1 and
6.9.2, not rejected with FlowControlError.
"""
from __future__ import annotations

import h2.config
import h2.connection
import h2.events
from h2.settings import SettingCodes


def test_empty_data_frame_allowed_when_inbound_window_is_negative() -> None:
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

    # Client opens stream 1 and sends 100 bytes of DATA
    client.send_headers(
        1,
        [(":method", "POST"), (":path", "/"), (":scheme", "https"), (":authority", "example.com")],
        end_stream=False,
    )
    client.send_data(1, b"a" * 100, end_stream=False)
    server.receive_data(client.data_to_send())

    # Server lowers SETTINGS_INITIAL_WINDOW_SIZE to 50 -> stream 1 window becomes -50
    server.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 50})
    client.receive_data(server.data_to_send())
    server.receive_data(client.data_to_send())

    assert client.local_flow_control_window(1) == -50
    assert server.streams[1].inbound_flow_control_window == -50

    # Client sends a zero-length DATA frame with END_STREAM=True (RFC 9113 §6.9.1)
    client.send_data(1, b"", end_stream=True)
    events = server.receive_data(client.data_to_send())

    assert any(isinstance(e, h2.events.DataReceived) and e.data == b"" for e in events)
    assert any(isinstance(e, h2.events.StreamEnded) and e.stream_id == 1 for e in events)
