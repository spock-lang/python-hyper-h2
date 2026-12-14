"""
Regression test: acknowledging an earlier SETTINGS frame must not prematurely
apply settings from subsequent unacknowledged pipelined SETTINGS frames
(RFC 9113 Section 6.5.3).
"""
from __future__ import annotations

import h2.config
import h2.connection
import h2.events
from h2.settings import SettingCodes


def test_pipelined_settings_ack_only_applies_acked_frame() -> None:
    """
    When a peer pipelines two SETTINGS frames:
      1. SETTINGS {MAX_FRAME_SIZE: 32768}
      2. SETTINGS {INITIAL_WINDOW_SIZE: 1000}
    receiving the peer's ACK for frame 1 must ONLY apply MAX_FRAME_SIZE and
    must NOT prematurely apply INITIAL_WINDOW_SIZE from frame 2.
    """
    client = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=True),
    )
    server = h2.connection.H2Connection(
        config=h2.config.H2Configuration(client_side=False),
    )

    # Complete initial handshake
    client.initiate_connection()
    server.initiate_connection()
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())
    server.receive_data(client.data_to_send())
    client.receive_data(server.data_to_send())

    # Open stream 1 so server can send response data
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
    server.send_headers(1, [(":status", "200")])
    client.receive_data(server.data_to_send())

    # Client pipelines two distinct SETTINGS frames before receiving either ACK
    client.update_settings({SettingCodes.MAX_FRAME_SIZE: 32768})
    frame1_bytes = client.data_to_send()

    client.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 1000})
    frame2_bytes = client.data_to_send()

    # Server receives ONLY frame 1, emits ACK 1, and sends 2000 bytes of DATA
    # (valid because server has NOT received frame 2's INITIAL_WINDOW_SIZE=1000)
    server.receive_data(frame1_bytes)
    server.send_data(1, b"x" * 2000)
    s2c_after_frame1 = server.data_to_send()

    # Client receives ACK 1 + the 2000-byte DATA frame
    events = client.receive_data(s2c_after_frame1)

    ack_events = [e for e in events if isinstance(e, h2.events.SettingsAcknowledged)]
    assert len(ack_events) == 1
    assert SettingCodes.MAX_FRAME_SIZE in ack_events[0].changed_settings
    assert SettingCodes.INITIAL_WINDOW_SIZE not in ack_events[0].changed_settings
    assert client.local_settings.max_frame_size == 32768
    assert client.local_settings.initial_window_size == 65535

    # Now server receives frame 2 and sends ACK 2
    server.receive_data(frame2_bytes)
    events2 = client.receive_data(server.data_to_send())
    ack_events2 = [e for e in events2 if isinstance(e, h2.events.SettingsAcknowledged)]
    assert len(ack_events2) == 1
    assert SettingCodes.INITIAL_WINDOW_SIZE in ack_events2[0].changed_settings
    assert client.local_settings.initial_window_size == 1000


def test_empty_settings_followed_by_update_settings_before_ack() -> None:
    """
    When an empty SETTINGS frame is pipelined ahead of a non-empty SETTINGS frame,
    ACK 1 must acknowledge only the empty frame, leaving frame 2 pending until ACK 2.
    """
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

    client.update_settings({})
    frame1_bytes = client.data_to_send()
    client.update_settings({SettingCodes.INITIAL_WINDOW_SIZE: 1000})
    frame2_bytes = client.data_to_send()

    server.receive_data(frame1_bytes)
    events = client.receive_data(server.data_to_send())
    ack_events = [e for e in events if isinstance(e, h2.events.SettingsAcknowledged)]
    assert len(ack_events) == 1
    assert ack_events[0].changed_settings == {}
    assert client.local_settings.initial_window_size == 65535

    server.receive_data(frame2_bytes)
    events2 = client.receive_data(server.data_to_send())
    ack_events2 = [e for e in events2 if isinstance(e, h2.events.SettingsAcknowledged)]
    assert len(ack_events2) == 1
    assert SettingCodes.INITIAL_WINDOW_SIZE in ack_events2[0].changed_settings
    assert client.local_settings.initial_window_size == 1000
