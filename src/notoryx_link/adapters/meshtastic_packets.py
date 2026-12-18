"""Translate decoded Meshtastic text packets without inventing provenance."""
from datetime import datetime, timezone
from notoryx_link.core.models import EncryptionContext, InboundMessage, ProtocolName

BROADCAST_NUM = 0xFFFFFFFF


def decode_text_packet(packet):
    decoded = packet.get("decoded")
    if not isinstance(decoded, dict) or decoded.get("portnum") != "TEXT_MESSAGE_APP":
        return None
    text = decoded.get("text")
    if not isinstance(text, str):
        return None

    def optional(value):
        return str(value) if value is not None and str(value).strip() else None

    return InboundMessage(
        source_protocol=ProtocolName.MESHTASTIC,
        payload=text.encode("utf-8"),
        content_type="text/plain",
        received_at=datetime.now(timezone.utc),
        source_timestamp=_rx_time(packet.get("rxTime")),
        source_sender=optional(packet.get("fromId")) or _node_id(packet.get("from")),
        source_channel=_channel(packet),
        source_message_id=optional(packet.get("id")),
        security=EncryptionContext(gateway_can_read_payload=True),
    )


def _node_id(value):
    """Format a numeric node number as Meshtastic's !xxxxxxxx id."""
    if isinstance(value, int) and not isinstance(value, bool) and 0 <= value < BROADCAST_NUM:
        return f"!{value:08x}"
    return None


def _channel(packet):
    """Channel index for broadcast packets; None for direct messages.

    The native library omits ``channel`` when it is 0, so a broadcast with
    no channel key is channel 0. A packet addressed to one node is a direct
    message and has no channel in the gateway's sense.
    """
    if "channel" in packet and packet["channel"] is not None:
        return str(packet["channel"])
    to = packet.get("to")
    if packet.get("toId") == "^all" or to == BROADCAST_NUM:
        return "0"
    return None


def _rx_time(value):
    if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
        try:
            return datetime.fromtimestamp(value, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    return None
