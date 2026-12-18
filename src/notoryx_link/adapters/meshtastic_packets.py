"""Translate decoded Meshtastic text packets without inventing provenance."""
from datetime import datetime, timezone
from notoryx_link.core.models import EncryptionContext, InboundMessage, ProtocolName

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
        source_sender=optional(packet.get("fromId", packet.get("from"))),
        source_channel=optional(packet.get("channel")),
        source_message_id=optional(packet.get("id")),
        security=EncryptionContext(gateway_can_read_payload=True),
    )
