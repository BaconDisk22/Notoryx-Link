import asyncio
from datetime import datetime, timezone
from notoryx_link.core.models import DeliveryReport, DeliveryState, ProtocolName
from .meshtastic_address import parse_destination

# Native limit enforced by the meshtastic library (mesh_pb2.Constants.DATA_PAYLOAD_LEN).
MAX_PAYLOAD_BYTES = 233


async def send_text(interface, message):
    def report(state, **kwargs):
        return DeliveryReport(state=state, observed_at=datetime.now(timezone.utc), **kwargs)
    if message.destination_network != ProtocolName.MESHTASTIC:
        return report(DeliveryState.REJECTED, detail="destination network is not Meshtastic")
    if message.content_type != "text/plain":
        return report(DeliveryState.REJECTED, detail="only text/plain is supported")
    if message.expires_at and message.expires_at <= datetime.now(timezone.utc):
        return report(DeliveryState.EXPIRED, detail="message expired before native dispatch")
    if len(message.payload) > MAX_PAYLOAD_BYTES:
        return report(
            DeliveryState.REJECTED,
            detail=f"payload is {len(message.payload)} bytes; Meshtastic allows {MAX_PAYLOAD_BYTES}",
        )
    try:
        destination, channel = parse_destination(message.destination_address or "")
    except ValueError as exc:
        return report(DeliveryState.REJECTED, detail=str(exc))
    try:
        text = message.payload.decode("utf-8")
    except UnicodeDecodeError:
        return report(DeliveryState.REJECTED, detail="payload is not valid UTF-8")
    if interface is None:
        return report(DeliveryState.FAILED, detail="Meshtastic interface is not connected")
    try:
        packet = await asyncio.to_thread(interface.sendText, text, destinationId=destination, channelIndex=channel, wantAck=False)
    except Exception as exc:
        return report(DeliveryState.FAILED, detail=type(exc).__name__)
    if packet is None:
        return report(DeliveryState.FAILED, detail="No native packet returned")
    return report(
        DeliveryState.TRANSPORT_ACCEPTED, transport_accepted=True,
        detail="Meshtastic accepted the packet; no ACK was requested, so delivery is unconfirmed",
    )
