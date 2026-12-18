import asyncio
from datetime import datetime, timezone
from notoryx_link.core.models import DeliveryReport, DeliveryState, ProtocolName
from .meshtastic_address import parse_destination

async def send_text(interface, message):
    def report(state, **kwargs):
        return DeliveryReport(state=state, observed_at=datetime.now(timezone.utc), **kwargs)
    if message.destination_network != ProtocolName.MESHTASTIC or message.content_type != "text/plain":
        return report(DeliveryState.REJECTED)
    if message.expires_at and message.expires_at <= datetime.now(timezone.utc):
        return report(DeliveryState.EXPIRED)
    try:
        destination, channel = parse_destination(message.destination_address or "")
        text = message.payload.decode("utf-8")
    except ValueError:
        return report(DeliveryState.REJECTED)
    if interface is None:
        return report(DeliveryState.FAILED)
    try:
        packet = await asyncio.to_thread(interface.sendText, text, destinationId=destination, channelIndex=channel, wantAck=False)
    except Exception as exc:
        return report(DeliveryState.FAILED, detail=type(exc).__name__)
    if packet is None:
        return report(DeliveryState.FAILED, detail="No native packet returned")
    return report(DeliveryState.TRANSPORT_ACCEPTED, transport_accepted=True)
