import asyncio
from .meshtastic_packets import decode_text_packet

class ReceiveBridge:
    def __init__(self, interface, *, capacity=256):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.interface = interface
        self.loop = asyncio.get_running_loop()
        self.queue = asyncio.Queue(maxsize=capacity)
        self.dropped = 0

    def on_receive(self, packet, interface):
        if interface is not self.interface:
            return
        message = decode_text_packet(packet)
        if message is not None:
            self.loop.call_soon_threadsafe(self._offer, message)

    def _offer(self, message):
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            self.dropped += 1

    async def receive(self):
        return await self.queue.get()
