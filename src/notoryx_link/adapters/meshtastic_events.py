import asyncio
from .meshtastic_packets import decode_text_packet


class ReceiveBridge:
    """Move packets from the native reader thread into an asyncio queue.

    ``on_receive`` and ``on_lost`` run on the meshtastic library's thread,
    so they only hand work to the event loop. When the queue is full new
    messages are dropped and counted rather than blocking the radio.
    """

    def __init__(self, interface, *, capacity=256):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.interface = interface
        self.loop = asyncio.get_running_loop()
        self.queue = asyncio.Queue(maxsize=capacity)
        self.dropped = 0
        self.lost = asyncio.Event()

    def on_receive(self, packet, interface):
        if interface is not self.interface:
            return
        message = decode_text_packet(packet)
        if message is not None:
            self.loop.call_soon_threadsafe(self._offer, message)

    def on_lost(self, interface, **_):
        if interface is self.interface:
            self.loop.call_soon_threadsafe(self.lost.set)

    def _offer(self, message):
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            self.dropped += 1

    async def receive(self):
        """Return the next message; raise ConnectionError once the link is lost.

        Messages already queued are still returned before the error.
        """
        if not self.queue.empty():
            return self.queue.get_nowait()
        if self.lost.is_set():
            raise ConnectionError("Meshtastic connection lost")
        getter = asyncio.ensure_future(self.queue.get())
        waiter = asyncio.ensure_future(self.lost.wait())
        try:
            done, _ = await asyncio.wait(
                {getter, waiter}, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for task in (getter, waiter):
                if not task.done():
                    task.cancel()
        if getter in done:
            return getter.result()
        raise ConnectionError("Meshtastic connection lost")
