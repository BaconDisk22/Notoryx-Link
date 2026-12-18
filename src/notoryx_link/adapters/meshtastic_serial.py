"""Optional synchronous native serial interface behind an async lifecycle."""
import asyncio
from importlib import import_module

class MeshtasticSerial:
    def __init__(self, port, *, factory=None):
        if not isinstance(port, str) or not port.strip():
            raise ValueError("serial port required")
        self.port = port
        self.factory = factory
        self.interface = None
        self._lock = asyncio.Lock()

    async def connect(self):
        async with self._lock:
            if self.interface is None:
                factory = self.factory
                if factory is None:
                    factory = import_module("meshtastic.serial_interface").SerialInterface
                self.interface = await asyncio.to_thread(factory, devPath=self.port)

    async def close(self):
        async with self._lock:
            if self.interface is not None:
                await asyncio.to_thread(self.interface.close)
                self.interface = None
