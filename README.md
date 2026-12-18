# NOTORYX LINK

**Status:** Early alpha (0.1.0a3), not production-ready. This is a Python library; there is no gateway program to run yet.

NOTORYX LINK is a policy-controlled interoperability gateway project for MeshCore, Meshtastic, and Reticulum/LXMF. It preserves each network's native identity, security model, payload semantics, and delivery guarantees rather than assuming the protocols are interchangeable.

## Current implementation

This version contains the protocol-neutral Python core, a fake-tested MeshCore companion adapter and the outbound delivery pipeline:

- Outbound message envelope with source/destination provenance.
- Separate inbound message model that does not assume a destination.
- Explicit encryption visibility context.
- Allow-listed cross-network routing policy.
- Gateway-path loop prevention and message expiry checks.
- Configurable destination payload limits.
- In-memory and SQLite-backed message-ID deduplication.
- Evidence-backed delivery reports and conservative adapter capability declarations.
- Optional MeshCore USB serial adapter using the official Python package.
- MeshCore ACK correlation for direct messages (MeshCoreAckAdapter).
- Durable SQLite outbound queue with recovery leases and dead-letter storage.
- Queue dispatcher with bounded retries and a saved retry schedule.
- Queue maintenance: expired messages kept as dead letters, stuck leases recovered, old dead letters pruned, queue stats.
- Background dispatch service that sends in batches, runs maintenance on a timer and keeps running after errors.
- ReconnectingAdapter, which rebuilds an adapter after its connection drops, with backoff.
- Fake-client tests for contact/channel receive, direct/channel send, and lifecycle handling.

**The MeshCore adapter has not been tested against physical hardware.** Its fake-backed tests do not establish compatibility with every firmware or device. MeshCoreAdapter reports transport/API acceptance only. MeshCoreAckAdapter also reports protocol confirmation for direct messages when a matching ACK arrives; channel messages have no ACK evidence. MeshCore payload-size limits remain unknown and are not advertised. There is no Reticulum adapter yet.

## Repository structure

- src/notoryx_link/core: domain models, routing policy, deduplication
- src/notoryx_link/adapters: native protocol adapter contract and adapters
- tests: standard-library unit tests
- docs/research: protocol research
- docs/architecture: engineering decisions and invariants
- docs/STATUS.md: progress, validation, and blockers

## Development

Requires Python 3.11 or newer.

Install the optional MeshCore adapter dependency:

    pip install -e ".[meshcore]"

Run tests from the repository root:

    PYTHONPATH=src python -m unittest discover -s tests -v

Compile source and tests:

    python -m compileall -q src tests

## Running the delivery pipeline

Added in 0.1.0a3.

    import asyncio
    from notoryx_link.adapters import MeshCoreAdapter, ReconnectingAdapter
    from notoryx_link.core.dispatch_service import DispatchService
    from notoryx_link.core.outbound_queue import SQLiteOutboundQueue
    from notoryx_link.core.queue_dispatcher import OutboundQueueDispatcher
    from notoryx_link.core.queue_maintenance import QueueMaintenance

    queue = SQLiteOutboundQueue("outbound.sqlite3")
    radio = ReconnectingAdapter(lambda: MeshCoreAdapter("/dev/ttyUSB0"))
    service = DispatchService(
        OutboundQueueDispatcher(queue, decode=my_decode, dispatch=radio.send),
        maintenance=QueueMaintenance(queue),
    )
    task = service.start()
    ...
    await service.stop()
    await radio.close()

`my_decode` turns the stored bytes back into a `MessageEnvelope`; the library does not pick a storage format for you. While the radio is unplugged, sends come back as FAILED and the queue retries them later, so nothing is lost unless a message expires or runs out of attempts. Both cases end up in the dead letter table.

## MeshCore adapter

The first adapter targets a MeshCore companion radio over USB serial. Instantiate it with the serial device path:

    from notoryx_link.adapters import MeshCoreAdapter

    adapter = MeshCoreAdapter("/dev/ttyUSB0")
    await adapter.connect()

Outbound destinations are explicit and protocol-native:

- contact:<hex-public-key> for a direct message
- channel:<index> for a channel message

The adapter accepts UTF-8 text payloads only. It preserves contact sender prefixes and channel indexes on receive. The current event API does not provide a stable source message identifier in the documented receive payloads, so the adapter leaves that field unset rather than fabricating one.

Always close the adapter when finished:

    await adapter.close()

## Meshtastic adapter

Unreleased: on main, not yet in a published version.

Connects to a Meshtastic radio over USB serial. Install the optional dependency first:

    pip install -e ".[meshtastic]"

The `meshtastic` package is licensed GPL-3.0. It is an optional extra that you install yourself; it is not bundled with NOTORYX LINK.

    from notoryx_link.adapters import MeshtasticAdapter, ReconnectingAdapter

    radio = ReconnectingAdapter(lambda: MeshtasticAdapter("/dev/ttyUSB0"))
    await radio.connect()

Destinations are explicit, never an implicit broadcast:

- node:!xxxxxxxx for a direct message (eight hex digits)
- channel:0 to channel:7 for a channel message

Text only, up to 233 bytes (the library's limit); longer messages are rejected before sending. No Meshtastic ACK is requested, so a send is reported as accepted by the radio, not as delivered. Received text keeps the sender id, channel (none for direct messages), packet id and receive time. If the USB link drops, receive raises ConnectionError after returning anything already queued, and ReconnectingAdapter rebuilds the connection.

**Not tested with a physical Meshtastic radio.** The tests use fake radios, plus one check against the real Meshtastic message system with a stand-in device.

## Safety and interoperability principles

1. Cross-network routes are disabled unless explicitly allow-listed.
2. Unknown encryption visibility fails closed by default.
3. A gateway transport accepting a message is not proof of radio-level delivery.
4. Native identities are never silently merged.
5. Gateway loops and expired messages are rejected.
6. Protocol-specific limits and semantics must be verified against the exact adapter, firmware, and transport version.
7. Native inbound events do not contain a destination until routing policy selects one.

## Research and engineering records

- [Interoperability matrix](docs/research/INTEROPERABILITY_MATRIX.md)
- [Research plan](docs/research/RESEARCH_PLAN.md)
- [Core foundation and next gates](docs/architecture/CORE_FOUNDATION.md)
- [MeshCore adapter design and limits](docs/architecture/MESHCORE_ADAPTER.md)
- [Development status](docs/STATUS.md)

## Roadmap

1. **Core foundation:** domain models, policy, deduplication, adapter contract, tests, and CI.
2. **Adapter boundary:** distinct inbound events and outbound routed envelopes, with provenance preserved.
3. **MeshCore adapter:** optional native dependency, fake-backed tests, and explicit delivery-state mapping.
4. **Delivery confirmation:** correlate MeshCore ACK codes to individual outbound messages.
5. **Durable gateway:** persistent queue, expiry, restart recovery, and bounded retry policy.
6. **Physical interoperability lab:** test real devices and record reproducible evidence.
7. **Operational interface:** connection health, queue state, message provenance, diagnostics, and privacy disclosures.

See [GitHub Actions](../../actions) for automated validation.

## License

Apache License 2.0. See [LICENSE](LICENSE).
