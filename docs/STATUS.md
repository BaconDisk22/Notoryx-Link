# NOTORYX LINK — Development Status

**Last updated:** 2026-12-14  
**Version:** 0.1.0a3

## Status summary

| Area | Status | Evidence / limitation |
|---|---|---|
| Protocol-neutral core | COMPLETE | Models, routing policy, adapter contract, and unit tests |
| Routing safety checks | COMPLETE | Explicit allowlist, expiry, loop, payload, and content-type checks |
| Inbound/outbound boundary | IMPLEMENTED | Inbound native event is distinct from outbound routed envelope |
| Evidence-backed delivery reports | IMPLEMENTED | Transport acceptance and protocol confirmation are separate states |
| Adapter capability contract | IMPLEMENTED | Conservative defaults; capabilities are implementation declarations |
| Durable deduplication | IMPLEMENTED | Optional SQLite backend persists IDs across restarts on one host |
| MeshCore companion adapter | IMPLEMENTED, MOCK-TESTED | Official Python package API; fake-client tests; no physical radio validation |
| MeshCore protocol ACK correlation | IMPLEMENTED, MOCK-TESTED | MeshCoreAckAdapter, direct messages only |
| Meshtastic adapter | IMPLEMENTED, MOCK-TESTED, UNRELEASED | USB serial; text send and receive; no ACK; 233 byte limit; not tested with a physical radio |
| Reticulum/LXMF adapter | NOT STARTED | Requires separate native API research and fake-backed tests |
| Durable message queue | IMPLEMENTED | SQLite queue with leases, retry schedule and dead letters |
| Queue maintenance | IMPLEMENTED | Expiry to dead letters, lease recovery, dead letter pruning, stats |
| Background dispatch service | IMPLEMENTED | Batches, maintenance timer, error backoff, clean stop, health counters |
| Transport recovery | IMPLEMENTED, MOCK-TESTED | ReconnectingAdapter rebuilds the adapter after a drop; not tested with a real unplugged radio |
| UI / operations console | NOT STARTED | Product UI framework not selected |
| Physical hardware testing | BLOCKED | Requires companion radio and repeatable test environment |

## Completed milestones

- PR #1: protocol-neutral core foundation.
- PR #2: separate inbound events from outbound routed envelopes.
- PR #3: durable SQLite message-ID deduplication.
- PR #4: evidence-backed delivery reports.
- PR #5: verified adapter capability declarations.
- PR #6: optional MeshCore USB serial adapter with fake-client tests.
- PRs #7 to #13: ACK registry and adapter, outbound queue, dispatcher, retry policy and saved retry schedule.
- Meshtastic components from old PRs 44 to 48 restored from a recovery archive (not byte for byte verified), then joined into MeshtasticAdapter with fixes for numeric sender ids, channel 0 broadcasts and oversize payloads.
- Rebuilt for v0.1.0a3: queue maintenance, background dispatch service, transport recovery. These are new code written from the old plan, not the lost originals.

These numbers refer to the previous repository. Its later work (PRs 14 to 50) was not recovered.

## MeshCore adapter boundaries

- Uses the official meshcore Python package as an optional dependency.
- Subscribes to direct-contact and channel message events and starts automatic message fetching.
- Preserves documented sender-prefix and channel-index metadata.
- Does not invent a source message ID when the native event payload does not expose one.
- Sends direct messages to explicit hexadecimal public keys and channel messages to explicit channel indexes.
- MeshCoreAdapter reports transport/API acceptance only. MeshCoreAckAdapter correlates ACKs for direct messages.
- Does not claim a verified payload ceiling.
- Has not been tested with a physical companion radio or firmware.

## Safety invariants

- Unknown encryption visibility is not treated as readable.
- Missing native sender, channel, or message IDs remain unknown; adapters must not fabricate them.
- Routing destinations are selected after inbound receipt.
- Transport/API acceptance is not protocol-level delivery confirmation.
- Native identities and protocol semantics remain distinct.

## Next priorities

1. Add physical USB companion validation and record firmware/library versions.
2. Test an unplugged and replugged radio with ReconnectingAdapter.
3. Test the Meshtastic adapter with a physical radio, then a MeshCore to Meshtastic bridge on real hardware.
