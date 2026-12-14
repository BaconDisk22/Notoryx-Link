# NOTORYX LINK — Development Status

**Last updated:** 2026-12-05  
**Active branch:** dev/meshcore-usb-adapter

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
| MeshCore protocol ACK correlation | NOT STARTED | Send currently reports transport/API acceptance only |
| Meshtastic adapter | NOT STARTED | Requires separate native API research and fake-backed tests |
| Reticulum/LXMF adapter | NOT STARTED | Requires separate native API research and fake-backed tests |
| Durable message queue | NOT STARTED | SQLite deduplication is not a durable outbound queue |
| UI / operations console | NOT STARTED | Product UI framework not selected |
| Physical hardware testing | BLOCKED | Requires companion radio and repeatable test environment |

## Completed milestones

- PR #1: protocol-neutral core foundation.
- PR #2: separate inbound events from outbound routed envelopes.
- PR #3: durable SQLite message-ID deduplication.
- PR #4: evidence-backed delivery reports.
- PR #5: verified adapter capability declarations.
- PR #6 development: optional MeshCore USB serial adapter with fake-client tests.

## MeshCore adapter boundaries

- Uses the official meshcore Python package as an optional dependency.
- Subscribes to direct-contact and channel message events and starts automatic message fetching.
- Preserves documented sender-prefix and channel-index metadata.
- Does not invent a source message ID when the native event payload does not expose one.
- Sends direct messages to explicit hexadecimal public keys and channel messages to explicit channel indexes.
- Reports transport/API acceptance only; no protocol ACK is correlated yet.
- Does not claim a verified payload ceiling.
- Has not been tested with a physical companion radio or firmware.

## Safety invariants

- Unknown encryption visibility is not treated as readable.
- Missing native sender, channel, or message IDs remain unknown; adapters must not fabricate them.
- Routing destinations are selected after inbound receipt.
- Transport/API acceptance is not protocol-level delivery confirmation.
- Native identities and protocol semantics remain distinct.

## Next priorities

1. Add per-message MeshCore ACK correlation using the expected ACK code returned by direct send.
2. Add explicit delivery timeout behavior without treating timeout as successful delivery.
3. Add physical USB companion validation and record firmware/library versions.
4. Implement the Meshtastic adapter behind its own optional dependency.
5. Build a durable outbound queue with expiry and restart recovery.
