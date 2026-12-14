# NOTORYX LINK — Development Status

**Last updated:** 2026-12-05  
**Active branch:** dev/inbound-adapter-contract

## Status summary

| Area | Status | Evidence / limitation |
|---|---|---|
| Repository audit | COMPLETE | Initial repository tree and history inspected |
| Protocol research baseline | IN PROGRESS | Official API entry points identified; exact dependency/version validation remains |
| Python core package | COMPLETE | Domain models, policy, deduplication, and adapter contract |
| Routing safety checks | COMPLETE | Explicit allowlist, expiry, loop, payload, and content-type checks |
| Inbound/outbound boundary | IMPLEMENTED | Inbound native event is distinct from outbound routed envelope |
| Unit tests | PENDING CI | Expanded suite includes 20 standard-library tests |
| Python compilation | PENDING CI | Hosted workflow configured |
| GitHub Actions workflow | PASSING ON PRIOR COMMIT | Push and pull-request runs passed after removing unused pip cache |
| Native protocol adapters | NOT STARTED | No concrete adapter or physical-device verification |
| Durable queue | NOT STARTED | Current deduplication is process-local only |
| UI / operations console | NOT STARTED | Product UI framework not selected |
| Physical hardware testing | BLOCKED | Requires a test radio and an available test environment |

## Completed milestones

- PR #1 merged to main: protocol-neutral core foundation.
- CI runner allocation was restored after GitHub Actions billing was enabled.
- Unused pip cache configuration was removed; hosted push and pull-request workflows passed.
- Current milestone adds InboundMessage, preserving native provenance without requiring a destination, and updates the adapter receive contract.

## Safety invariants

- Unknown encryption visibility is not treated as readable.
- Missing native sender, channel, or message IDs remain unknown; adapters must not fabricate them.
- Routing destinations are selected after inbound receipt.
- Transport/API acceptance is not protocol-level delivery confirmation.
- Native identities and protocol semantics remain distinct.

## Next priorities

1. Verify the exact current MeshCore Python package release, license, and API signatures.
2. Implement a fake-tested MeshCore USB adapter behind an optional dependency.
3. Map contact and channel events without inventing absent native identifiers.
4. Map send results only to the strongest observable delivery state.
5. Add durable queue persistence and restart recovery.
6. Validate with physical hardware before marking the adapter COMPLETE or production-ready.
