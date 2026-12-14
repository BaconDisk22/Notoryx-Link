# NOTORYX LINK

**Status:** Early engineering foundation — not production-ready.

NOTORYX LINK is a policy-controlled interoperability gateway project for MeshCore, Meshtastic, and Reticulum/LXMF. It preserves each network's native identity, security model, payload semantics, and delivery guarantees rather than assuming the protocols are interchangeable.

## Current implementation

The main branch contains the protocol-neutral Python core:

- Outbound message envelope with source/destination provenance.
- Separate inbound message model that does not assume a destination.
- Explicit encryption visibility context.
- Allow-listed cross-network routing policy.
- Gateway-path loop prevention and message expiry checks.
- Configurable destination payload limits.
- In-memory message-ID deduplication.
- Async protocol adapter contract.
- Standard-library unit tests and GitHub Actions CI.

**No native radio adapter is implemented yet. No physical hardware has been tested.** The current deduplication cache is process-local and is not durable across restarts.

## Repository structure

- src/notoryx_link/core: domain models, routing policy, deduplication
- src/notoryx_link/adapters: native protocol adapter contract
- tests: standard-library unit tests
- docs/research: protocol research
- docs/architecture: engineering decisions and invariants
- docs/STATUS.md: progress, validation, and blockers

## Development

Requires Python 3.11 or newer.

Run tests from the repository root:

    PYTHONPATH=src python -m unittest discover -s tests -v

Compile source and tests:

    python -m compileall -q src tests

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
- [Development status](docs/STATUS.md)

## Roadmap

1. **Core foundation:** domain models, policy, deduplication, adapter contract, tests, and CI.
2. **Adapter boundary:** distinct inbound events and outbound routed envelopes, with provenance preserved.
3. **MeshCore adapter:** optional native dependency, fake-backed tests, and explicit delivery-state mapping.
4. **Durable gateway:** persistent queue, expiry, restart recovery, and bounded retry policy.
5. **Physical interoperability lab:** test real devices and record reproducible evidence.
6. **Operational interface:** connection health, queue state, message provenance, diagnostics, and privacy disclosures.

See [GitHub Actions](../../actions) for automated validation.
