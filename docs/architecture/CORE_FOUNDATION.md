# NOTORYX LINK — Core and Adapter Boundary

**Status:** Implemented foundation and inbound adapter contract

## Why Python first

The initial adapter research identified maintained Python entry points for MeshCore, Meshtastic, and Reticulum/LXMF. A Python domain core allows the project to evaluate native adapters without coupling routing policy to any one radio protocol.

This is an implementation choice for the gateway core, not a decision that every future UI or service must use Python.

## Domain boundary

The gateway uses two different models for two different lifecycle stages:

- InboundMessage represents what a native adapter actually received. It contains source protocol, raw payload, content type, receive time, optional native timestamp, and optional native sender/channel/message identifiers. It has no destination.
- MessageEnvelope represents a message after the gateway has assigned a destination and gateway-level message ID. Routing policy evaluates this envelope before dispatch.

This separation prevents an adapter from inventing routing intent and prevents missing native metadata from being replaced with fabricated identifiers.

## Implemented

- Protocol-neutral inbound event model.
- Outbound message envelope with explicit source and destination networks.
- Explicit encryption visibility context; unknown is not treated as readable.
- Delivery states that distinguish transport acceptance from protocol confirmation.
- Allow-listed route policy.
- Optional per-destination payload limits.
- Expiry checks.
- Gateway-path loop prevention.
- In-memory message-ID deduplication with bounded retention.
- Async protocol adapter contract.
- Standard-library unit tests and hosted GitHub Actions CI.

## Safety invariants

1. No cross-network route is enabled unless explicitly allow-listed.
2. Unknown encryption visibility fails closed by default.
3. Same-network forwarding is disabled in the initial core.
4. A gateway already present in the message path cannot process the message again.
5. Expired messages are rejected before dispatch.
6. A transport/API acceptance is not reported as protocol-level delivery confirmation.
7. No native identity is silently merged with another protocol's identity.
8. Missing source metadata remains missing; the adapter does not manufacture a native ID or sender.

## Deliberate non-claims

This list describes the first core milestone. See [STATUS](../STATUS.md) for the
current state.

- No real MeshCore, Meshtastic, or Reticulum adapter is implemented yet.
- No physical radio connection has been tested.
- No durable queue or multi-process deduplication exists yet.
- No message translation or identity mapping is implemented.
- No end-to-end encryption guarantee is made across protocol boundaries.

## Next engineering gates

1. Validate exact adapter APIs, supported package versions, and license compatibility.
2. Implement a fake-tested MeshCore adapter with explicit contact/channel destination formats.
3. Map native send results and acknowledgements only to observable delivery states.
4. Add a durable queue with restart recovery and expiry.
5. Add adapter contract tests using fakes.
6. Add physical hardware test evidence before calling any integration production-ready.
