# NOTORYX LINK — Protocol Interoperability Matrix

**Status:** Initial research matrix. Needs validation means no compatibility claim is made.

| Area | MeshCore | Meshtastic | Reticulum / LXMF | Research requirement |
|---|---|---|---|---|
| Native identity | MeshCore identity model | Node identity and channel model | RNS identities and destinations | Never merge identities implicitly |
| Device integration | Companion Radio Protocol | Official device API/protobuf; MQTT option | RNS interfaces; RNode and other supported interfaces | Verify exact API and version |
| Messaging | Native message/channel semantics | Text, packet, and channel semantics | LXMF direct and propagated messages | Define conversion and unsupported fields |
| Sender attribution | Depends on message type and channel mode | Depends on packet type and metadata | LXMF destination/identity semantics | Preserve only verified metadata |
| Store and forward | Validate firmware/network behavior | Validate supported routing behavior | LXMF propagation support | Define queue ownership and expiry |
| Delivery acknowledgement | Validate protocol-specific status | Distinguish broker publish from radio delivery | Distinguish path state from LXMF delivery state | Never report queued/published as delivered |
| Encryption | Protocol and channel-specific | Channel encryption and MQTT configuration | RNS/LXMF cryptographic mechanisms | Disclose gateway plaintext boundary |
| Transport | Companion device; serial/TCP/BLE support varies | Device APIs and MQTT | RNS interfaces including RNode | Record tested transport/version pairs |
| Payload limits | Firmware and message-type dependent | Packet and channel dependent | LXMF fields and transport dependent | Enforce destination budgets |
| Loop protection | Must account for native IDs and modes | Must account for packet IDs and MQTT echo | Must account for LXMF identity/hash and propagation | Prefer stable IDs and gateway path |

## Proposed normalized message envelope
Evaluate these fields:
- message_id: stable gateway identifier where the source has none.
- origin_network: source protocol.
- origin_message_id: native source ID when available.
- origin_sender and origin_destination: native identifiers when available and safe.
- created_at: source timestamp with documented units and trust level.
- expires_at or ttl: explicit expiry.
- gateway_path: bounded trace of gateways already handling the message.
- content_type and payload: normalized content plus preserved native metadata.
- security_context: signature, encryption, and verification state without inventing end-to-end guarantees.
- transformations: truncation, transcoding, attachment removal, or metadata loss.

This is a research proposal, not a finalized wire format.

## Delivery state vocabulary
Do not collapse these into one delivered flag:
1. Received from source adapter.
2. Accepted by gateway policy.
3. Persisted to queue.
4. Dispatched to destination adapter.
5. Accepted by destination transport/API.
6. Confirmed by destination protocol, if observable.
7. Expired, rejected, or failed.

Each adapter must document which states it can observe.

## Minimum test cases
- Text in each supported direction and reverse replies.
- Duplicate source message and repeated text with a different source ID.
- Gateway restart while messages are queued.
- Destination offline and later restored.
- Expiration while offline.
- Oversized payload and unsupported attachment.
- Unknown sender or missing source identity.
- Multi-gateway path and loop attempt.
- MQTT broker accepts publish but radio never transmits.
- Reticulum path unavailable and later discovered.
- Adapter crash and recovery.
- Malformed metadata, clock skew, and missing timestamps.

## Open questions
- Which native message IDs remain stable across reconnects?
- Which adapters can confirm radio-level delivery?
- Which MeshCore message modes expose sender identity?
- Which Meshtastic MQTT configurations expose encrypted versus decoded content?
- How should LXMF propagation and acknowledgements map to gateway delivery states?
- How should location and telemetry cross trust boundaries?
