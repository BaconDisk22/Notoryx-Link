# NOTORYX LINK — Research Plan and Decision Gates

## Objective
Determine whether NOTORYX LINK can provide a differentiated, useful, and supportable interoperability layer for MeshCore, Meshtastic, and Reticulum/LXMF.

## Phase 1 — Existing-project verification
For MeshCore, Meshtastic, and Reticulum/LXMF:
- Record current activity, release versions, license, platforms, and dependencies.
- Separate implemented features from roadmap statements.
- Identify whether integrations use stable APIs, MQTT, CLI processes, reverse engineering, or UI automation.
- Record features with documented physical-hardware tests.
- Identify supported external APIs.

**Exit condition:** evidence-backed ecosystem matrix with links to exact code, documentation, releases, and licenses.

## Phase 2 — Protocol capability validation
Test MeshCore companion device and channel modes; Meshtastic device API and MQTT modes; and Reticulum interfaces and LXMF delivery/propagation.

For each, record software and firmware versions, connection method, native message identifiers, sender attribution, payload limits, encryption and gateway visibility, queue and acknowledgement semantics, and recovery behavior.

**Exit condition:** no critical capability assumptions remain undocumented.

## Phase 3 — Threat and privacy model
Assess compromised gateways, spoofed metadata, cross-network identity correlation, replay and loop amplification, queue exhaustion, key exposure, sensitive location leakage, and false claims about encryption or delivery.

**Exit condition:** written threat model, trust boundaries, retention policy, and operator-visible privacy disclosures.

## Phase 4 — Physical test lab
Proposed lab:
- One MeshCore companion radio.
- One Meshtastic device.
- One Reticulum/RNode-capable endpoint.
- One gateway computer.
- Optional second gateway for multi-hop and loop tests.

Select actual hardware only after checking chipset, firmware, interfaces, region, and availability.

Capture versions, connection logs, message IDs, gateway traces, latency, queue duration, delivery states, payload transformations, resource use, restart behavior, and reproducible failures.

**Exit condition:** repeatable tests with real devices and documented limitations.

## Phase 5 — Build-versus-integrate decision
Choose one:
1. Integrate an existing gateway if it already provides the required adapters and reliability.
2. Contribute upstream if a narrow defect or missing feature is identified.
3. Build NOTORYX LINK only if a concrete unmet requirement justifies a separate implementation.

**Exit condition:** architecture decision record with evidence, licensing review, maintenance cost, and differentiated requirements.

## Decision criteria
Score candidate approaches from 1–5 on hardware compatibility, delivery correctness, security/privacy, resilience, maintainability, license compatibility, deployment simplicity, community usefulness, and distinctive NOTORYX value.

## Release repository policy
The source repository is canonical for code, issues, tests, documentation, and CI. A separate releases repository should hold versioned release artifacts, checksums, and release notes after there is a buildable product. Do not publish empty or misleading release artifacts during research.
