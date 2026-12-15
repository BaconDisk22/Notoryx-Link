# MeshCore Companion Adapter

## Scope

The first concrete adapter targets a MeshCore companion radio over USB serial.
It uses the official Python package as an optional dependency so importing the
protocol-neutral NOTORYX LINK core does not require radio libraries.

## Native API mapping

The adapter uses the documented MeshCore Python API:

- Serial connection through MeshCore.create_serial(port, baudrate).
- Direct-message receive through CONTACT_MSG_RECV.
- Channel-message receive through CHANNEL_MSG_RECV.
- Automatic pending-message fetching through start_auto_message_fetching().
- Direct send through commands.send_msg(destination, text).
- Channel send through commands.send_chan_msg(channel_index, text).

The official package documents contact sender prefixes and channel indexes in
receive event payloads. It does not document a stable source message ID in
those receive payload examples, so NOTORYX LINK leaves source_message_id unset.

## Destination encoding

The generic MessageEnvelope destination_address is interpreted explicitly:

- contact:<hex-public-key>
- channel:<non-negative-index>

No implicit contact lookup, channel selection, or broadcast destination is
performed. Invalid destination formats are rejected.

## Payload and delivery semantics

This initial adapter accepts UTF-8 text only. It does not claim a native
maximum payload size because a verified universal ceiling is not established
by this adapter.

A successful native send command is reported as TRANSPORT_ACCEPTED. The
library exposes expected ACK data and an ACK event/wait API for direct messages,
but this first adapter does not yet correlate those ACKs to individual
NOTORYX LINK message IDs. Therefore it never reports PROTOCOL_CONFIRMED.

MeshCoreAckAdapter extends this adapter. It matches the expected ACK code for
each direct message and reports PROTOCOL_CONFIRMED only when that ACK arrives.

## Lifecycle

connect() opens the serial companion, subscribes to direct and channel events,
and starts automatic message fetching. close() unsubscribes, stops automatic
fetching, and disconnects the client.

## Validation boundary

Unit tests inject a fake client and cover receive mapping, direct/channel send,
invalid destinations, invalid UTF-8, expiry, command errors, and cleanup.
They do not prove compatibility with physical radios, specific firmware
releases, USB drivers, or radio-network delivery. Those require a separate
hardware test record including device model, firmware, host OS, serial path,
library version, and observed results.

## Upstream references

- Official library: https://github.com/meshcore-dev/meshcore_py
- Package release and license: https://pypi.org/project/meshcore/
