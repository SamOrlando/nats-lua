<!-- Copyright (c) 2023-2026 Sam Orlando. SPDX-License-Identifier: MIT -->
# nats-lua ADR compliance

Source: [nats-io/nats-architecture-and-design](https://github.com/nats-io/nats-architecture-and-design)
commit `72f1d6b` (2026-11-26), reviewed 2026-12-08. The index has 57 ADRs,
numbered 1–63. These numbers were never published: 16, 23, 24, 25, 27, 29, 45, 46.

Included below: client-relevant ADRs with status Approved, Implemented, or
Partially Implemented. ADR-42, ADR-49, and ADR-51 are not tagged `client` in
the upstream index; each still has a client surface, so they stay in the table.
ADR-44 was left out of the 2026-11-18 review as server-only. That commit adds
a client rule for the server version, so it is included now.

Legend: ✅ done, ◐ partial, ❌ missing, n/a = nothing for a client to do.
The 0.3.0+ column also applies to 0.3.1 and 0.4.x (0.4.0 changed KV write return values; 0.4.6 runs that work on the connection owner — see the README).

| ADR | Title | Status | 0.2.0 | 0.3.0+ | Notes |
|---|---|---|---|---|---|
| 1 | JetStream JSON API Design | Implemented | ✅ | ✅ | API paging now aggregated (stream/consumer lists, names) |
| 2 | NATS Typed Messages | Implemented | ◐ | ◐ | JSON encoded client; header/status constants. No JSON Schema checks and no typed advisory or API objects. The ADR says client validation is useful and not required |
| 4 | NATS Message Headers | Implemented | ✅ | ✅ | + `nats.headers` / `nats.status` constants |
| 5 | Lame Duck Notification | Partially Impl. | ✅ | ✅ | callback, no automatic migration |
| 6 | Naming Rules | Approved | ✅ | ✅ | |
| 7 | NATS Server Error Codes | Partially Impl. | ✅ | ✅ | `msg.data.error.err_code` |
| 8 | JetStream Key-Value Stores | Implemented | ◐ | ✅ | watch options, keys, history, purge_deletes, create over delete marker, mirrors/sources, bind to mirrors |
| 9 | Consumer Idle Heartbeats | Approved | ◐ (fetch only) | ✅ | push FC replies and missed-heartbeat detection run on the connection owner (`step` / `wait`) |
| 10 | JetStream Extended Purge | Implemented | ✅ | ✅ | |
| 11 | Hostname resolution | Approved | ❌ | ✅ | resolve all addresses, shuffle, IPv6 |
| 13 | Pull Subscribe internals | Partially Impl. | ✅ | ✅ | + 423 handling |
| 14 | JWT library free user generation | Approved | ❌ | ✅ | `nats-nkeys.issue_user_jwt`, verified by nats-server in operator mode. `decode_jwt` does not check the signature |
| 17 | Ordered Consumer | Implemented | ❌ | ✅ | pull (fetch/next/consume/messages) and push |
| 19 | API prefixes / domains | Partially Impl. | ◐ | ✅ | `api_prefix`/`domain` options |
| 20 | Object Stores | Implemented | ✅ | ✅ | + non-blocking watcher |
| 21 | Configuration Contexts | Partially Impl. | ❌ | ✅ | `nats.load_context`, `connect_context` (no nsc lookup) |
| 22 | Publish retries on no responders | Partially Impl. | ✅ | ✅ | |
| 31 | Direct Get | Implemented | ◐ | ✅ | batch, multi_last, up_to_seq/time, EOB |
| 32 | Service API | Implemented | ❌ | ✅ | `nats-micro`, discovered by `nats micro` and nats.go |
| 33 | Metadata for Stream and Consumer | Approved | ✅ | ✅ | |
| 34 | Consumers Multiple Filters | Approved | ✅ | ✅ | `filter_subjects` |
| 35 | Filestore Compression | Implemented | ✅ | ✅ | config passthrough; KV uses s2 when asked |
| 36 | Subject Mapping Transforms | Implemented | ✅ | ✅ | config passthrough; KV sources use transforms |
| 37 | JetStream Simplification | Approved | ❌ | ✅ | consume/messages, thresholds, stop/drain; context is the client itself. Ack subjects parse `$JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>` (text moved here from deprecated ADR-15 on 2026-11-24) |
| 40 | NATS Connection | Implemented | ◐ | ✅ | non-blocking reconnect with buffer; WebSocket transport. ADR-40 still has no WebSocket section |
| 42 | Pull Consumer Priority Groups | Approved | ❌ | ✅ | pause/resume, pinned client, overflow, unpin. Upstream tags this server-only; the pull protocol is client work |
| 43 | Per-Message TTL | Implemented | ❌ | ✅ | `ttl` option on publish |
| 44 | Versioning for JetStream Assets | Implemented | ✅ | ✅ | JetStream calls do not branch on `INFO.version`, `_nats.ver`, or `varz`. The version string is kept on `server_information`. No public version-comparison helper. API-level gating is the ADR-48 gap below |
| 47 | Request Many | Partially Impl. | ◐ | ✅ | `request_many` |
| 48 | KV TTL / limit markers | Implemented | ❌ | ◐ | `limit_marker_ttl`, per-key TTL on create/purge. The ADR says to read `$JS.API.INFO` and require API level 1 before setting the marker TTL. The KV create sends `allow_msg_ttl` and `subject_delete_marker_ttl` with no level check. `Nats-Required-Api-Level` is only an optional `js_publish` header |
| 49 | Distributed Counter CRDT | Approved | ❌ | ✅ | `js_counter_add`, `counter_get` |
| 50 | Batch Publishing | Approved | ❌ | ◐ | `js_publish_batch` does atomic batches (`Nats-Batch-Id`, `Nats-Batch-Sequence`, `Nats-Batch-Commit`, optional `ack_every`). Fast-ingest (`$FI` reply subject, `BatchFlowAck` / `BatchFlowGap`) is not implemented |
| 51 | Message Scheduler | Approved | ❌ | ◐ | `js_publish` sets `Nats-Schedule` and `Nats-Schedule-Target`. `Nats-Schedule-Source`, `Nats-Schedule-TTL`, `Nats-Schedule-Time-Zone`, and `Nats-Schedule-Rollup` go through the raw `header` table. No stop or purge helper (`Nats-Schedule-Next: purge` with `Nats-Scheduler`, or delete/purge of the schedule message). `allow_msg_schedules` is config passthrough |
| 60 | Reliable sourcing on WQ/Interest | Implemented | ❌ | ◐ | Ordinary consumers accept a non-monotonic consumer delivery sequence. Ordered consumers recreate on that gap, which covers a server-side reset. No `CONSUMER.RESET` method; `nats.jetstream.api` can send `$JS.API.CONSUMER.RESET.<stream>.<consumer>`. Stream config is passthrough |
| 63 | Stream Backup and Restore V2 | Implemented | ❌ | ❌ | No snapshot or restore client. V2 (server 2.15) is an opaque archive on the existing chunked, flow-controlled API. The client must keep the stream config from the snapshot response and send it on restore. Restore creates a new stream |

## Proposed

Not required while the status stays Proposed. Listed because each one is tagged `client` or was filled in after the 2026-11-18 review.

| ADR | Title | Status | 0.3.0+ | Notes |
|---|---|---|---|---|
| 53 | Feature flags | Proposed | n/a | Server-only. The 2026-11-24 edit filled in 2.14 and 2.15 flags. No client API |
| 54 | KV Codecs | Proposed | ❌ | Key and value codecs around get, put, watch, and history. Buckets store raw bytes |
| 57 | KV Subject Transforms | Proposed | ✅ | Already implemented on KV create: mirror names gain the `KV_` prefix, `mirror_direct` is set, and a source without custom transforms maps `$KV.<source>.>` onto `$KV.<bucket>.>`. Custom `subject_transforms` are kept as given |
| 58 | KV roadmap | Proposed | ❌ | Read-only KV handle, and mirror/aggregate topology helpers (nearest replica, writes forwarded to the origin). Bucket create already accepts `mirror` and `sources` |

## Server-only and deprecated

No client work. Server-only: 3, 12, 26, 28, 30, 38, 39, 41, 55, 56, 59, 61, 62.
Deprecated: 15, 18, 52.

ADR-41 (message path tracing) is server-tagged. A publish can set `Nats-Trace-Dest`, `Nats-Trace-Only`, or `traceparent`. There is no trace helper.

## Since 2026-11-18

Upstream commits through `72f1d6b` did not add an ADR number. The client-facing edit is ADR-44. Other edits were ADR-15's ack-subject text moving into ADR-37, ADR-26 callout examples, an ADR-32 link to ADR-6, and the ADR-53 flag table.

## Remaining work

- ADR-48: read `$JS.API.INFO` before setting a limit-marker TTL, and skip it when the API level is below 1.
- ADR-50: fast-ingest batch publishing (wildcard inbox, `$FI` reply subject, server flow control).
- ADR-51: first-class schedule source, TTL, time zone, and rollup options, and a way to stop a schedule.
- ADR-60: a `CONSUMER.RESET` helper. Gap handling for ordered consumers is already in place.
- ADR-63: snapshot and restore. Keep the stream config from the snapshot response; treat the V2 archive as opaque bytes.
- ADR-2: JSON Schema checks for JetStream and advisory messages. The ADR does not require this.
- ADR-54 and ADR-58, if those proposals are accepted. ADR-57 is already implemented.
- The library starts no OS thread. Push flow control, heartbeats and watchers run on the connection owner (`nc:step` / `nc:wait`, or `nc:start` when the host supplies `runtime.spawn`).

WebSocket permessage-deflate is not in any ADR. ADR-40 still says the WebSocket section is to be written. `ws://` and `wss://` work without compression.
