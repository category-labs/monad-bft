# monad-wireauth

authenticated udp protocol implementation with dos protection and session management.

## Components

### Protocol

core protocol implementation including:
- cryptographic primitives and key exchange
- message formats (handshake, data, cookie)
- handshake state machine

### Session

session management layer:
- initiator and responder state machines
- transport state with replay protection
- automatic session timeout and rekeying

### API

high-level api with dos protection:

the filter applies transport and pending session caps, then decides between validating a handshake and answering with a cookie reply, following WireGuard:

| condition | action |
|-----------|--------|
| transport sessions >= `total_transport_sessions` | drop request |
| new handshake initiation and pending accepted sessions >= `max_pending_accepted_sessions` | drop request |
| cookie valid and last verified request from the same ip is within `ip_rate_limit_window` | drop request |
| cookie valid | validate |
| cookie invalid and the handshake worker is under load | send cookie reply |
| cookie invalid | validate |

defaults: `total_transport_sessions`=40,000, `max_pending_accepted_sessions`=20,000, `max_pending_initiated_sessions`=1,000, `max_established_peers_per_ip`=8, `session_timeout`=10s (plus jitter), `ip_rate_limit_window`=10s, `ip_history_capacity`=1,000,000, `connect_rate_limit`=300/sec

### Handshake worker

Handshake cryptography for received packets runs on a `HandshakeWorker`, off the thread that owns the `API`. The worker starts one tokio runtime with a configurable number of threads and one task per thread. Each task owns a cookie queue and a regular queue and always serves the cookie queue first. The owner checks MAC1, the cookie and the filter, then sends the packet to the next task in round-robin order, using a shared atomic counter and skipping tasks whose queue is full. When every queue is full, the packet is dropped. The owner keeps all session state: the worker validates initiations and prepares responses without a session index, and the owner checks the timestamp, allocates the index, finishes the MACs and installs the session. `API::ready()` applies worker results and ticks deadlines; callers await it and then send `next_packet()`. `API::new` uses an inline worker that processes handshakes on the calling thread and is never under load.

The worker is under load when its regular queues together are at least half full. Under load, a handshake without a valid cookie gets a cookie reply instead of being queued, so further work requires a cookie, and cookie-valid handshakes are limited to one per source IP per `ip_rate_limit_window`. Responses to our own initiations skip this decision for their first attempt.

One worker thread handles about 6,200 responder handshakes per second (AMD EPYC 4584PX): each costs four secp256k1 ECDH operations (33 µs each) and one key generation (16 µs). Throughput scales linearly with threads. The owner spends about 2.5-6.5 µs per handshake, mostly on thread wake-ups.

The number of source IPs an attacker needs to keep the worker saturated is set by the per-IP window. One IP without cookies can fill half of the regular queues, which only switches the node to requiring cookies. After that each IP is admitted once per `ip_rate_limit_window`, so saturating the worker takes about

    IPs = workers × 6,200 × ip_rate_limit_window (seconds)

which is about 62,000 IPs per worker at the default 10 s window. A longer window or more workers raises the number linearly; a shorter window lowers it, at the cost of slower retries for honest peers behind one IP.

the `total_transport_sessions` limit only counts established transport sessions. the filter drops new handshakes at this threshold, and promotion checks it again so already-pending handshakes cannot exceed it. accepted and initiated pending handshakes have separate admission budgets, so an incoming flood cannot consume the slots reserved for outgoing connections. Responses may complete existing pending sessions even when either budget is full, subject to the other filters. session indices are random, and a response must match a pending outgoing handshake by index and source address. the first matching response for a handshake skips the filter; if it fails validation, later responses for that handshake go through the filter. the per-IP cap counts distinct authenticated public keys when a handshake becomes established. Rekeys and opposite-direction sessions for the same key share one allowance; it is released only after the last established session for that key and IP is removed.

Allowing an existing identity through at capacity does not admit another peer. The
session table is keyed by public key across all sockets and retains only the current
and previous transport for each role (initiator and responder). Promoting a third
session in one role evicts that role's oldest session immediately; this bound does
not depend on timeout cleanup. Repeated handshakes or UDP port changes therefore
cannot grow one key beyond four established sessions. With eight peer identities
per IP, the bound is 8 × 2 roles × 2 sessions = 32 established sessions. A ninth
identity is rejected after authentication. Pending sessions remain subject to their
separate accepted and initiated admission budgets.

The accepted budget applies to new incoming initiations; the initiated budget applies to explicit connect calls. Timer-driven retries and rekeys still bypass the initiated budget (see the TODO in `API::tick`).

Admission failure at the responder occurs after the first authenticated packet. The initiator may already consider the session established and learns about rejection only through timeout. Peer-limit rejection has a dedicated metric and is not counted as a decryption or session-index exhaustion failure.

these defaults are per instance. we expect to run more than one wireauth instance, so the per-instance handshake and session limits are intentionally lower and aggregate capacity should come from running multiple instances.

## Benchmarks

CPU: 12th Gen Intel(R) Core(TM) i9-12900KF

RUSTFLAGS: `-C target-cpu=haswell -C opt-level=3`

```
session_send_init       time:   [59.961 µs 60.097 µs 60.233 µs]
session_handle_init     time:   [112.87 µs 113.41 µs 114.09 µs]
session_handle_response time:   [51.680 µs 51.910 µs 52.178 µs]
session_encrypt         time:   [115.84 ns 116.07 ns 116.28 ns]
session_decrypt         time:   [166.11 ns 168.75 ns 171.20 ns]
```

## Metrics

### state gauges

| metric | description |
|--------|-------------|
| `monad.wireauth.state.initiating_sessions` | sessions waiting for handshake response |
| `monad.wireauth.state.responding_sessions` | sessions that received init and waiting for the first transport message |
| `monad.wireauth.state.transport_sessions` | fully established sessions ready for data transmission |
| `monad.wireauth.state.total_sessions` | sum of all session states (initiating + responding + transport) |
| `monad.wireauth.state.allocated_indices` | unique 32-bit identifiers assigned to active sessions |
| `monad.wireauth.state.sessions_by_public_key` | lookup table mapping peer public keys to sessions |
| `monad.wireauth.state.sessions_by_socket` | lookup table mapping socket addresses to sessions |
| `monad.wireauth.state.timers_size` | pending timer events (keepalive, rekey, timeout) |
| `monad.wireauth.state.packet_queue_size` | outbound packets waiting to be sent |
| `monad.wireauth.state.initiated_session_by_peer_size` | tracks one initiating session per peer to prevent duplicates |
| `monad.wireauth.state.accepted_sessions_by_peer_size` | tracks accepted sessions per peer for limiting |
| `monad.wireauth.state.ip_session_counts_size` | tracks session count per ip |

### state counters

| metric | description |
|--------|-------------|
| `monad.wireauth.state.session_index_allocated` | lifetime allocations of session indices |
| `monad.wireauth.state.session_established_initiator` | successful handshakes where we initiated |
| `monad.wireauth.state.session_established_responder` | successful handshakes where we responded |
| `monad.wireauth.state.session_terminated` | sessions closed due to timeout or max duration |

### dos filter

| metric | description |
|--------|-------------|
| `monad.wireauth.filter.ip_request_history_size` | lru cache tracking recent verified handshake requests per ip |
| `monad.wireauth.filter.pass` | handshake requests that passed all filters |
| `monad.wireauth.filter.send_cookie` | cookie challenges sent because the handshake worker is under load |
| `monad.wireauth.filter.drop` | handshake requests rejected due to rate limits |
| `monad.wireauth.rate_limit.connect` | outbound connect attempts rejected due to rate limits |
| `monad.wireauth.filter.pending_accepted_session_limit` | incoming initiations rejected because the accepted pending pool is full |
| `monad.wireauth.error.pending_initiated_session_limit` | explicit connect attempts rejected because the initiated pending pool is full |
| `monad.wireauth.error.transport_session_limit` | authenticated promotions rejected because the transport session limit is full |
| `monad.wireauth.error.established_peer_limit` | authenticated promotions rejected because the IP's peer allowance is full |

### api operations

| metric | description |
|--------|-------------|
| `monad.wireauth.api.connect` | new outbound connection attempts |
| `monad.wireauth.api.decrypt` | inbound data packets decrypted |
| `monad.wireauth.api.encrypt_by_public_key` | outbound packets encrypted using peer public key lookup |
| `monad.wireauth.api.encrypt_by_socket` | outbound packets encrypted using socket address lookup |
| `monad.wireauth.api.disconnect` | explicit session termination requests |
| `monad.wireauth.api.dispatch_control` | control messages processed (handshake, cookie, keepalive) |
| `monad.wireauth.api.next_packet` | outbound packet dequeues |
| `monad.wireauth.api.tick` | timer processing cycles |

### message dispatch

| metric | description |
|--------|-------------|
| `monad.wireauth.dispatch.handshake_initiation` | first message of handshake sent/received |
| `monad.wireauth.dispatch.handshake_response` | second message of handshake sent/received |
| `monad.wireauth.dispatch.cookie_reply` | cookie challenges sent in response to handshake init |
| `monad.wireauth.dispatch.keepalive` | empty data packets sent to maintain session liveness |

### error counters

| metric | description |
|--------|-------------|
| `monad.wireauth.error.connect` | failed connection attempts (no memory, duplicate, etc) |
| `monad.wireauth.error.decrypt` | total decryption failures (includes all decrypt error subtypes) |
| `monad.wireauth.error.decrypt.nonce_outside_window` | packet counter outside replay window (too old) |
| `monad.wireauth.error.decrypt.nonce_duplicate` | duplicate packet counter detected (replay attack) |
| `monad.wireauth.error.decrypt.mac` | chacha20poly1305 mac authentication tag verification failed |
| `monad.wireauth.error.encrypt_by_public_key` | encryption failures when looking up by public key |
| `monad.wireauth.error.encrypt_by_socket` | encryption failures when looking up by socket address |
| `monad.wireauth.error.dispatch_control` | control message processing failures |
| `monad.wireauth.error.session_exhausted` | rejected due to hitting max session limit |
| `monad.wireauth.error.mac1_verification_failed` | handshake mac1 authentication failed |
| `monad.wireauth.error.timestamp_replay` | handshake timestamp older than previous attempt |
| `monad.wireauth.error.session_not_found` | operation on non-existent session |
| `monad.wireauth.error.session_index_not_found` | data packet with unknown receiver index |
| `monad.wireauth.error.handshake_init_validation` | malformed or invalid handshake initiation |
| `monad.wireauth.error.handshake_init_responder_new` | failed to create responder state machine |
| `monad.wireauth.error.cookie_reply` | cookie reply validation or generation failed |
| `monad.wireauth.error.handshake_response_validation` | malformed or invalid handshake response |

### enqueued messages

| metric | description |
|--------|-------------|
| `monad.wireauth.enqueued.handshake_init` | handshake initiations added to outbound queue |
| `monad.wireauth.enqueued.handshake_response` | handshake responses added to outbound queue |
| `monad.wireauth.enqueued.cookie_reply` | cookie challenges added to outbound queue |
| `monad.wireauth.enqueued.keepalive` | keepalive packets added to outbound queue |

### initiator buffering

| metric | description |
|--------|-------------|
| `monad.wireauth.initiator.buffered_messages` | messages buffered in initiator sessions during handshake |
| `monad.wireauth.initiator.messages_sent_from_buffer` | buffered messages sent after session established |

## Configuration

| parameter | type | default | description |
|-----------|------|---------|-------------|
| `session_timeout` | Duration | 10s | idle time before session expires (reset on any packet exchange) |
| `session_timeout_jitter` | Duration | 1s | randomization to prevent thundering herd on timeout |
| `keepalive_interval` | Duration | 3s | send empty packet after this idle time to maintain session |
| `keepalive_jitter` | Duration | 300ms | randomization to spread keepalive traffic |
| `rekey_interval` | Duration | 6h | time before initiating new handshake to rotate keys |
| `rekey_jitter` | Duration | 60s | randomization to avoid synchronized rekey storms |
| `max_session_duration` | Duration | 6h5m | absolute session lifetime regardless of activity (forces rekey) |
| `connect_rate_limit` | u64 | 300 | max outbound connect attempts per second (dos protection) |
| `connect_rate_reset_interval` | Duration | 1s | window for outbound connect rate limiting |
| `cookie_refresh_duration` | Duration | 120s | cookie validity period (responder rotates cookie key) |
| `ip_rate_limit_window` | Duration | 10s | time window for counting verified handshake requests per ip |
| `ip_history_capacity` | usize | 1000000 | lru cache size for tracking recent verified handshake requests per ip |
| `total_transport_sessions` | usize | 40000 | maximum established transport sessions; also drop handshakes at this threshold |
| `max_pending_accepted_sessions` | usize | 20000 | max accepted handshakes waiting for the first authenticated packet |
| `max_pending_initiated_sessions` | usize | 1000 | admission limit for initiated handshakes; retries and rekeys currently bypass it |
| `max_established_peers_per_ip` | usize | 8 | limit distinct established peer public keys from a single ip |
| `psk` | [u8; 32] | zeros | optional pre-shared key mixed into handshake for additional auth |
| `max_buffered_bytes_per_session` | usize | 2097152 | max bytes of buffered messages per initiated session (2 MiB) |
| `gc_idle_timeout` | Duration | 120s | idle time without useful data before session is garbage collected (keepalives don't reset) |
| `max_expired_timers_per_tick` | usize | 10000 | cap expired timers processed per `API::tick` |
