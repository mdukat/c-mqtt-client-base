# AGENTS.md — maintenance guide for AI agents

This file is for agents modifying or reviewing **c-mqtt-client-base**
(`github.com/mdukat/c-mqtt-client-base`). Read it before changing code.

## What this project is

A single-header C99 MQTT 3.1.1 **client** for plain TCP. It implements the
OASIS MQTT 3.1.1 standard (29 October 2014):

<https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html>

TLS and WebSocket transport are out of scope. The only platform dependencies
are POSIX sockets, `poll()`, `getaddrinfo()` and `pthreads`.

The project was fully created using an AI agent (**deepseek-v4.1-flash**).
Keep that disclosure in `README.md` accurate if the project history changes.

## Repository map

| Path | Meaning |
| --- | --- |
| `mqtt.h` | Entire library: public API plus `MQTT_IMPLEMENTATION` section. |
| `examples/minimal.c` | Minimal real-world usage example. |
| `tests/test_mqtt.c` | Deterministic unit, parser, packet-byte, loopback-TCP and thread tests. |
| `tests/test_broker.c` | Live integration tests; takes `<host> <port>`. |
| `tests/run_broker_test.sh` | Builds/starts `~/go-mqtt-broker`, runs the live tests. |
| `Makefile` | Normal build, self-contained check, and live-broker check. |
| `README.md` | User documentation and release status. |
| `LICENSE` | MIT license, owner Mateusz Dukat. |
| `.gitignore` | Must keep the spec HTML, build outputs and test artifacts out of git. |

The MQTT specification HTML is **not vendored**. A local
`mqtt-v3.1.1-os.html` is explicitly ignored. Cite the OASIS URL or section
numbers instead of adding a copy.

## Non-negotiable ground rules

- Keep `mqtt.h` as a **single header**. Do not split the implementation into
  another `.c` file.
- Use C99 and POSIX APIs only. No third-party libraries.
- Do not add TLS, WebSocket, broker/server functionality, or dependencies on
  a specific event loop.
- Preserve the MIT license and `SPDX-License-Identifier: MIT` lines.
- Do not remove or weaken tests to make a change pass.
- Update `README.md`, this file, and test counts when behavior or test volume
  changes.
- Every public `mqtt_client_*` operation must remain thread safe.
- Protocol violations must close the network connection and set
  `last_error`; do not silently accept malformed packets.
- Build with strict warnings and run the sanitizers before declaring success.

## Build and test

```sh
make clean
make                 # ./minimal and ./tests/test_mqtt
make check           # 709 self-contained checks
make check-broker    # 122 live checks against ~/go-mqtt-broker
```

The live broker repository defaults to `$HOME/go-mqtt-broker`; override it.
Go and Python 3 are required (`run_broker_test.sh` uses Python only to select
a free loopback port):

```sh
GO_MQTT_BROKER=/path/to/go-mqtt-broker make check-broker
```

The live binary can target any compatible MQTT 3.1.1 broker:

```sh
make tests/test_broker
./tests/test_broker 127.0.0.1 1883
```

Strict build:

```sh
cc -std=c99 -Wall -Wextra -Wpedantic -Werror -pthread -I. \
   tests/test_mqtt.c -o /tmp/test_mqtt_strict
cc -std=c99 -Wall -Wextra -Wpedantic -Werror -pthread -I. \
   examples/minimal.c -o /tmp/minimal_strict
```

Sanitizers:

```sh
# Self-contained suite
cc -std=c99 -Wall -Wextra -Wpedantic -pthread \
   -fsanitize=address,undefined -fno-omit-frame-pointer -O1 -g -I. \
   tests/test_mqtt.c -o /tmp/test_mqtt_asan
/tmp/test_mqtt_asan

# Live suite
cc -std=c99 -Wall -Wextra -Wpedantic -pthread \
   -fsanitize=address,undefined -fno-omit-frame-pointer -O1 -g -I. \
   tests/test_broker.c -o /tmp/test_broker_asan
./tests/run_broker_test.sh /tmp/test_broker_asan

# Same pattern with -fsanitize=thread for TSan
```

Valgrind:

```sh
make test
valgrind --leak-check=full --show-leak-kinds=all \
         --errors-for-leak-kinds=all --error-exitcode=99 \
         ./tests/test_mqtt
```

Broker-side reference tests:

```sh
(cd "$HOME/go-mqtt-broker" && go test ./...)
(cd "$HOME/go-mqtt-broker" && go test -race ./...)
```

The script uses `sh -n`-clean POSIX shell. Keep it that way (BusyBox `sh` may
be the test environment).

## Architecture of `mqtt.h`

Order inside the file:

1. **Public API** (before `#ifdef MQTT_IMPLEMENTATION`): constants, enums,
   `mqtt_buf`, packet structs/views, builder/parser declarations, client
   struct, callbacks, network API.
2. **Implementation** (`#ifdef MQTT_IMPLEMENTATION`, guarded once):
   utilities and locking, buffer helpers, Remaining Length, UTF-8 and topic
   validation, fixed-header validation/parser, packet builders, packet
   decoders, Packet Identifier bitmap, pending-message/inbound-QoS-2 queues,
   socket helpers, handshake, incoming packet dispatch, keep alive, public
   locking wrappers.

Naming conventions:

- Public functions: `mqtt_*`.
- File-local functions and types: `mqtt__*`.
- Public client operations are thin locking wrappers around
  `mqtt__*_locked()` functions.
- `static` helpers are private to the implementation; tests deliberately
  include `MQTT_IMPLEMENTATION` in one translation unit, so they can use
  `mqtt__now_ms()`.

Key state in `mqtt_client`:

- `fd`, `connected`, `clean_session`, `keep_alive`.
- `rx`, `rx_len`, `rx_cap`: incoming byte stream reassembly.
- `packet_id_used[8192]`: 65,536-bit bitmap; Packet Identifier 0 is reserved.
- `pending_head` / `pending_tail`: outgoing QoS 1/2 messages awaiting
  acknowledgement; `kind == 0` means PUBLISH outstanding, `kind == 1` means
  PUBREL outstanding.
- `in_qos2`: inbound QoS 2 Packet Identifiers between PUBLISH and PUBREL.
- `last_tx_ms`, `last_rx_ms`, `ping_sent_ms`, `ping_outstanding`.
- `last_error`, `connect_return_code`.
- `connection_generation`: detects reconnect while a poller was waiting.
- `lock`, `lock_initialized`.

## Threading invariants

- All public `mqtt_client_*` functions lock the recursive client mutex,
  except `mqtt_client_init()` which initializes it.
- `mqtt__*_locked()` functions assume the lock is already held.
- Callbacks run while the lock is held. The mutex is recursive, so callbacks
  may call back into the same client (for example publish from `on_message`).
- `mqtt_client_poll()` releases the lock only around `poll()` and reacquires
  before touching state. Do not remove the generation/fd/connected checks
  after reacquiring.
- `mqtt_client_disconnect()` and `mqtt__close_fd()` call `shutdown()` before
  `close()` so a blocked poller wakes up.
- `mqtt_client_destroy()` must be exclusive and must not be called from a
  callback.
- Never call a public `mqtt_client_*` function from an internal
  `_locked()` function; use the internal function or document a recursive
  call. Recursion is allowed but increases lock depth.
- Protect every new state field with the existing mutex. Do not introduce a
  second lock unless you can prove lock ordering and wake-up behavior.

## Memory ownership and lifetimes

- `mqtt_buf` owns its `data`; call `mqtt_buf_free()`.
- `mqtt_packet_parse()` returns `body` pointing into the caller's input.
- `mqtt_packet_decode_*()` output views point into the parsed packet.
- `mqtt_message`, SUBACK code arrays and subscription views passed to
  callbacks point into the receive buffer and are valid **only during the
  callback**. Copy data the application needs.
- Pending outgoing QoS 1/2 messages copy topic and payload into their own
  allocation. Free them on acknowledgement, clean-session reset, disconnect
  with clean session, or destroy.
- Packet builders reset the destination buffer. To concatenate packets,
  build them into separate `mqtt_buf` objects and append/send the pieces;
  calling two builders on the same buffer keeps only the last packet.
- `mqtt_client_init()` requires a matching `mqtt_client_destroy()` before
  re-initialization.

## Protocol invariants and pitfalls

- Fixed-header flags are type-specific. Use `mqtt__flags_valid()`; PUBLISH
  QoS 3 and DUP=1 with QoS 0 are invalid.
- Remaining Length is variable-length, least-significant group first, at
  most four bytes and at most 268,435,455. Never use a fixed-size assumption.
- UTF-8 strings reject U+0000, malformed/overlong sequences, surrogates and
  code points above U+10FFFF; BOM U+FEFF is valid and must not be stripped.
- Topic Names must be non-empty, wildcard-free and valid UTF-8. Topic Filters
  must be non-empty and obey `+`/`#` placement and `$` rules.
- Packet Identifiers for PUBLISH QoS>0, SUBSCRIBE and UNSUBSCRIBE are non-zero
  and must not be reused while outstanding. Release on PUBACK/PUBCOMP/
  SUBACK/UNSUBACK.
- Acknowledgements must match the pending flow: PUBACK only for QoS 1,
  PUBREC/PUBCOMP only for QoS 2, and PUBCOMP only after PUBREL. A mismatched
  acknowledgement for a live pending flow is a protocol error; an unknown or
  late acknowledgement is ignored.
- Outgoing QoS 2: PUBLISH stays pending until PUBREC; then free message data,
  change `kind` to PUBREL, send PUBREL, and clear on PUBCOMP.
- Incoming QoS 2: deliver once, remember the ID until PUBREL, acknowledge
  duplicate PUBLISHes with PUBREC but do not deliver twice, then send
  PUBCOMP on PUBREL.
- On reconnect with CleanSession=0, resend pending PUBLISH packets with DUP=1
  and pending PUBREL packets in original list order. CleanSession=1 discards
  local state.
- Keep-alive: if no packet was sent for `keep_alive` seconds, poll sends
  PINGREQ. Missing PINGRESP for one full interval closes the connection.
- Incoming server packets not valid for a client (CONNECT, SUBSCRIBE,
  UNSUBSCRIBE, PINGREQ, DISCONNECT, a second CONNACK) are protocol errors.
- `mqtt_client_connect_fd()` takes ownership of the fd; close it on every
  failure path after ownership transfer.

## Adding or changing a feature

1. Read the relevant specification section and every `[MQTT-x.y.z-n]`
   conformance statement. Note whether it is client-mandated.
2. Decide whether it belongs in the public API, a packet builder/decoder, the
   client state machine, or only in tests.
3. Add public declarations before the implementation section. Add state
   fields to `mqtt_client` if needed and initialize/clean them in
   `mqtt_client_init()`, `mqtt_client_destroy()`, handshake and close paths.
4. Implement the encoder/decoder first and add exact-byte tests, including
   malformed/incomplete inputs.
5. Wire the feature into `mqtt__flags_valid()`, `mqtt_packet_parse()`,
   `mqtt__handle_packet()` and the client state machine as appropriate.
6. Enforce locking. Public entry points lock; internal helpers assume a lock.
7. Add unit tests to `tests/test_mqtt.c`. Add a live scenario to
   `tests/test_broker.c` if a real broker interaction is meaningful.
8. Update `README.md` feature/API/test text and this file if architecture or
   invariants changed.
9. Run strict build, `make check`, `make check-broker`, sanitizers and
   Valgrind. Never skip because the change “looks small”.

## Removing a feature

- Remove public declarations, implementations, callbacks, state fields,
  cleanup code, builders/decoders, dispatch branches and tests.
- Ensure no unused static functions or fields remain; build with `-Werror`.
- Do not remove required MQTT behavior without documenting a limitation in
  `README.md` and AGENTS.md.
- If the feature affects persisted/pending state, verify reconnect and
  destroy paths do not leak or double-free.

## Testing guidance

- `tests/test_mqtt.c` is deterministic: it creates TCP pairs, preloads broker
  responses and checks exact bytes and callbacks. Prefer this for packet and
  state-machine behavior.
- `tests/test_broker.c` uses real timing. Its helpers (`pump_until`,
  `drain_client`, unique topic prefix, 2 s socket timeouts) are part of the
  test design. Do not replace `pump_until` with a single non-blocking poll;
  real loopback delivery is asynchronous.
- Live tests must remain safe to rerun: they use a process/time-based topic
  prefix and clean up sessions.
- Test counts currently are **709** self-contained and **122** live. If you
  add/remove checks, update README. Do not change counts blindly; run tests.
- Under TSan, avoid unsynchronized test-thread result fields. Join threads
  before reading their results.
- A test failure is a code bug until proven otherwise. Do not loosen timing
  or expected bytes without understanding the protocol reason.

## Documentation rules

- Keep the first README paragraph accurate: client only, plain TCP,
  thread-safe, single header.
- Keep the specification URL and the “not vendored” note.
- Keep the AI disclosure exactly mentioning **deepseek-v4.1-flash**.
- Keep license references MIT and the current owner line.
- When adding public API, update both the API overview and, if relevant, the
  feature list.
- When adding tests, update both counts and coverage bullets.

## Release checklist

Before publishing a release:

1. `rm -f mqtt-v3.1.1-os.html` (it is ignored anyway).
2. `make clean`; confirm no binaries, logs, sanitizer output or editor files
   are tracked.
3. `make check` → 709 checks, 0 failures.
4. `make check-broker` → 122 checks, 0 failures, broker started/stopped.
5. Strict `-Werror` compile.
6. ASan/UBSan and TSan for both suites.
7. Valgrind self-contained and live suites.
8. `sh -n tests/run_broker_test.sh`.
9. Verify `.gitignore` still ignores the spec HTML, `/minimal`,
   `/tests/test_mqtt`, `/tests/test_broker`, logs and sanitizer artifacts.
10. Review `README.md`, `LICENSE` and this file for stale claims.
11. `git status --short` before committing; source-only tree expected.

## Useful defaults

- Client IDs/topics in tests must stay short enough for broker limits.
- Broker default max packet size is 1 MiB; the C library allows the MQTT
  maximum (256 MiB) unless `MQTT_MAX_PACKET_SIZE` is overridden.
- Use `/tmp` for throwaway binaries; do not leave generated files in the
  repository.
