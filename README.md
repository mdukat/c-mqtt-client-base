# mqtt.h — single-header MQTT 3.1.1 client (TCP, thread-safe)

`mqtt.h` is a self-contained C99 implementation of the **client** side of
MQTT Version 3.1.1 (OASIS Standard, 29 October 2014). It speaks MQTT over
plain TCP; TLS and WebSocket transports are intentionally out of scope. There
are no dependencies beyond POSIX sockets, `poll()` and `pthreads`.

- Repository: <https://github.com/mdukat/c-mqtt-client-base>
- Specification:
  <https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html>

## Specification source

The normative reference is *MQTT Version 3.1.1*, OASIS Standard,
29 October 2014. The HTML version used during development was taken from the
URL above. It is deliberately **not vendored** in this repository; a local
copy is ignored by `.gitignore`. Tests refer to the specification's section,
figure and table numbers directly.

## Files

| File | Purpose |
| --- | --- |
| `mqtt.h` | The complete single-header library (API + implementation). |
| `examples/minimal.c` | Minimal connect → subscribe → publish → receive example. |
| `tests/test_mqtt.c` | Unit, protocol-flow, topic-matching and thread-safety tests. |
| `tests/test_broker.c` | Live integration tests against a real broker. |
| `tests/run_broker_test.sh` | Builds/starts the Go broker and runs the live tests. |
| `Makefile` | Builds the example and runs the tests. |
| `LICENSE` | MIT license. |
| `AGENTS.md` | Maintenance and contribution guide for AI agents. |

## Build and test

```sh
make                # builds ./minimal and ./tests/test_mqtt
make check          # runs the self-contained test suite
make check-broker   # builds and starts ~/go-mqtt-broker, then runs live tests
```

`make check-broker` requires Go, Python 3 (used to pick a free loopback port)
and the companion broker repository at `~/go-mqtt-broker` by default (override
with `GO_MQTT_BROKER=/path/to/broker`). It starts the broker, executes the C
client against it, and stops the broker afterwards.
The live test binary can also be run against any MQTT 3.1.1 broker:

```sh
./tests/test_broker <host> <port>
```

The example connects to `127.0.0.1:1883` by default:

```sh
./minimal [host] [port]
```

To use the library in your own project, define `MQTT_IMPLEMENTATION` in
exactly one translation unit:

```c
#define MQTT_IMPLEMENTATION
#include "mqtt.h"
```

Every other file only includes `mqtt.h`. Link with `-pthread`.

## Minimal example

```c
#define MQTT_IMPLEMENTATION
#include "mqtt.h"
#include <stdio.h>

static void on_message(mqtt_client *c, const mqtt_message *m, void *user)
{
    (void)c; (void)user;
    printf("%.*s: %.*s\n", (int)m->topic_len, m->topic,
           (int)m->payload_len, (const char *)m->payload);
}

int main(void)
{
    mqtt_client c;
    mqtt_callbacks cb = {0};
    mqtt_connect_options opts = {0};
    mqtt_subscription sub = {"demo/topic", 1};

    cb.on_message = on_message;
    mqtt_client_init(&c, &cb, NULL);

    opts.client_id = "my-client";
    opts.clean_session = 1;
    opts.keep_alive = 30;

    if (mqtt_client_connect_tcp(&c, "127.0.0.1", 1883, &opts, 5000) != MQTT_OK)
        return 1;
    mqtt_client_subscribe(&c, &sub, 1, NULL);
    mqtt_client_publish(&c, "demo/topic", "hello", 5, 1, 0, NULL);

    for (int i = 0; i < 50; i++)
        mqtt_client_poll(&c, 100);

    mqtt_client_disconnect(&c, 1);
    mqtt_client_destroy(&c);
    return 0;
}
```

The full version is in `examples/minimal.c`.

## Supported protocol features

- **CONNECT / CONNACK** — protocol name/level, clean session, keep alive,
  Will (topic, binary message, QoS 0/1/2, retain), user name and binary
  password. Empty client id is rejected unless CleanSession is 1
  `[MQTT-3.1.3-7]`.
- **PUBLISH** — QoS 0, 1 and 2, DUP, RETAIN, binary payloads, topic-name
  validation (no wildcards `[MQTT-3.3.2-2]`).
- **Outgoing QoS 1 / 2** — automatic PUBACK and PUBREC/PUBREL/PUBCOMP
  processing; Packet Identifiers are allocated from an unused-ID bitmap and
  released on PUBACK/PUBCOMP `[MQTT-2.3.1-2]`.
- **Incoming QoS 1 / 2** — automatic PUBACK, PUBREC and PUBCOMP; duplicate
  QoS 2 PUBLISH packets are acknowledged but delivered only once until the
  matching PUBREL `[MQTT-4.3.3-2]`.
- **Retransmission** — on reconnect with CleanSession=0, unacknowledged
  PUBLISH packets are re-sent with DUP=1 and PUBREL packets are re-sent, in
  their original order `[MQTT-4.4.0-1]`, `[MQTT-4.6.0-1]`.
- **SUBSCRIBE / SUBACK** and **UNSUBSCRIBE / UNSUBACK** — multiple filters
  per packet; requested-QoS validation; all four SUBACK return codes.
- **PINGREQ / PINGRESP** — explicit `mqtt_client_ping()` plus automatic
  keep-alive in `mqtt_client_poll()`. If no PINGRESP arrives within the
  keep-alive interval, the connection is closed.
- **DISCONNECT** — clean shutdown; a clean session discards local state.
- **Remaining Length** — variable-length encode/decode with the 4-byte,
  268,435,455-byte limit `[MQTT-1.5.3]`/section 2.2.3.
- **UTF-8** — validates well-formed UTF-8, rejects U+0000, overlong forms,
  surrogates and code points above U+10FFFF; U+FEFF (BOM) is preserved.
- **Topic matching** — `+` and `#` rules, `$` topic exclusion for wildcard
  filters `[MQTT-4.7.2-1]`, empty levels, case sensitivity, and filter
  validation.
- **Error handling** — malformed packets, invalid flags, QoS 3, zero packet
  identifiers, invalid SUBACK codes, mismatched acknowledgement types and
  other protocol violations close the connection with `MQTT_ERR_PROTOCOL`
  `[MQTT-4.8.0-1]`. Unknown/late acknowledgements are ignored.

## API overview

### Packet builders / parsers (no socket needed)

```c
mqtt_buf b; mqtt_buf_init(&b);
mqtt_packet_publish(&b, "a/b", 3, "hi", 2, 1, 0, 0, 42);
/* send b.data, b.len yourself, or inspect it in tests */
mqtt_buf_free(&b);
```

Builders: `mqtt_packet_connect`, `connack`, `publish`, `puback`, `pubrec`,
`pubrel`, `pubcomp`, `subscribe`, `suback`, `unsubscribe`, `unsuback`,
`pingreq`, `pingresp`, `disconnect`.

Parsers/decoders: `mqtt_packet_parse`, `mqtt_packet_decode_connack`,
`mqtt_packet_decode_publish`, `mqtt_packet_decode_pid`,
`mqtt_packet_decode_suback`, `mqtt_packet_decode_subscribe`,
`mqtt_packet_decode_unsubscribe`.

Helpers: `mqtt_remaining_length_encode/decode`, `mqtt_utf8_validate`,
`mqtt_topic_name_valid`, `mqtt_topic_filter_valid`, `mqtt_topic_matches`,
`mqtt_qos_min`.

### Network client

```c
mqtt_client c;
mqtt_client_init(&c, &callbacks, user);
mqtt_client_connect_tcp(&c, host, port, &opts, timeout_ms);
mqtt_client_connect_fd(&c, already_connected_fd, &opts, timeout_ms);
mqtt_client_publish(&c, topic, payload, len, qos, retain, &pid);
mqtt_client_subscribe(&c, subscriptions, count, &pid);
mqtt_client_unsubscribe(&c, filters, count, &pid);
mqtt_client_ping(&c);
mqtt_client_poll(&c, timeout_ms);   /* 0 = non-blocking, -1 = wait forever */
mqtt_client_loop(&c, poll_timeout_ms);
mqtt_client_disconnect(&c, 1);      /* 1 = send DISCONNECT */
mqtt_client_destroy(&c);
```

Callbacks: `on_connack`, `on_message`, `on_puback`, `on_pubrec`, `on_pubrel`,
`on_pubcomp`, `on_suback`, `on_unsuback`, `on_pingresp`, `on_disconnect`.

Callback data (`mqtt_message` topic/payload pointers, SUBACK code arrays) is
valid only for the duration of the callback; copy anything you need to keep.

## Thread safety

All `mqtt_client_*` functions are safe to call concurrently on the same
client. Each client contains a **recursive POSIX mutex** that serializes:

- the socket send path and receive buffer,
- packet-identifier allocation and pending-message queues,
- connection state, keep-alive timers and callbacks.

Callbacks run while the client mutex is held. Because the mutex is
recursive, a callback may call back into the same client, for example
`mqtt_client_publish()` from `on_message`. While `mqtt_client_poll()` waits
for socket readiness it releases the mutex, so another thread can publish,
ping or disconnect the same client; `mqtt_client_disconnect()` shuts the
socket down to wake a blocked poller. Multiple threads may poll concurrently.
`mqtt_client_connect_*()` holds the mutex during the TCP/CONNACK handshake.

`mqtt_client_destroy()` must not run concurrently with another call on the
same client, and must not be called from that client's callback. Do not copy
or move an initialized `mqtt_client`; keep it at a stable address.

The standalone builders/parsers are stateless and thread-safe as long as
each thread uses its own `mqtt_buf`/`mqtt_packet` objects.

## Project status

The project is stable and ready for release within its documented scope
(MQTT 3.1.1 client, plain TCP, POSIX). Before release it is verified with:

- clean builds using strict warnings (`-Wall -Wextra -Wpedantic -Werror`);
- the self-contained suite (`709` checks);
- the live broker suite (`122` checks) against `go-mqtt-broker`;
- AddressSanitizer + UndefinedBehaviorSanitizer;
- ThreadSanitizer;
- Valgrind leak and error checks.

The release artifacts are source-only: `mqtt.h`, the example, tests, build
files, documentation, license and agent guide.

## Tests and specification examples

`make check` runs 709 self-contained checks. `make check-broker` runs another
122 checks against the real Go broker. The suites exercise every worked
example in the MQTT 3.1.1 specification, including:

- **Figure 1.2** — UTF-8 encoding of `A` + U+2A6D4
  (`00 05 41 F0 AA 9B 94`).
- **Section 2.2.3 / Table 2.4** — Remaining Length values 64, 321,
  0…127, 128, 16 383, 16 384, 2 097 151, 2 097 152 and 268 435 455.
- **Figure 3.6** — CONNECT variable header (`… 04 CE 00 0A`) and the full
  CONNECT packet with Will, user name and password.
- **Table 3.3 / Figure 3.11** — PUBLISH variable header with topic `a/b`
  and Packet Identifier 10.
- **Section 2.3.1** — the Packet Identifier `0x1234` example.
- **Figure 3.21** — Packet Identifier 10 in a SUBSCRIBE variable header.
- **Table 3.5 / Figure 3.23** — SUBSCRIBE payload for `a/b` (QoS 1) and
  `c/d` (QoS 2).
- **Table 3.6 / Figure 3.27** — SUBACK payload `00 02 80`.
- **Table 3.7 / Figure 3.30** — UNSUBSCRIBE payload for `a/b` and `c/d`.
- **Table 2.1 / Table 2.2** — every control-packet type and fixed-header
  flag combination.
- **Table 3.1** — all CONNACK return codes 0–5.
- **Figures 4.1, 4.2, 4.3** — QoS 0, 1 and 2 protocol flows, over real
  loopback TCP connections, in both directions.
- **Section 3.8.4** — delivery QoS = min(published QoS, granted QoS).
- **Sections 4.7.1.2, 4.7.1.3, 4.7.2, 4.7.3** — every topic matching,
  wildcard-validity and `$SYS` example.
- **Section 4.4** — QoS 1 PUBLISH and QoS 2 PUBREL retransmission after
  reconnect.
- **Section 4.6** — ordered retransmission and in-order PUBACK generation.
- **Keep alive, PINGREQ/PINGRESP, clean-session state discard, packet
  identifier reuse, malformed-packet rejection, UTF-8 rejection, concurrent
  publishers and callback re-entry.**

Non-normative prose examples that describe application storage policy
(section 4.1.1) or security deployments (chapter 5) are not protocol
behaviour and therefore have no executable test. WebSocket transport
(chapter 6) is out of scope.

## Live broker integration tests

`tests/test_broker.c` connects over real TCP to the companion Go broker and
verifies:

- CONNECT/CONNACK, empty ClientId with CleanSession=1, PINGREQ/PINGRESP and
  DISCONNECT.
- QoS 0, 1 and 2 publish/receive in both directions, including the complete
  QoS 2 handshake and exactly-once delivery.
- Wildcard subscriptions (`+`, `#`), multiple filters in one SUBSCRIBE, and
  UNSUBSCRIBE silencing later publications.
- Retained messages, including zero-byte retained deletion.
- Will publication on abnormal disconnect and Will suppression on DISCONNECT.
- Persistent sessions: Session Present, stored subscriptions and delivery of
  QoS 1 messages queued while offline.
- A 200,000-byte payload, exercising multi-byte Remaining Length and receive
  buffer growth.
- Automatic keep-alive PINGREQ and the broker's PINGRESP.
- Connection and cleanup through the real broker.

The live suite also passes under AddressSanitizer/UBSan, ThreadSanitizer and
Valgrind.

## Limitations

- Plain TCP only; no TLS, no WebSocket transport.
- Client role only; the library does not implement an MQTT server/broker.
- Blocking API with user-driven `mqtt_client_poll()`. There is no background
  network thread; the mutex serializes calls when you drive the client from
  several threads.
- Session state is in memory. Persisting unacknowledged messages across a
  process restart is the application's responsibility.
- The maximum accepted packet size defaults to MQTT's 268,435,455 bytes.
  Define `MQTT_MAX_PACKET_SIZE` to a smaller value for constrained devices.
- Inbound QoS 2 delivery uses method A from Figure 4.3: the message is
  delivered when the PUBLISH is accepted, with duplicate suppression until
  PUBREL.

## AI disclosure

This project was fully created using an AI agent (**deepseek-v4.1-flash**).

## License

MIT License, Copyright (c) 2026 **Mateusz Dukat**.

See `LICENSE` for the full text. The library header and source files carry
`SPDX-License-Identifier: MIT` identifiers.
