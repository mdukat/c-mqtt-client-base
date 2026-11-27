/*
 * SPDX-License-Identifier: MIT
 *
 * mqtt.h - A single-header MQTT 3.1.1 client library for C (TCP only).
 *
 * Implements the OASIS MQTT Version 3.1.1 standard
 * (OASIS Standard, 29 October 2014) for the Client role, over plain TCP.
 * Specification:
 * https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html
 *
 * TLS and WebSocket transports are intentionally out of scope.
 *
 * USAGE
 * -----
 *   In exactly one C file:
 *
 *       #define MQTT_IMPLEMENTATION
 *       #include "mqtt.h"
 *
 *   In every other file that needs the API:
 *
 *       #include "mqtt.h"
 *
 * The implementation is POSIX (sockets, poll, getaddrinfo).  It has no
 * external dependencies beyond libc.
 *
 * FEATURES
 * --------
 *   - CONNECT / CONNACK with clean session, keep alive, Will (topic,
 *     message, QoS, retain), user name and password.
 *   - PUBLISH for QoS 0, 1 and 2, with DUP and RETAIN flags.
 *   - Inbound QoS 0/1/2 handling, including PUBACK, PUBREC/PUBREL/PUBCOMP,
 *     and duplicate suppression for inbound QoS 2.
 *   - Automatic retransmission, with DUP set, of unacknowledged PUBLISH and
 *     PUBREL packets when reconnecting with CleanSession=0 (section 4.4).
 *   - SUBSCRIBE / SUBACK, UNSUBSCRIBE / UNSUBACK.
 *   - PINGREQ / PINGRESP and automatic keep-alive handling.
 *   - DISCONNECT.
 *   - Packet Identifier allocation and lifetime tracking (section 2.3.1).
 *   - Remaining Length variable-length integer encode/decode.
 *   - UTF-8 validation and length-prefixed string handling.
 *   - Topic Name / Topic Filter validation and matching, including '+' and
 *     '#', and the '$' topic rule (sections 4.7.1 and 4.7.2).
 *   - Standalone packet builders and parsers, usable without a socket.
 *
 * THREAD SAFETY
 * -------------
 *   All mqtt_client_* functions are thread safe: every client owns a
 *   recursive POSIX mutex and serializes access to its socket, packet
 *   identifiers, queues and callbacks.  Callbacks are invoked while the
 *   client lock is held, so a callback may safely call back into the same
 *   client (for example, publish from on_message).  The recursive mutex
 *   makes that re-entry safe.
 *
 *   A connect operation holds the lock while the TCP/CONNACK handshake is in
 *   progress.  mqtt_client_poll() releases the lock while it waits for the
 *   socket, so other threads can publish, ping, subscribe or disconnect the
 *   same client while a poll is blocked.  Multiple threads may call poll
 *   concurrently.  mqtt_client_destroy() must not run concurrently with any
 *   other call on the same client, and must not be called from a callback
 *   on that client.
 *
 *   The packet builders, parsers and buffer helpers are stateless; they are
 *   thread safe when each thread uses separate mqtt_buf/mqtt_packet objects.
 *
 * CALLBACK LIFETIME
 * -----------------
 *   Pointers in mqtt_message, mqtt_subscription_view, etc. point into the
 *   client's receive buffer (or into a temporary packet) and are valid only
 *   for the duration of the callback.  Copy anything you need to keep.
 *
 * LICENSE: MIT.  See the LICENSE file in the repository.
 */

#ifndef MQTT_H
#define MQTT_H

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MQTT_VERSION_3_1_1 4u
#define MQTT_MAX_REMAINING_LENGTH 268435455u /* 0x0FFFFFFF */
#define MQTT_MAX_STRING_LENGTH 65535u

/* Error codes.  All functions that can fail return 0 / positive on success
 * and a negative MQTT_ERR_* value on failure unless documented otherwise. */
enum {
    MQTT_OK = 0,
    MQTT_ERR = -1,          /* generic failure */
    MQTT_ERR_INVALID = -2,  /* invalid argument or malformed protocol value */
    MQTT_ERR_NOMEM = -3,    /* out of memory */
    MQTT_ERR_IO = -4,       /* socket / system I/O failure */
    MQTT_ERR_TIMEOUT = -5,  /* operation timed out */
    MQTT_ERR_PROTOCOL = -6, /* peer violated the protocol */
    MQTT_ERR_STATE = -7,    /* operation not valid in the current state */
    MQTT_ERR_REFUSED = -8,  /* CONNACK carried a non-zero return code */
    MQTT_ERR_CLOSED = -9,   /* connection closed */
    MQTT_ERR_TOO_LARGE = -10
};

/* MQTT control packet types (table 2.1). */
enum {
    MQTT_PKT_RESERVED_0 = 0,
    MQTT_PKT_CONNECT = 1,
    MQTT_PKT_CONNACK = 2,
    MQTT_PKT_PUBLISH = 3,
    MQTT_PKT_PUBACK = 4,
    MQTT_PKT_PUBREC = 5,
    MQTT_PKT_PUBREL = 6,
    MQTT_PKT_PUBCOMP = 7,
    MQTT_PKT_SUBSCRIBE = 8,
    MQTT_PKT_SUBACK = 9,
    MQTT_PKT_UNSUBSCRIBE = 10,
    MQTT_PKT_UNSUBACK = 11,
    MQTT_PKT_PINGREQ = 12,
    MQTT_PKT_PINGRESP = 13,
    MQTT_PKT_DISCONNECT = 14,
    MQTT_PKT_RESERVED_15 = 15
};

/* CONNACK return codes (table 3.1). */
enum {
    MQTT_CONNACK_ACCEPTED = 0,
    MQTT_CONNACK_BAD_PROTOCOL = 1,
    MQTT_CONNACK_ID_REJECTED = 2,
    MQTT_CONNACK_SERVER_UNAVAILABLE = 3,
    MQTT_CONNACK_BAD_CREDENTIALS = 4,
    MQTT_CONNACK_NOT_AUTHORIZED = 5
};

/* SUBACK return codes (section 3.9.3). */
enum {
    MQTT_SUBACK_QOS0 = 0x00,
    MQTT_SUBACK_QOS1 = 0x01,
    MQTT_SUBACK_QOS2 = 0x02,
    MQTT_SUBACK_FAILURE = 0x80
};

/* Disconnect reasons passed to mqtt_callbacks.on_disconnect. */
enum {
    MQTT_DISCONNECT_USER = 0,
    MQTT_DISCONNECT_IO = 1,
    MQTT_DISCONNECT_PROTOCOL = 2,
    MQTT_DISCONNECT_KEEPALIVE = 3,
    MQTT_DISCONNECT_PEER = 4
};

/* Result of mqtt_packet_parse(). */
enum {
    MQTT_PARSE_INCOMPLETE = 0,
    MQTT_PARSE_OK = 1,
    MQTT_PARSE_ERROR = -1
};

/* ---------------------------------------------------------------------- */
/* Growable byte buffer                                                   */
/* ---------------------------------------------------------------------- */

typedef struct mqtt_buf {
    uint8_t *data;
    size_t len;
    size_t cap;
    int error; /* first MQTT_ERR_* encountered, or MQTT_OK */
} mqtt_buf;

void mqtt_buf_init(mqtt_buf *b);
void mqtt_buf_reset(mqtt_buf *b);
void mqtt_buf_free(mqtt_buf *b);
int mqtt_buf_reserve(mqtt_buf *b, size_t extra);
int mqtt_buf_put_u8(mqtt_buf *b, uint8_t v);
int mqtt_buf_put_u16(mqtt_buf *b, uint16_t v);
int mqtt_buf_put_data(mqtt_buf *b, const void *data, size_t len);
/* Length-prefixed UTF-8 string (two-byte big-endian length). */
int mqtt_buf_put_string(mqtt_buf *b, const char *s, size_t len);
/* Length-prefixed binary data, as used by the CONNECT password field. */
int mqtt_buf_put_binary(mqtt_buf *b, const void *data, size_t len);

/* ---------------------------------------------------------------------- */
/* Generic packet representation and parser                              */
/* ---------------------------------------------------------------------- */

typedef struct mqtt_packet {
    uint8_t type;              /* MQTT_PKT_* */
    uint8_t flags;             /* low four bits of the fixed header */
    uint32_t remaining_length; /* value of the Remaining Length field */
    const uint8_t *body;       /* variable header + payload */
    size_t body_len;           /* == remaining_length */
    size_t total_len;          /* fixed header + body */
} mqtt_packet;

/* Encode a Remaining Length value.  Returns the number of bytes written
 * (1..4), or -1 if value is out of range. */
int mqtt_remaining_length_encode(uint32_t value, uint8_t out[4]);

/* Decode a Remaining Length field.
 * Returns 1 on success, 0 if more input is needed, -1 on malformed input. */
int mqtt_remaining_length_decode(const uint8_t *data, size_t len,
                                 uint32_t *value, size_t *consumed);

/* Parse one packet from a byte stream.
 * Returns MQTT_PARSE_OK (1), MQTT_PARSE_INCOMPLETE (0) or
 * MQTT_PARSE_ERROR (-1).  On success *consumed is the packet size. */
int mqtt_packet_parse(const uint8_t *data, size_t len, mqtt_packet *pkt,
                      size_t *consumed);

/* ---------------------------------------------------------------------- */
/* UTF-8, topics and QoS helpers                                          */
/* ---------------------------------------------------------------------- */

/* Validate an MQTT UTF-8 encoded string.  Rejects ill-formed sequences,
 * overlong forms, surrogate code points, code points above U+10FFFF and
 * the null character U+0000.  Returns 1 for valid, 0 for invalid. */
int mqtt_utf8_validate(const void *data, size_t len);

int mqtt_topic_name_valid(const void *data, size_t len);
int mqtt_topic_filter_valid(const void *data, size_t len);

/* Match a Topic Name against a Topic Filter using the rules of section 4.7.
 * Returns 1 on a match, 0 otherwise.  Both strings must be valid. */
int mqtt_topic_matches(const char *filter, const char *topic);
int mqtt_topic_matches_n(const char *filter, size_t filter_len,
                         const char *topic, size_t topic_len);

/* Delivery QoS = min(published QoS, granted maximum QoS), as described in
 * section 3.8.4.  Returns -1 if either argument is outside 0..2. */
int mqtt_qos_min(int published_qos, int granted_qos);

const char *mqtt_strerror(int err);

/* ---------------------------------------------------------------------- */
/* Decoded packet payloads                                                */
/* ---------------------------------------------------------------------- */

typedef struct mqtt_connack {
    uint8_t session_present;
    uint8_t return_code;
} mqtt_connack;

typedef struct mqtt_publish_view {
    const char *topic;
    size_t topic_len;
    const uint8_t *payload;
    size_t payload_len;
    uint8_t qos;
    uint8_t retain;
    uint8_t dup;
    uint16_t packet_id; /* 0 when QoS is 0 */
} mqtt_publish_view;

typedef struct mqtt_subscription {
    const char *filter;
    uint8_t qos;
} mqtt_subscription;

typedef struct mqtt_subscription_view {
    const char *filter;
    size_t filter_len;
    uint8_t qos;
} mqtt_subscription_view;

typedef struct mqtt_topic_filter_view {
    const char *filter;
    size_t filter_len;
} mqtt_topic_filter_view;

int mqtt_packet_decode_connack(const mqtt_packet *pkt, mqtt_connack *out);
int mqtt_packet_decode_publish(const mqtt_packet *pkt, mqtt_publish_view *out);
/* For PUBACK, PUBREC, PUBREL, PUBCOMP, UNSUBACK (and SUBACK's identifier). */
int mqtt_packet_decode_pid(const mqtt_packet *pkt, uint16_t *pid);
int mqtt_packet_decode_suback(const mqtt_packet *pkt, uint16_t *pid,
                              const uint8_t **codes, size_t *count);
int mqtt_packet_decode_subscribe(const mqtt_packet *pkt, uint16_t *pid,
                                 mqtt_subscription_view *views,
                                 size_t max_views, size_t *count);
int mqtt_packet_decode_unsubscribe(const mqtt_packet *pkt, uint16_t *pid,
                                   mqtt_topic_filter_view *views,
                                   size_t max_views, size_t *count);

/* ---------------------------------------------------------------------- */
/* Packet builders (no socket required)                                   */
/* ---------------------------------------------------------------------- */

typedef struct mqtt_connect_options {
    const char *client_id;
    uint8_t clean_session;
    uint16_t keep_alive; /* seconds; 0 disables keep alive */

    const char *will_topic;
    const void *will_payload;
    size_t will_payload_len;
    uint8_t will_qos;
    uint8_t will_retain;

    const char *username;
    /* Password is binary; may contain any byte, including zero. */
    const void *password;
    size_t password_len; /* ignored when password == NULL */
} mqtt_connect_options;

typedef struct mqtt_message {
    const char *topic;
    size_t topic_len;
    const uint8_t *payload;
    size_t payload_len;
    uint8_t qos;
    uint8_t retain;
    uint8_t dup;
    uint16_t packet_id;
} mqtt_message;

int mqtt_packet_connect(mqtt_buf *out, const mqtt_connect_options *opts);
int mqtt_packet_connack(mqtt_buf *out, uint8_t session_present,
                        uint8_t return_code);
int mqtt_packet_publish(mqtt_buf *out, const char *topic, size_t topic_len,
                        const void *payload, size_t payload_len, uint8_t qos,
                        uint8_t retain, uint8_t dup, uint16_t packet_id);
int mqtt_packet_puback(mqtt_buf *out, uint16_t packet_id);
int mqtt_packet_pubrec(mqtt_buf *out, uint16_t packet_id);
int mqtt_packet_pubrel(mqtt_buf *out, uint16_t packet_id);
int mqtt_packet_pubcomp(mqtt_buf *out, uint16_t packet_id);
int mqtt_packet_subscribe(mqtt_buf *out, uint16_t packet_id,
                          const mqtt_subscription *subs, size_t count);
int mqtt_packet_suback(mqtt_buf *out, uint16_t packet_id,
                       const uint8_t *return_codes, size_t count);
int mqtt_packet_unsubscribe(mqtt_buf *out, uint16_t packet_id,
                            const char *const *filters, size_t count);
int mqtt_packet_unsuback(mqtt_buf *out, uint16_t packet_id);
int mqtt_packet_pingreq(mqtt_buf *out);
int mqtt_packet_pingresp(mqtt_buf *out);
int mqtt_packet_disconnect(mqtt_buf *out);

/* ---------------------------------------------------------------------- */
/* Network client                                                         */
/* ---------------------------------------------------------------------- */

typedef struct mqtt_client mqtt_client;

typedef struct mqtt_callbacks {
    void (*on_connack)(mqtt_client *c, const mqtt_connack *ack, void *user);
    void (*on_message)(mqtt_client *c, const mqtt_message *msg, void *user);
    void (*on_puback)(mqtt_client *c, uint16_t packet_id, void *user);
    void (*on_pubrec)(mqtt_client *c, uint16_t packet_id, void *user);
    void (*on_pubrel)(mqtt_client *c, uint16_t packet_id, void *user);
    void (*on_pubcomp)(mqtt_client *c, uint16_t packet_id, void *user);
    void (*on_suback)(mqtt_client *c, uint16_t packet_id,
                      const uint8_t *codes, size_t count, void *user);
    void (*on_unsuback)(mqtt_client *c, uint16_t packet_id, void *user);
    void (*on_pingresp)(mqtt_client *c, void *user);
    void (*on_disconnect)(mqtt_client *c, int reason, void *user);
} mqtt_callbacks;

/* Internal state for an unacknowledged outgoing QoS 1 or QoS 2 message. */
typedef struct mqtt_pending {
    uint16_t packet_id;
    uint8_t kind; /* 0 = PUBLISH awaiting PUBACK/PUBREC, 1 = PUBREL awaiting PUBCOMP */
    uint8_t qos;
    uint8_t retain;
    char *topic;
    size_t topic_len;
    uint8_t *payload;
    size_t payload_len;
    struct mqtt_pending *next;
} mqtt_pending;

struct mqtt_client {
    int fd;
    uint8_t connected;
    uint8_t clean_session;
    uint16_t keep_alive;

    uint8_t *rx;
    size_t rx_len;
    size_t rx_cap;

    uint16_t next_packet_id;
    uint8_t packet_id_used[8192]; /* 65536-bit bitmap */

    mqtt_pending *pending_head;
    mqtt_pending *pending_tail;

    uint16_t *in_qos2; /* inbound QoS 2 Packet Identifiers awaiting PUBREL */
    size_t in_qos2_len;
    size_t in_qos2_cap;

    int64_t last_tx_ms;
    int64_t last_rx_ms;
    int64_t ping_sent_ms;
    uint8_t ping_outstanding;

    /* Incremented whenever the underlying connection is replaced or closed.
     * Lets a thread that released the lock around poll() detect reconnect. */
    uint32_t connection_generation;

    int last_error;
    uint8_t connect_return_code;

    mqtt_callbacks cb;
    void *user;

    /* Recursive mutex serializing all operations on this client.  It is
     * initialized by mqtt_client_init() and destroyed by
     * mqtt_client_destroy(). */
    pthread_mutex_t lock;
    uint8_t lock_initialized;
};

/* Initialize a client.  Returns MQTT_OK on success, or a negative
 * MQTT_ERR_* value if the mutex cannot be initialized.  A client must be
 * initialized before any other mqtt_client_* call is made.  Do not copy or
 * move an initialized mqtt_client: it contains a mutex and owns resources.
 * Do not re-initialize a client without calling mqtt_client_destroy() first. */
int mqtt_client_init(mqtt_client *c, const mqtt_callbacks *cb, void *user);

/* Release all resources.  No other thread may be using the client. */
void mqtt_client_destroy(mqtt_client *c);

/* Connect a TCP socket to host:port and perform the MQTT CONNECT/CONNACK
 * handshake.  timeout_ms applies to both the TCP connect and the CONNACK
 * wait; -1 means block indefinitely.  On success, returns MQTT_OK.  If the
 * server refuses the connection, returns MQTT_ERR_REFUSED and stores the
 * return code in c->connect_return_code. */
int mqtt_client_connect_tcp(mqtt_client *c, const char *host, uint16_t port,
                            const mqtt_connect_options *opts,
                            int timeout_ms);

/* Adopt an already-connected TCP socket and perform the MQTT handshake.
 * The client takes ownership of fd (it will be closed on failure), sets it
 * to blocking mode, and disables SIGPIPE where the platform supports it.
 * This is useful with pre-connected sockets and for deterministic tests. */
int mqtt_client_connect_fd(mqtt_client *c, int fd,
                           const mqtt_connect_options *opts, int timeout_ms);

/* Send DISCONNECT (if send_disconnect is non-zero) and close the socket.
 * Pending QoS state is kept when clean_session is 0, for a later reconnect. */
int mqtt_client_disconnect(mqtt_client *c, int send_disconnect);

/* Publish an Application Message.  For QoS 0, packet_id_out may be NULL.
 * For QoS 1/2 the allocated identifier is returned through packet_id_out if
 * it is not NULL. */
int mqtt_client_publish(mqtt_client *c, const char *topic,
                        const void *payload, size_t payload_len, uint8_t qos,
                        uint8_t retain, uint16_t *packet_id_out);

int mqtt_client_subscribe(mqtt_client *c, const mqtt_subscription *subs,
                          size_t count, uint16_t *packet_id_out);
int mqtt_client_unsubscribe(mqtt_client *c, const char *const *filters,
                            size_t count, uint16_t *packet_id_out);
int mqtt_client_ping(mqtt_client *c);

/* Read and process incoming packets, waiting at most timeout_ms.
 * 0 means do not block; -1 means wait indefinitely.  Keep-alive ticks are
 * handled automatically.  Returns the number of incoming packets processed
 * (>= 0) or a negative MQTT_ERR_* value.  A timeout is not an error and
 * returns 0.  While waiting, the client lock is released, so other threads
 * may publish/ping/disconnect; several threads may poll concurrently. */
int mqtt_client_poll(mqtt_client *c, int timeout_ms);

/* Call mqtt_client_poll() until the connection closes.  Returns the error
 * that caused the loop to end, or MQTT_OK after a clean disconnect. */
int mqtt_client_loop(mqtt_client *c, int poll_timeout_ms);

int mqtt_client_is_connected(const mqtt_client *c);
int mqtt_client_last_error(const mqtt_client *c);
size_t mqtt_client_pending_count(const mqtt_client *c);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* MQTT_H */

/* ====================================================================== */
/* ============================ IMPLEMENTATION ========================== */
/* ====================================================================== */

#ifdef MQTT_IMPLEMENTATION
#ifndef MQTT_IMPLEMENTATION_ONCE
#define MQTT_IMPLEMENTATION_ONCE

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef MQTT_MAX_PACKET_SIZE
#define MQTT_MAX_PACKET_SIZE MQTT_MAX_REMAINING_LENGTH
#endif

/* ---------------------------------------------------------------------- */
/* Small utilities                                                        */
/* ---------------------------------------------------------------------- */

static int64_t mqtt__now_ms(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return 0;
    return (int64_t)ts.tv_sec * 1000 + (int64_t)(ts.tv_nsec / 1000000);
}

const char *mqtt_strerror(int err)
{
    switch (err) {
    case MQTT_OK: return "ok";
    case MQTT_ERR: return "generic error";
    case MQTT_ERR_INVALID: return "invalid argument";
    case MQTT_ERR_NOMEM: return "out of memory";
    case MQTT_ERR_IO: return "I/O error";
    case MQTT_ERR_TIMEOUT: return "timeout";
    case MQTT_ERR_PROTOCOL: return "protocol violation";
    case MQTT_ERR_STATE: return "invalid state";
    case MQTT_ERR_REFUSED: return "connection refused by broker";
    case MQTT_ERR_CLOSED: return "connection closed";
    case MQTT_ERR_TOO_LARGE: return "packet too large";
    default: return "unknown error";
    }
}

/* ---------------------------------------------------------------------- */
/* Client locking                                                         */
/* ---------------------------------------------------------------------- */

static int mqtt__lock(mqtt_client *c)
{
    if (!c)
        return MQTT_ERR_INVALID;
    if (!c->lock_initialized)
        return MQTT_ERR_STATE;
    if (pthread_mutex_lock(&c->lock) != 0)
        return MQTT_ERR;
    return MQTT_OK;
}

static void mqtt__unlock(mqtt_client *c)
{
    if (c && c->lock_initialized)
        (void)pthread_mutex_unlock(&c->lock);
}

/* ---------------------------------------------------------------------- */
/* Buffer                                                                 */
/* ---------------------------------------------------------------------- */

void mqtt_buf_init(mqtt_buf *b)
{
    if (b) {
        b->data = NULL;
        b->len = 0;
        b->cap = 0;
        b->error = MQTT_OK;
    }
}

void mqtt_buf_reset(mqtt_buf *b)
{
    if (b) {
        b->len = 0;
        b->error = MQTT_OK;
    }
}

void mqtt_buf_free(mqtt_buf *b)
{
    if (b) {
        free(b->data);
        b->data = NULL;
        b->len = 0;
        b->cap = 0;
        b->error = MQTT_OK;
    }
}

int mqtt_buf_reserve(mqtt_buf *b, size_t extra)
{
    size_t need;
    size_t cap;
    uint8_t *p;

    if (!b)
        return MQTT_ERR_INVALID;
    if (b->error != MQTT_OK)
        return b->error;
    if (extra > MQTT_MAX_PACKET_SIZE + 5u ||
        b->len > MQTT_MAX_PACKET_SIZE + 5u - extra) {
        b->error = MQTT_ERR_TOO_LARGE;
        return b->error;
    }
    need = b->len + extra;
    if (need <= b->cap)
        return MQTT_OK;

    cap = b->cap ? b->cap : 64;
    while (cap < need) {
        if (cap > (SIZE_MAX / 2)) {
            cap = need;
            break;
        }
        cap *= 2;
    }
    if (cap > MQTT_MAX_PACKET_SIZE + 5u)
        cap = MQTT_MAX_PACKET_SIZE + 5u;
    p = (uint8_t *)realloc(b->data, cap);
    if (!p) {
        b->error = MQTT_ERR_NOMEM;
        return b->error;
    }
    b->data = p;
    b->cap = cap;
    return MQTT_OK;
}

int mqtt_buf_put_u8(mqtt_buf *b, uint8_t v)
{
    if (mqtt_buf_reserve(b, 1) != MQTT_OK)
        return b->error;
    b->data[b->len++] = v;
    return MQTT_OK;
}

int mqtt_buf_put_u16(mqtt_buf *b, uint16_t v)
{
    if (mqtt_buf_reserve(b, 2) != MQTT_OK)
        return b->error;
    b->data[b->len++] = (uint8_t)(v >> 8);
    b->data[b->len++] = (uint8_t)(v & 0xFFu);
    return MQTT_OK;
}

int mqtt_buf_put_data(mqtt_buf *b, const void *data, size_t len)
{
    if (!b)
        return MQTT_ERR_INVALID;
    if (len == 0)
        return MQTT_OK;
    if (!data) {
        b->error = MQTT_ERR_INVALID;
        return b->error;
    }
    if (mqtt_buf_reserve(b, len) != MQTT_OK)
        return b->error;
    memcpy(b->data + b->len, data, len);
    b->len += len;
    return MQTT_OK;
}

int mqtt_buf_put_string(mqtt_buf *b, const char *s, size_t len)
{
    if (!b)
        return MQTT_ERR_INVALID;
    if (len > MQTT_MAX_STRING_LENGTH) {
        b->error = MQTT_ERR_TOO_LARGE;
        return b->error;
    }
    if (len > 0 && !s) {
        b->error = MQTT_ERR_INVALID;
        return b->error;
    }
    if (!mqtt_utf8_validate(s, len)) {
        b->error = MQTT_ERR_INVALID;
        return b->error;
    }
    if (mqtt_buf_put_u16(b, (uint16_t)len) != MQTT_OK)
        return b->error;
    return mqtt_buf_put_data(b, s, len);
}

int mqtt_buf_put_binary(mqtt_buf *b, const void *data, size_t len)
{
    if (!b)
        return MQTT_ERR_INVALID;
    if (len > MQTT_MAX_STRING_LENGTH) {
        b->error = MQTT_ERR_TOO_LARGE;
        return b->error;
    }
    if (len > 0 && !data) {
        b->error = MQTT_ERR_INVALID;
        return b->error;
    }
    if (mqtt_buf_put_u16(b, (uint16_t)len) != MQTT_OK)
        return b->error;
    return mqtt_buf_put_data(b, data, len);
}

/* ---------------------------------------------------------------------- */
/* Remaining Length                                                       */
/* ---------------------------------------------------------------------- */

int mqtt_remaining_length_encode(uint32_t value, uint8_t out[4])
{
    size_t i = 0;

    if (!out || value > MQTT_MAX_REMAINING_LENGTH)
        return -1;
    do {
        uint8_t byte = (uint8_t)(value % 128u);
        value /= 128u;
        if (value > 0)
            byte = (uint8_t)(byte | 0x80u);
        out[i++] = byte;
    } while (value > 0 && i < 4);
    return (int)i;
}

int mqtt_remaining_length_decode(const uint8_t *data, size_t len,
                                 uint32_t *value, size_t *consumed)
{
    uint32_t multiplier = 1;
    uint32_t v = 0;
    size_t i = 0;

    if (!data || !value || !consumed)
        return -1;
    for (;;) {
        uint8_t byte;
        if (i >= len)
            return MQTT_PARSE_INCOMPLETE;
        if (i >= 4)
            return -1;
        byte = data[i++];
        v += (uint32_t)(byte & 0x7Fu) * multiplier;
        if (i == 4 && (byte & 0x80u))
            return -1;
        if (!(byte & 0x80u))
            break;
        multiplier *= 128u;
    }
    if (v > MQTT_MAX_REMAINING_LENGTH)
        return -1;
    *value = v;
    *consumed = i;
    return 1;
}

/* ---------------------------------------------------------------------- */
/* UTF-8 and topic validation                                             */
/* ---------------------------------------------------------------------- */

int mqtt_utf8_validate(const void *data, size_t len)
{
    const uint8_t *s = (const uint8_t *)data;
    size_t i = 0;

    if (len == 0)
        return 1;
    if (!s)
        return 0;

    while (i < len) {
        uint8_t c = s[i];
        uint32_t cp;
        size_t n;
        size_t j;

        if (c == 0x00)
            return 0;
        if (c < 0x80) {
            i++;
            continue;
        } else if (c >= 0xC2 && c <= 0xDF) {
            n = 1;
            cp = (uint32_t)(c & 0x1Fu);
        } else if (c >= 0xE0 && c <= 0xEF) {
            n = 2;
            cp = (uint32_t)(c & 0x0Fu);
        } else if (c >= 0xF0 && c <= 0xF4) {
            n = 3;
            cp = (uint32_t)(c & 0x07u);
        } else {
            return 0; /* 0x80..0xC1, 0xF5..0xFF */
        }
        if (len - i < n + 1)
            return 0;
        for (j = 1; j <= n; j++) {
            if ((s[i + j] & 0xC0u) != 0x80u)
                return 0;
            cp = (cp << 6) | (uint32_t)(s[i + j] & 0x3Fu);
        }
        /* Reject overlong encodings. */
        if ((n == 1 && cp < 0x80u) ||
            (n == 2 && cp < 0x800u) ||
            (n == 3 && cp < 0x10000u))
            return 0;
        /* Reject UTF-16 surrogates and values above U+10FFFF. */
        if (cp >= 0xD800u && cp <= 0xDFFFu)
            return 0;
        if (cp > 0x10FFFFu)
            return 0;
        i += n + 1;
    }
    return 1;
}

int mqtt_topic_name_valid(const void *data, size_t len)
{
    const uint8_t *s = (const uint8_t *)data;
    size_t i;

    if (!s || len == 0 || len > MQTT_MAX_STRING_LENGTH)
        return 0;
    if (!mqtt_utf8_validate(data, len))
        return 0;
    for (i = 0; i < len; i++) {
        if (s[i] == '+' || s[i] == '#')
            return 0;
    }
    return 1;
}

int mqtt_topic_filter_valid(const void *data, size_t len)
{
    const uint8_t *s = (const uint8_t *)data;
    size_t i;

    if (!s || len == 0 || len > MQTT_MAX_STRING_LENGTH)
        return 0;
    if (!mqtt_utf8_validate(data, len))
        return 0;

    for (i = 0; i < len; i++) {
        if (s[i] == '#') {
            /* '#' must be the last character and occupy a whole level. */
            if (i + 1 != len)
                return 0;
            if (i != 0 && s[i - 1] != '/')
                return 0;
        } else if (s[i] == '+') {
            /* '+' must occupy an entire level. */
            if (i != 0 && s[i - 1] != '/')
                return 0;
            if (i + 1 != len && s[i + 1] != '/')
                return 0;
        }
    }
    return 1;
}

int mqtt_topic_matches_n(const char *filter, size_t filter_len,
                         const char *topic, size_t topic_len)
{
    size_t fi = 0;
    size_t ti = 0;

    if (!filter || !topic)
        return 0;
    if (!mqtt_topic_filter_valid(filter, filter_len) ||
        !mqtt_topic_name_valid(topic, topic_len))
        return 0;

    /* [MQTT-4.7.2-1]: wildcard-leading filters do not match '$' topics. */
    if (topic_len > 0 && topic[0] == '$' && filter_len > 0 &&
        (filter[0] == '#' || filter[0] == '+'))
        return 0;

    for (;;) {
        size_t fe;
        size_t te;
        size_t fl;
        size_t tl;

        fe = fi;
        while (fe < filter_len && filter[fe] != '/')
            fe++;
        te = ti;
        while (te < topic_len && topic[te] != '/')
            te++;
        fl = fe - fi;
        tl = te - ti;

        if (fl == 1 && filter[fi] == '#')
            return 1; /* matches this and all remaining levels */
        if (!(fl == 1 && filter[fi] == '+')) {
            if (fl != tl || memcmp(filter + fi, topic + ti, fl) != 0)
                return 0;
        }

        if (fe == filter_len) {
            return (te == topic_len) ? 1 : 0;
        }
        if (te == topic_len) {
            /* "sport/#" matches "sport". */
            if (fe + 1 < filter_len && filter[fe] == '/' &&
                filter[fe + 1] == '#' && fe + 2 == filter_len)
                return 1;
            return 0;
        }
        fi = fe + 1;
        ti = te + 1;
    }
}

int mqtt_topic_matches(const char *filter, const char *topic)
{
    if (!filter || !topic)
        return 0;
    return mqtt_topic_matches_n(filter, strlen(filter), topic, strlen(topic));
}

int mqtt_qos_min(int published_qos, int granted_qos)
{
    if (published_qos < 0 || published_qos > 2 ||
        granted_qos < 0 || granted_qos > 2)
        return -1;
    return published_qos < granted_qos ? published_qos : granted_qos;
}

/* ---------------------------------------------------------------------- */
/* Fixed header validation                                                */
/* ---------------------------------------------------------------------- */

static int mqtt__flags_valid(uint8_t type, uint8_t flags)
{
    switch (type) {
    case MQTT_PKT_CONNECT:
    case MQTT_PKT_CONNACK:
    case MQTT_PKT_PUBACK:
    case MQTT_PKT_PUBREC:
    case MQTT_PKT_PUBCOMP:
    case MQTT_PKT_SUBACK:
    case MQTT_PKT_UNSUBACK:
    case MQTT_PKT_PINGREQ:
    case MQTT_PKT_PINGRESP:
    case MQTT_PKT_DISCONNECT:
        return flags == 0;
    case MQTT_PKT_PUBREL:
    case MQTT_PKT_SUBSCRIBE:
    case MQTT_PKT_UNSUBSCRIBE:
        return flags == 2;
    case MQTT_PKT_PUBLISH: {
        uint8_t qos = (uint8_t)((flags >> 1) & 3u);
        uint8_t dup = (uint8_t)((flags >> 3) & 1u);
        if (qos == 3)
            return 0;
        if (qos == 0 && dup)
            return 0; /* [MQTT-3.3.1-2] */
        return 1;
    }
    default:
        return 0;
    }
}

int mqtt_packet_parse(const uint8_t *data, size_t len, mqtt_packet *pkt,
                      size_t *consumed)
{
    uint8_t header;
    uint32_t remaining;
    size_t rl_len;
    size_t total;
    int r;

    if (!pkt || !consumed)
        return MQTT_PARSE_ERROR;
    if (len == 0)
        return MQTT_PARSE_INCOMPLETE;
    if (!data)
        return MQTT_PARSE_ERROR;
    if (len < 2)
        return MQTT_PARSE_INCOMPLETE;

    header = data[0];
    pkt->type = (uint8_t)(header >> 4);
    pkt->flags = (uint8_t)(header & 0x0Fu);
    if (pkt->type == MQTT_PKT_RESERVED_0 || pkt->type == MQTT_PKT_RESERVED_15)
        return MQTT_PARSE_ERROR;

    r = mqtt_remaining_length_decode(data + 1, len - 1, &remaining, &rl_len);
    if (r == MQTT_PARSE_INCOMPLETE)
        return MQTT_PARSE_INCOMPLETE;
    if (r < 0)
        return MQTT_PARSE_ERROR;

    if (remaining > MQTT_MAX_PACKET_SIZE)
        return MQTT_PARSE_ERROR;
    if (rl_len > SIZE_MAX - 1u - (size_t)remaining)
        return MQTT_PARSE_ERROR;
    total = 1u + rl_len + (size_t)remaining;
    if (len < total)
        return MQTT_PARSE_INCOMPLETE;
    if (!mqtt__flags_valid(pkt->type, pkt->flags))
        return MQTT_PARSE_ERROR;

    pkt->remaining_length = remaining;
    pkt->body = data + 1u + rl_len;
    pkt->body_len = (size_t)remaining;
    pkt->total_len = total;
    *consumed = total;
    return MQTT_PARSE_OK;
}

/* ---------------------------------------------------------------------- */
/* Packet builders                                                        */
/* ---------------------------------------------------------------------- */

typedef struct mqtt__pb {
    mqtt_buf *out;
    uint8_t header;
} mqtt__pb;

static int mqtt__pb_begin(mqtt__pb *pb, mqtt_buf *out, uint8_t header)
{
    if (!pb || !out)
        return MQTT_ERR_INVALID;
    mqtt_buf_reset(out);
    if (mqtt_buf_reserve(out, 5) != MQTT_OK)
        return out->error;
    memset(out->data, 0, 5);
    out->len = 5;
    pb->out = out;
    pb->header = header;
    return MQTT_OK;
}

static int mqtt__pb_end(mqtt__pb *pb)
{
    uint8_t rl[4];
    int n;
    size_t body;

    if (!pb || !pb->out)
        return MQTT_ERR_INVALID;
    if (pb->out->error != MQTT_OK)
        return pb->out->error;
    body = pb->out->len - 5u;
    if (body > MQTT_MAX_REMAINING_LENGTH)
        return MQTT_ERR_TOO_LARGE;
    n = mqtt_remaining_length_encode((uint32_t)body, rl);
    if (n < 0)
        return MQTT_ERR_TOO_LARGE;
    memmove(pb->out->data + 1u + (size_t)n, pb->out->data + 5u, body);
    pb->out->data[0] = pb->header;
    memcpy(pb->out->data + 1u, rl, (size_t)n);
    pb->out->len = 1u + (size_t)n + body;
    return MQTT_OK;
}

int mqtt_packet_connect(mqtt_buf *out, const mqtt_connect_options *opts)
{
    mqtt__pb pb;
    uint8_t flags = 0;
    int will;
    int has_user;
    int has_pass;
    size_t cid_len;

    if (!out || !opts || !opts->client_id)
        return MQTT_ERR_INVALID;
    cid_len = strlen(opts->client_id);
    if (cid_len > MQTT_MAX_STRING_LENGTH)
        return MQTT_ERR_TOO_LARGE;
    if (!mqtt_utf8_validate(opts->client_id, cid_len))
        return MQTT_ERR_INVALID;
    if (cid_len == 0 && !opts->clean_session)
        return MQTT_ERR_INVALID; /* [MQTT-3.1.3-7] */

    will = (opts->will_topic != NULL);
    has_user = (opts->username != NULL);
    has_pass = (opts->password != NULL);
    if (has_pass && !has_user)
        return MQTT_ERR_INVALID; /* [MQTT-3.1.2-22] */
    if (!will) {
        if (opts->will_qos != 0 || opts->will_retain != 0 ||
            opts->will_payload != NULL || opts->will_payload_len != 0)
            return MQTT_ERR_INVALID;
    } else {
        size_t wt_len = strlen(opts->will_topic);
        if (wt_len > MQTT_MAX_STRING_LENGTH ||
            !mqtt_topic_name_valid(opts->will_topic, wt_len))
            return MQTT_ERR_INVALID;
        if (opts->will_qos > 2)
            return MQTT_ERR_INVALID;
        if (opts->will_payload_len > MQTT_MAX_STRING_LENGTH)
            return MQTT_ERR_TOO_LARGE;
        if (opts->will_payload_len > 0 && !opts->will_payload)
            return MQTT_ERR_INVALID;
    }
    if (has_user) {
        size_t un_len = strlen(opts->username);
        if (un_len > MQTT_MAX_STRING_LENGTH ||
            !mqtt_utf8_validate(opts->username, un_len))
            return MQTT_ERR_INVALID;
    }
    if (has_pass && opts->password_len > MQTT_MAX_STRING_LENGTH)
        return MQTT_ERR_TOO_LARGE;

    if (opts->clean_session)
        flags = (uint8_t)(flags | 0x02u);
    if (will) {
        flags = (uint8_t)(flags | 0x04u);
        flags = (uint8_t)(flags | (uint8_t)(opts->will_qos << 3));
        if (opts->will_retain)
            flags = (uint8_t)(flags | 0x20u);
    }
    if (has_pass)
        flags = (uint8_t)(flags | 0x40u);
    if (has_user)
        flags = (uint8_t)(flags | 0x80u);

    if (mqtt__pb_begin(&pb, out, 0x10) != MQTT_OK)
        return out->error;

    /* Variable header: Protocol Name, Protocol Level, Connect Flags,
     * Keep Alive. */
    if (mqtt_buf_put_string(out, "MQTT", 4) != MQTT_OK ||
        mqtt_buf_put_u8(out, MQTT_VERSION_3_1_1) != MQTT_OK ||
        mqtt_buf_put_u8(out, flags) != MQTT_OK ||
        mqtt_buf_put_u16(out, opts->keep_alive) != MQTT_OK)
        return out->error;

    /* Payload, in the mandated order. */
    if (mqtt_buf_put_string(out, opts->client_id, cid_len) != MQTT_OK)
        return out->error;
    if (will) {
        if (mqtt_buf_put_string(out, opts->will_topic,
                                strlen(opts->will_topic)) != MQTT_OK ||
            mqtt_buf_put_binary(out, opts->will_payload,
                                opts->will_payload_len) != MQTT_OK)
            return out->error;
    }
    if (has_user) {
        if (mqtt_buf_put_string(out, opts->username,
                                strlen(opts->username)) != MQTT_OK)
            return out->error;
    }
    if (has_pass) {
        if (mqtt_buf_put_binary(out, opts->password,
                                opts->password_len) != MQTT_OK)
            return out->error;
    }
    return mqtt__pb_end(&pb);
}

int mqtt_packet_connack(mqtt_buf *out, uint8_t session_present,
                        uint8_t return_code)
{
    mqtt__pb pb;

    if (!out)
        return MQTT_ERR_INVALID;
    if (session_present > 1)
        return MQTT_ERR_INVALID;
    if (return_code != 0 && session_present != 0)
        return MQTT_ERR_INVALID; /* [MQTT-3.2.2-4] */
    if (mqtt__pb_begin(&pb, out, 0x20) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_u8(out, session_present) != MQTT_OK ||
        mqtt_buf_put_u8(out, return_code) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

int mqtt_packet_publish(mqtt_buf *out, const char *topic, size_t topic_len,
                        const void *payload, size_t payload_len, uint8_t qos,
                        uint8_t retain, uint8_t dup, uint16_t packet_id)
{
    mqtt__pb pb;
    uint8_t header;

    if (!out || !topic || !mqtt_topic_name_valid(topic, topic_len))
        return MQTT_ERR_INVALID;
    if (qos > 2 || retain > 1 || dup > 1)
        return MQTT_ERR_INVALID;
    if (qos == 0) {
        if (packet_id != 0 || dup != 0)
            return MQTT_ERR_INVALID;
    } else if (packet_id == 0) {
        return MQTT_ERR_INVALID;
    }
    if (payload_len > 0 && !payload)
        return MQTT_ERR_INVALID;

    header = (uint8_t)(0x30u | (uint8_t)(dup << 3) | (uint8_t)(qos << 1) |
                       retain);
    if (mqtt__pb_begin(&pb, out, header) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_string(out, topic, topic_len) != MQTT_OK)
        return out->error;
    if (qos > 0 && mqtt_buf_put_u16(out, packet_id) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_data(out, payload, payload_len) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

static int mqtt__packet_pid(mqtt_buf *out, uint8_t header, uint16_t packet_id)
{
    mqtt__pb pb;

    if (!out || packet_id == 0)
        return MQTT_ERR_INVALID;
    if (mqtt__pb_begin(&pb, out, header) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_u16(out, packet_id) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

int mqtt_packet_puback(mqtt_buf *out, uint16_t packet_id)
{
    return mqtt__packet_pid(out, 0x40, packet_id);
}

int mqtt_packet_pubrec(mqtt_buf *out, uint16_t packet_id)
{
    return mqtt__packet_pid(out, 0x50, packet_id);
}

int mqtt_packet_pubrel(mqtt_buf *out, uint16_t packet_id)
{
    return mqtt__packet_pid(out, 0x62, packet_id);
}

int mqtt_packet_pubcomp(mqtt_buf *out, uint16_t packet_id)
{
    return mqtt__packet_pid(out, 0x70, packet_id);
}

int mqtt_packet_unsuback(mqtt_buf *out, uint16_t packet_id)
{
    return mqtt__packet_pid(out, 0xB0, packet_id);
}

int mqtt_packet_subscribe(mqtt_buf *out, uint16_t packet_id,
                          const mqtt_subscription *subs, size_t count)
{
    mqtt__pb pb;
    size_t i;

    if (!out || packet_id == 0 || !subs || count == 0)
        return MQTT_ERR_INVALID;
    for (i = 0; i < count; i++) {
        size_t len;
        if (!subs[i].filter || subs[i].qos > 2)
            return MQTT_ERR_INVALID;
        len = strlen(subs[i].filter);
        if (!mqtt_topic_filter_valid(subs[i].filter, len))
            return MQTT_ERR_INVALID;
    }
    if (mqtt__pb_begin(&pb, out, 0x82) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_u16(out, packet_id) != MQTT_OK)
        return out->error;
    for (i = 0; i < count; i++) {
        if (mqtt_buf_put_string(out, subs[i].filter,
                                strlen(subs[i].filter)) != MQTT_OK ||
            mqtt_buf_put_u8(out, subs[i].qos) != MQTT_OK)
            return out->error;
    }
    return mqtt__pb_end(&pb);
}

int mqtt_packet_suback(mqtt_buf *out, uint16_t packet_id,
                       const uint8_t *return_codes, size_t count)
{
    mqtt__pb pb;
    size_t i;

    if (!out || packet_id == 0 || !return_codes || count == 0)
        return MQTT_ERR_INVALID;
    for (i = 0; i < count; i++) {
        uint8_t rc = return_codes[i];
        if (rc != MQTT_SUBACK_QOS0 && rc != MQTT_SUBACK_QOS1 &&
            rc != MQTT_SUBACK_QOS2 && rc != MQTT_SUBACK_FAILURE)
            return MQTT_ERR_INVALID;
    }
    if (mqtt__pb_begin(&pb, out, 0x90) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_u16(out, packet_id) != MQTT_OK)
        return out->error;
    for (i = 0; i < count; i++) {
        if (mqtt_buf_put_u8(out, return_codes[i]) != MQTT_OK)
            return out->error;
    }
    return mqtt__pb_end(&pb);
}

int mqtt_packet_unsubscribe(mqtt_buf *out, uint16_t packet_id,
                            const char *const *filters, size_t count)
{
    mqtt__pb pb;
    size_t i;

    if (!out || packet_id == 0 || !filters || count == 0)
        return MQTT_ERR_INVALID;
    for (i = 0; i < count; i++) {
        size_t len;
        if (!filters[i])
            return MQTT_ERR_INVALID;
        len = strlen(filters[i]);
        if (!mqtt_topic_filter_valid(filters[i], len))
            return MQTT_ERR_INVALID;
    }
    if (mqtt__pb_begin(&pb, out, 0xA2) != MQTT_OK)
        return out->error;
    if (mqtt_buf_put_u16(out, packet_id) != MQTT_OK)
        return out->error;
    for (i = 0; i < count; i++) {
        if (mqtt_buf_put_string(out, filters[i],
                                strlen(filters[i])) != MQTT_OK)
            return out->error;
    }
    return mqtt__pb_end(&pb);
}

int mqtt_packet_pingreq(mqtt_buf *out)
{
    mqtt__pb pb;
    if (!out)
        return MQTT_ERR_INVALID;
    if (mqtt__pb_begin(&pb, out, 0xC0) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

int mqtt_packet_pingresp(mqtt_buf *out)
{
    mqtt__pb pb;
    if (!out)
        return MQTT_ERR_INVALID;
    if (mqtt__pb_begin(&pb, out, 0xD0) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

int mqtt_packet_disconnect(mqtt_buf *out)
{
    mqtt__pb pb;
    if (!out)
        return MQTT_ERR_INVALID;
    if (mqtt__pb_begin(&pb, out, 0xE0) != MQTT_OK)
        return out->error;
    return mqtt__pb_end(&pb);
}

/* ---------------------------------------------------------------------- */
/* Packet decoders                                                        */
/* ---------------------------------------------------------------------- */

static int mqtt__read_u16(const uint8_t *p, size_t len, size_t *off,
                          uint16_t *v)
{
    if (!p || !off || !v || *off + 2u > len)
        return MQTT_ERR_INVALID;
    *v = (uint16_t)(((uint16_t)p[*off] << 8) | p[*off + 1u]);
    *off += 2u;
    return MQTT_OK;
}

static int mqtt__read_string(const uint8_t *p, size_t len, size_t *off,
                             const char **s, size_t *slen)
{
    uint16_t n;

    if (!p || !off || !s || !slen)
        return MQTT_ERR_INVALID;
    if (mqtt__read_u16(p, len, off, &n) != MQTT_OK)
        return MQTT_ERR_INVALID;
    if (*off + (size_t)n > len)
        return MQTT_ERR_INVALID;
    if (!mqtt_utf8_validate(p + *off, n))
        return MQTT_ERR_INVALID;
    *s = (const char *)(p + *off);
    *slen = n;
    *off += n;
    return MQTT_OK;
}

int mqtt_packet_decode_connack(const mqtt_packet *pkt, mqtt_connack *out)
{
    if (!pkt || !out || pkt->type != MQTT_PKT_CONNACK)
        return MQTT_ERR_INVALID;
    if (pkt->body_len != 2)
        return MQTT_ERR_INVALID;
    if ((pkt->body[0] & 0xFEu) != 0)
        return MQTT_ERR_INVALID;
    if (pkt->body[1] != 0 && (pkt->body[0] & 1u) != 0)
        return MQTT_ERR_INVALID;
    out->session_present = (uint8_t)(pkt->body[0] & 1u);
    out->return_code = pkt->body[1];
    return MQTT_OK;
}

int mqtt_packet_decode_publish(const mqtt_packet *pkt, mqtt_publish_view *out)
{
    size_t off = 0;
    const char *topic = NULL;
    size_t topic_len = 0;
    uint8_t qos;
    uint16_t pid = 0;

    if (!pkt || !out || pkt->type != MQTT_PKT_PUBLISH)
        return MQTT_ERR_INVALID;
    qos = (uint8_t)((pkt->flags >> 1) & 3u);
    if (qos == 3)
        return MQTT_ERR_INVALID;
    if (mqtt__read_string(pkt->body, pkt->body_len, &off, &topic,
                          &topic_len) != MQTT_OK)
        return MQTT_ERR_INVALID;
    if (!mqtt_topic_name_valid(topic, topic_len))
        return MQTT_ERR_INVALID;
    if (qos > 0) {
        if (mqtt__read_u16(pkt->body, pkt->body_len, &off, &pid) != MQTT_OK)
            return MQTT_ERR_INVALID;
        if (pid == 0)
            return MQTT_ERR_INVALID;
    }
    out->topic = topic;
    out->topic_len = topic_len;
    out->payload = pkt->body + off;
    out->payload_len = pkt->body_len - off;
    out->qos = qos;
    out->retain = (uint8_t)(pkt->flags & 1u);
    out->dup = (uint8_t)((pkt->flags >> 3) & 1u);
    out->packet_id = pid;
    return MQTT_OK;
}

int mqtt_packet_decode_pid(const mqtt_packet *pkt, uint16_t *pid)
{
    size_t off = 0;
    uint16_t v = 0;

    if (!pkt || !pid)
        return MQTT_ERR_INVALID;
    switch (pkt->type) {
    case MQTT_PKT_PUBACK:
    case MQTT_PKT_PUBREC:
    case MQTT_PKT_PUBREL:
    case MQTT_PKT_PUBCOMP:
    case MQTT_PKT_UNSUBACK:
        break;
    default:
        return MQTT_ERR_INVALID;
    }
    if (pkt->body_len != 2)
        return MQTT_ERR_INVALID;
    if (mqtt__read_u16(pkt->body, pkt->body_len, &off, &v) != MQTT_OK)
        return MQTT_ERR_INVALID;
    if (v == 0)
        return MQTT_ERR_INVALID;
    *pid = v;
    return MQTT_OK;
}

int mqtt_packet_decode_suback(const mqtt_packet *pkt, uint16_t *pid,
                              const uint8_t **codes, size_t *count)
{
    size_t off = 0;
    uint16_t v = 0;
    size_t n;
    size_t i;

    if (!pkt || pkt->type != MQTT_PKT_SUBACK || !pid || !codes || !count)
        return MQTT_ERR_INVALID;
    if (mqtt__read_u16(pkt->body, pkt->body_len, &off, &v) != MQTT_OK ||
        v == 0)
        return MQTT_ERR_INVALID;
    n = pkt->body_len - off;
    if (n == 0)
        return MQTT_ERR_INVALID;
    for (i = 0; i < n; i++) {
        uint8_t rc = pkt->body[off + i];
        if (rc != MQTT_SUBACK_QOS0 && rc != MQTT_SUBACK_QOS1 &&
            rc != MQTT_SUBACK_QOS2 && rc != MQTT_SUBACK_FAILURE)
            return MQTT_ERR_INVALID;
    }
    *pid = v;
    *codes = pkt->body + off;
    *count = n;
    return MQTT_OK;
}

int mqtt_packet_decode_subscribe(const mqtt_packet *pkt, uint16_t *pid,
                                 mqtt_subscription_view *views,
                                 size_t max_views, size_t *count)
{
    size_t off = 0;
    uint16_t v = 0;
    size_t n = 0;

    if (!pkt || pkt->type != MQTT_PKT_SUBSCRIBE || !pid || !views || !count)
        return MQTT_ERR_INVALID;
    if (mqtt__read_u16(pkt->body, pkt->body_len, &off, &v) != MQTT_OK ||
        v == 0)
        return MQTT_ERR_INVALID;
    while (off < pkt->body_len) {
        const char *filter = NULL;
        size_t flen = 0;
        uint8_t qos;

        if (n >= max_views)
            return MQTT_ERR_INVALID;
        if (mqtt__read_string(pkt->body, pkt->body_len, &off, &filter,
                              &flen) != MQTT_OK)
            return MQTT_ERR_INVALID;
        if (!mqtt_topic_filter_valid(filter, flen))
            return MQTT_ERR_INVALID;
        if (off >= pkt->body_len)
            return MQTT_ERR_INVALID;
        qos = pkt->body[off++];
        if (qos > 2)
            return MQTT_ERR_INVALID;
        views[n].filter = filter;
        views[n].filter_len = flen;
        views[n].qos = qos;
        n++;
    }
    if (n == 0)
        return MQTT_ERR_INVALID;
    *pid = v;
    *count = n;
    return MQTT_OK;
}

int mqtt_packet_decode_unsubscribe(const mqtt_packet *pkt, uint16_t *pid,
                                   mqtt_topic_filter_view *views,
                                   size_t max_views, size_t *count)
{
    size_t off = 0;
    uint16_t v = 0;
    size_t n = 0;

    if (!pkt || pkt->type != MQTT_PKT_UNSUBSCRIBE || !pid || !views ||
        !count)
        return MQTT_ERR_INVALID;
    if (mqtt__read_u16(pkt->body, pkt->body_len, &off, &v) != MQTT_OK ||
        v == 0)
        return MQTT_ERR_INVALID;
    while (off < pkt->body_len) {
        const char *filter = NULL;
        size_t flen = 0;

        if (n >= max_views)
            return MQTT_ERR_INVALID;
        if (mqtt__read_string(pkt->body, pkt->body_len, &off, &filter,
                              &flen) != MQTT_OK)
            return MQTT_ERR_INVALID;
        if (!mqtt_topic_filter_valid(filter, flen))
            return MQTT_ERR_INVALID;
        views[n].filter = filter;
        views[n].filter_len = flen;
        n++;
    }
    if (n == 0)
        return MQTT_ERR_INVALID;
    *pid = v;
    *count = n;
    return MQTT_OK;
}

/* ---------------------------------------------------------------------- */
/* Packet Identifier bitmap                                               */
/* ---------------------------------------------------------------------- */

static void mqtt__pid_clear_all(mqtt_client *c)
{
    memset(c->packet_id_used, 0, sizeof(c->packet_id_used));
}

static int mqtt__pid_is_used(const mqtt_client *c, uint16_t pid)
{
    unsigned idx = (unsigned)pid >> 3;
    uint8_t bit = (uint8_t)(1u << ((unsigned)pid & 7u));
    return (c->packet_id_used[idx] & bit) != 0;
}

static void mqtt__pid_mark(mqtt_client *c, uint16_t pid, int used)
{
    unsigned idx = (unsigned)pid >> 3;
    uint8_t bit = (uint8_t)(1u << ((unsigned)pid & 7u));
    if (used)
        c->packet_id_used[idx] = (uint8_t)(c->packet_id_used[idx] | bit);
    else
        c->packet_id_used[idx] = (uint8_t)(c->packet_id_used[idx] & ~bit);
}

static uint16_t mqtt__pid_alloc(mqtt_client *c)
{
    unsigned i;
    uint16_t start = c->next_packet_id ? c->next_packet_id : 1;

    for (i = 0; i < 65535u; i++) {
        uint16_t pid = (uint16_t)(((unsigned)start + i - 1u) % 65535u + 1u);
        if (!mqtt__pid_is_used(c, pid)) {
            mqtt__pid_mark(c, pid, 1);
            c->next_packet_id = (uint16_t)(pid == 65535u ? 1u : pid + 1u);
            return pid;
        }
    }
    return 0;
}

/* ---------------------------------------------------------------------- */
/* Client pending state                                                   */
/* ---------------------------------------------------------------------- */

static void mqtt__pending_free_all(mqtt_client *c)
{
    mqtt_pending *p = c->pending_head;
    while (p) {
        mqtt_pending *next = p->next;
        free(p->topic);
        free(p->payload);
        free(p);
        p = next;
    }
    c->pending_head = NULL;
    c->pending_tail = NULL;
}

static mqtt_pending *mqtt__pending_find(mqtt_client *c, uint16_t pid)
{
    mqtt_pending *p;
    for (p = c->pending_head; p; p = p->next) {
        if (p->packet_id == pid)
            return p;
    }
    return NULL;
}

static void mqtt__pending_remove(mqtt_client *c, uint16_t pid, int kind)
{
    mqtt_pending *p = c->pending_head;
    mqtt_pending *prev = NULL;

    while (p) {
        if (p->packet_id == pid && (kind < 0 || p->kind == (uint8_t)kind)) {
            if (prev)
                prev->next = p->next;
            else
                c->pending_head = p->next;
            if (c->pending_tail == p)
                c->pending_tail = prev;
            free(p->topic);
            free(p->payload);
            free(p);
            mqtt__pid_mark(c, pid, 0);
            return;
        }
        prev = p;
        p = p->next;
    }
}

static mqtt_pending *mqtt__pending_append(mqtt_client *c, uint16_t pid,
                                          uint8_t kind, uint8_t qos,
                                          uint8_t retain, const char *topic,
                                          size_t topic_len,
                                          const void *payload,
                                          size_t payload_len)
{
    mqtt_pending *p = (mqtt_pending *)calloc(1, sizeof(*p));
    if (!p)
        return NULL;
    p->topic = (char *)malloc(topic_len + 1u);
    if (!p->topic) {
        free(p);
        return NULL;
    }
    memcpy(p->topic, topic, topic_len);
    p->topic[topic_len] = '\0';
    p->topic_len = topic_len;
    if (payload_len > 0) {
        p->payload = (uint8_t *)malloc(payload_len);
        if (!p->payload) {
            free(p->topic);
            free(p);
            return NULL;
        }
        memcpy(p->payload, payload, payload_len);
    }
    p->payload_len = payload_len;
    p->packet_id = pid;
    p->kind = kind;
    p->qos = qos;
    p->retain = retain;
    p->next = NULL;
    if (c->pending_tail)
        c->pending_tail->next = p;
    else
        c->pending_head = p;
    c->pending_tail = p;
    return p;
}

size_t mqtt_client_pending_count(const mqtt_client *c)
{
    const mqtt_pending *p;
    size_t n = 0;
    mqtt_client *m = (mqtt_client *)c;

    if (!c)
        return 0;
    if (mqtt__lock(m) != MQTT_OK)
        return 0;
    for (p = c->pending_head; p; p = p->next)
        n++;
    mqtt__unlock(m);
    return n;
}

/* Inbound QoS 2 packet identifiers. */
static int mqtt__in_qos2_contains(const mqtt_client *c, uint16_t pid)
{
    size_t i;
    for (i = 0; i < c->in_qos2_len; i++) {
        if (c->in_qos2[i] == pid)
            return 1;
    }
    return 0;
}

static int mqtt__in_qos2_add(mqtt_client *c, uint16_t pid)
{
    if (c->in_qos2_len == c->in_qos2_cap) {
        size_t cap = c->in_qos2_cap ? c->in_qos2_cap * 2u : 8u;
        uint16_t *p = (uint16_t *)realloc(c->in_qos2, cap * sizeof(*p));
        if (!p)
            return MQTT_ERR_NOMEM;
        c->in_qos2 = p;
        c->in_qos2_cap = cap;
    }
    c->in_qos2[c->in_qos2_len++] = pid;
    return MQTT_OK;
}

static void mqtt__in_qos2_remove(mqtt_client *c, uint16_t pid)
{
    size_t i;
    for (i = 0; i < c->in_qos2_len; i++) {
        if (c->in_qos2[i] == pid) {
            c->in_qos2[i] = c->in_qos2[c->in_qos2_len - 1u];
            c->in_qos2_len--;
            return;
        }
    }
}

static void mqtt__in_qos2_clear(mqtt_client *c)
{
    c->in_qos2_len = 0;
}

/* ---------------------------------------------------------------------- */
/* Socket helpers                                                         */
/* ---------------------------------------------------------------------- */

static void mqtt__close_fd(mqtt_client *c, int reason)
{
    int was_connected;

    if (!c)
        return;
    was_connected = c->connected;
    if (c->fd >= 0) {
        /* Wake any thread blocked in poll() on this socket. */
        (void)shutdown(c->fd, SHUT_RDWR);
        close(c->fd);
        c->fd = -1;
        c->connection_generation++;
    }
    c->connected = 0;
    c->ping_outstanding = 0;
    if (was_connected && c->cb.on_disconnect)
        c->cb.on_disconnect(c, reason, c->user);
}

static int mqtt__send_all(mqtt_client *c, const uint8_t *data, size_t len)
{
    size_t off = 0;

    if (!c || c->fd < 0)
        return MQTT_ERR_CLOSED;
    while (off < len) {
        ssize_t n;
#ifdef MSG_NOSIGNAL
        n = send(c->fd, data + off, len - off, MSG_NOSIGNAL);
#else
        n = send(c->fd, data + off, len - off, 0);
#endif
        if (n < 0) {
            if (errno == EINTR)
                continue;
            c->last_error = MQTT_ERR_IO;
            mqtt__close_fd(c, MQTT_DISCONNECT_IO);
            return MQTT_ERR_IO;
        }
        if (n == 0) {
            c->last_error = MQTT_ERR_IO;
            mqtt__close_fd(c, MQTT_DISCONNECT_IO);
            return MQTT_ERR_IO;
        }
        off += (size_t)n;
    }
    c->last_tx_ms = mqtt__now_ms();
    return MQTT_OK;
}

static int mqtt__send_buf(mqtt_client *c, const mqtt_buf *b)
{
    if (!c || !b || b->error != MQTT_OK)
        return b ? b->error : MQTT_ERR_INVALID;
    return mqtt__send_all(c, b->data, b->len);
}

/* Avoid process-wide SIGPIPE delivery on platforms that need SO_NOSIGPIPE
 * instead of MSG_NOSIGNAL.  Failure is harmless on platforms where the
 * option is not needed. */
static void mqtt__set_nosigpipe(int fd)
{
#ifdef SO_NOSIGPIPE
    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#else
    (void)fd;
#endif
}

static int mqtt__set_nonblocking(int fd, int nonblock)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0)
        return -1;
    if (nonblock)
        flags |= O_NONBLOCK;
    else
        flags &= ~O_NONBLOCK;
    return fcntl(fd, F_SETFL, flags);
}

static int mqtt__tcp_connect(const char *host, uint16_t port, int timeout_ms,
                             int *out_err)
{
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    struct addrinfo *rp;
    char portstr[16];
    int64_t deadline = 0;
    int fd = -1;
    int last_err = MQTT_ERR_IO;

    if (!host || !out_err)
        return -1;
    if (timeout_ms >= 0)
        deadline = mqtt__now_ms() + timeout_ms;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    snprintf(portstr, sizeof(portstr), "%u", (unsigned)port);

    if (getaddrinfo(host, portstr, &hints, &res) != 0) {
        *out_err = MQTT_ERR_IO;
        return -1;
    }

    for (rp = res; rp; rp = rp->ai_next) {
        int rc;
        int one = 1;

        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) {
            last_err = MQTT_ERR_IO;
            continue;
        }
        mqtt__set_nosigpipe(fd);
        (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        (void)setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
        if (mqtt__set_nonblocking(fd, 1) != 0) {
            close(fd);
            fd = -1;
            last_err = MQTT_ERR_IO;
            continue;
        }
        rc = connect(fd, rp->ai_addr, rp->ai_addrlen);
        if (rc != 0 && errno != EINPROGRESS) {
            close(fd);
            fd = -1;
            last_err = MQTT_ERR_IO;
            continue;
        }
        if (rc != 0) {
            struct pollfd pfd;
            int pr;
            int64_t wait_ms = -1;
            if (timeout_ms >= 0) {
                wait_ms = deadline - mqtt__now_ms();
                if (wait_ms < 0)
                    wait_ms = 0;
            }
            pfd.fd = fd;
            pfd.events = POLLOUT;
            pfd.revents = 0;
            do {
                pr = poll(&pfd, 1, (int)wait_ms);
            } while (pr < 0 && errno == EINTR);
            if (pr <= 0) {
                close(fd);
                fd = -1;
                last_err = (pr == 0) ? MQTT_ERR_TIMEOUT : MQTT_ERR_IO;
                if (pr == 0 && timeout_ms >= 0)
                    break; /* no point trying more addresses */
                continue;
            }
            {
                int soerr = 0;
                socklen_t slen = sizeof(soerr);
                if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) !=
                        0 ||
                    soerr != 0) {
                    close(fd);
                    fd = -1;
                    last_err = MQTT_ERR_IO;
                    continue;
                }
            }
        }
        if (mqtt__set_nonblocking(fd, 0) != 0) {
            close(fd);
            fd = -1;
            last_err = MQTT_ERR_IO;
            continue;
        }
        break;
    }
    freeaddrinfo(res);
    *out_err = last_err;
    return fd;
}

/* Grow the receive buffer. */
static int mqtt__rx_reserve(mqtt_client *c, size_t need)
{
    size_t cap;
    uint8_t *p;

    if (need > MQTT_MAX_PACKET_SIZE + 5u)
        return MQTT_ERR_TOO_LARGE;
    if (need <= c->rx_cap)
        return MQTT_OK;
    cap = c->rx_cap ? c->rx_cap : 4096u;
    while (cap < need) {
        if (cap > (SIZE_MAX / 2u)) {
            cap = need;
            break;
        }
        cap *= 2u;
    }
    if (cap > MQTT_MAX_PACKET_SIZE + 5u)
        cap = MQTT_MAX_PACKET_SIZE + 5u;
    p = (uint8_t *)realloc(c->rx, cap);
    if (!p)
        return MQTT_ERR_NOMEM;
    c->rx = p;
    c->rx_cap = cap;
    return MQTT_OK;
}

/* Read some bytes into the receive buffer.
 * Returns >0 bytes read, 0 on timeout, <0 on error/EOF (last_error set). */
static int mqtt__recv_into_rx(mqtt_client *c, int timeout_ms)
{
    struct pollfd pfd;
    int pr;
    ssize_t n;

    if (!c || c->fd < 0)
        return MQTT_ERR_CLOSED;
    if (c->rx_len >= c->rx_cap) {
        int rr = mqtt__rx_reserve(c, c->rx_cap + 1u);
        if (rr != MQTT_OK) {
            c->last_error = rr;
            return rr;
        }
    }
    if (c->rx_cap - c->rx_len < 1024u) {
        size_t want = c->rx_cap + 4096u;
        /* Near the protocol maximum the free tail may be small but still
         * sufficient; do not try to grow past the maximum buffer size. */
        if (want <= MQTT_MAX_PACKET_SIZE + 5u) {
            int rr = mqtt__rx_reserve(c, want);
            if (rr != MQTT_OK) {
                c->last_error = rr;
                return rr;
            }
        }
    }

    pfd.fd = c->fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    do {
        pr = poll(&pfd, 1, timeout_ms);
    } while (pr < 0 && errno == EINTR);
    if (pr < 0) {
        c->last_error = MQTT_ERR_IO;
        mqtt__close_fd(c, MQTT_DISCONNECT_IO);
        return MQTT_ERR_IO;
    }
    if (pr == 0)
        return 0;

    do {
        n = recv(c->fd, c->rx + c->rx_len, c->rx_cap - c->rx_len, 0);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        c->last_error = MQTT_ERR_IO;
        mqtt__close_fd(c, MQTT_DISCONNECT_IO);
        return MQTT_ERR_IO;
    }
    if (n == 0) {
        c->last_error = MQTT_ERR_CLOSED;
        mqtt__close_fd(c, MQTT_DISCONNECT_PEER);
        return MQTT_ERR_CLOSED;
    }
    c->rx_len += (size_t)n;
    c->last_rx_ms = mqtt__now_ms();
    return (int)n;
}

/* Receive whatever is currently available without blocking.  Used while the
 * client lock has been released for poll(), so other threads can publish or
 * disconnect concurrently.  Returns bytes read, 0 if nothing is available,
 * or a negative MQTT_ERR_* value. */
static int mqtt__recv_nowait(mqtt_client *c)
{
    ssize_t n;

    if (!c || c->fd < 0)
        return MQTT_ERR_CLOSED;
    if (c->rx_len >= c->rx_cap) {
        int rr = mqtt__rx_reserve(c, c->rx_cap + 1u);
        if (rr != MQTT_OK) {
            c->last_error = rr;
            return rr;
        }
    }
    if (c->rx_cap - c->rx_len < 1024u) {
        size_t want = c->rx_cap + 4096u;
        if (want <= MQTT_MAX_PACKET_SIZE + 5u) {
            int rr = mqtt__rx_reserve(c, want);
            if (rr != MQTT_OK) {
                c->last_error = rr;
                return rr;
            }
        }
    }
#ifdef MSG_DONTWAIT
    do {
        n = recv(c->fd, c->rx + c->rx_len, c->rx_cap - c->rx_len,
                 MSG_DONTWAIT);
    } while (n < 0 && errno == EINTR);
#else
    do {
        n = recv(c->fd, c->rx + c->rx_len, c->rx_cap - c->rx_len, 0);
    } while (n < 0 && errno == EINTR);
#endif
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        c->last_error = MQTT_ERR_IO;
        mqtt__close_fd(c, MQTT_DISCONNECT_IO);
        return MQTT_ERR_IO;
    }
    if (n == 0) {
        c->last_error = MQTT_ERR_CLOSED;
        mqtt__close_fd(c, MQTT_DISCONNECT_PEER);
        return MQTT_ERR_CLOSED;
    }
    c->rx_len += (size_t)n;
    c->last_rx_ms = mqtt__now_ms();
    return (int)n;
}

static void mqtt__rx_consume(mqtt_client *c, size_t n)
{
    if (!c || n == 0)
        return;
    if (n >= c->rx_len) {
        c->rx_len = 0;
        return;
    }
    memmove(c->rx, c->rx + n, c->rx_len - n);
    c->rx_len -= n;
}

/* Fetch the next complete packet from the receive buffer.
 * Returns 1 (packet), 0 (need more data), or a negative error. */
static int mqtt__next_packet(mqtt_client *c, mqtt_packet *pkt)
{
    size_t consumed = 0;
    int r = mqtt_packet_parse(c->rx, c->rx_len, pkt, &consumed);
    if (r == MQTT_PARSE_OK)
        return 1;
    if (r == MQTT_PARSE_INCOMPLETE)
        return 0;
    c->last_error = MQTT_ERR_PROTOCOL;
    mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
    return MQTT_ERR_PROTOCOL;
}

/* ---------------------------------------------------------------------- */
/* Handshake and callbacks                                                */
/* ---------------------------------------------------------------------- */

static int mqtt__reset_pids_and_mark_pending(mqtt_client *c)
{
    mqtt_pending *p;
    mqtt__pid_clear_all(c);
    for (p = c->pending_head; p; p = p->next) {
        if (p->packet_id != 0)
            mqtt__pid_mark(c, p->packet_id, 1);
    }
    return MQTT_OK;
}

static int mqtt__resend_pending(mqtt_client *c)
{
    mqtt_pending *p;
    mqtt_buf b;

    mqtt_buf_init(&b);
    for (p = c->pending_head; p; p = p->next) {
        int r;
        if (p->kind == 0) {
            r = mqtt_packet_publish(&b, p->topic, p->topic_len, p->payload,
                                    p->payload_len, p->qos, p->retain, 1,
                                    p->packet_id);
        } else {
            r = mqtt_packet_pubrel(&b, p->packet_id);
        }
        if (r != MQTT_OK) {
            mqtt_buf_free(&b);
            return r;
        }
        r = mqtt__send_buf(c, &b);
        if (r != MQTT_OK) {
            mqtt_buf_free(&b);
            return r;
        }
    }
    mqtt_buf_free(&b);
    return MQTT_OK;
}

static int mqtt__wait_connack(mqtt_client *c, int timeout_ms,
                              mqtt_connack *ack)
{
    int64_t deadline = 0;

    if (timeout_ms >= 0)
        deadline = mqtt__now_ms() + timeout_ms;

    for (;;) {
        mqtt_packet pkt;
        int r = mqtt__next_packet(c, &pkt);
        if (r < 0)
            return c->last_error ? c->last_error : MQTT_ERR_PROTOCOL;
        if (r > 0) {
            mqtt_connack ca;
            int dr;
            if (pkt.type != MQTT_PKT_CONNACK) {
                c->last_error = MQTT_ERR_PROTOCOL;
                mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
                return MQTT_ERR_PROTOCOL;
            }
            dr = mqtt_packet_decode_connack(&pkt, &ca);
            mqtt__rx_consume(c, pkt.total_len);
            if (dr != MQTT_OK) {
                c->last_error = MQTT_ERR_PROTOCOL;
                mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
                return MQTT_ERR_PROTOCOL;
            }
            *ack = ca;
            return MQTT_OK;
        }
        {
            int wait_ms = -1;
            int n;
            if (timeout_ms >= 0) {
                int64_t left = deadline - mqtt__now_ms();
                if (left < 0)
                    left = 0;
                wait_ms = (int)left;
            }
            n = mqtt__recv_into_rx(c, wait_ms);
            if (n < 0)
                return c->last_error;
            if (n == 0 && timeout_ms >= 0 && mqtt__now_ms() >= deadline) {
                c->last_error = MQTT_ERR_TIMEOUT;
                return MQTT_ERR_TIMEOUT;
            }
        }
    }
}

static int mqtt__handshake(mqtt_client *c, const mqtt_connect_options *opts,
                           int timeout_ms)
{
    mqtt_buf b;
    mqtt_connack ack;
    int r;

    if (!c || !opts || !opts->client_id)
        return MQTT_ERR_INVALID;
    if (c->fd < 0)
        return MQTT_ERR_CLOSED;

    c->last_error = MQTT_OK;
    c->connect_return_code = 0;
    c->clean_session = opts->clean_session ? 1u : 0u;
    c->keep_alive = opts->keep_alive;
    c->rx_len = 0;
    c->ping_outstanding = 0;

    if (c->clean_session) {
        /* A clean session discards all previous state [MQTT-3.1.2-6]. */
        mqtt__pending_free_all(c);
        mqtt__in_qos2_clear(c);
    }
    mqtt__reset_pids_and_mark_pending(c);

    mqtt_buf_init(&b);
    r = mqtt_packet_connect(&b, opts);
    if (r != MQTT_OK) {
        mqtt_buf_free(&b);
        c->last_error = r;
        mqtt__close_fd(c, MQTT_DISCONNECT_USER);
        return r;
    }
    r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    if (r != MQTT_OK)
        return r;

    memset(&ack, 0, sizeof(ack));
    r = mqtt__wait_connack(c, timeout_ms, &ack);
    if (r != MQTT_OK) {
        if (c->fd >= 0 && r != MQTT_ERR_TIMEOUT)
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
        else if (c->fd >= 0 && r == MQTT_ERR_TIMEOUT)
            mqtt__close_fd(c, MQTT_DISCONNECT_IO);
        return r;
    }

    if (ack.return_code != 0) {
        c->connect_return_code = ack.return_code;
        c->last_error = MQTT_ERR_REFUSED;
        mqtt__close_fd(c, MQTT_DISCONNECT_PEER);
        return MQTT_ERR_REFUSED;
    }

    c->connected = 1;
    c->connection_generation++;
    c->last_tx_ms = mqtt__now_ms();
    c->last_rx_ms = c->last_tx_ms;
    if (c->cb.on_connack)
        c->cb.on_connack(c, &ack, c->user);

    if (!c->clean_session) {
        r = mqtt__resend_pending(c);
        if (r != MQTT_OK)
            return r;
    }
    return MQTT_OK;
}

/* ---------------------------------------------------------------------- */
/* Incoming packet handling                                               */
/* ---------------------------------------------------------------------- */

static int mqtt__send_ack(mqtt_client *c, int type, uint16_t pid)
{
    mqtt_buf b;
    int r;
    mqtt_buf_init(&b);
    switch (type) {
    case MQTT_PKT_PUBACK: r = mqtt_packet_puback(&b, pid); break;
    case MQTT_PKT_PUBREC: r = mqtt_packet_pubrec(&b, pid); break;
    case MQTT_PKT_PUBREL: r = mqtt_packet_pubrel(&b, pid); break;
    case MQTT_PKT_PUBCOMP: r = mqtt_packet_pubcomp(&b, pid); break;
    default: r = MQTT_ERR_INVALID; break;
    }
    if (r == MQTT_OK)
        r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    return r;
}

static int mqtt__handle_publish(mqtt_client *c, const mqtt_packet *pkt)
{
    mqtt_publish_view v;
    int deliver = 1;
    int r;

    if (mqtt_packet_decode_publish(pkt, &v) != MQTT_OK) {
        c->last_error = MQTT_ERR_PROTOCOL;
        mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
        return MQTT_ERR_PROTOCOL;
    }

    if (v.qos == 2) {
        if (mqtt__in_qos2_contains(c, v.packet_id)) {
            deliver = 0;
        } else {
            r = mqtt__in_qos2_add(c, v.packet_id);
            if (r != MQTT_OK) {
                c->last_error = r;
                return r;
            }
        }
        /* Always acknowledge; a duplicate PUBLISH gets a PUBREC too. */
        r = mqtt__send_ack(c, MQTT_PKT_PUBREC, v.packet_id);
        if (r != MQTT_OK)
            return r;
    }

    if (deliver && c->cb.on_message) {
        mqtt_message msg;
        msg.topic = v.topic;
        msg.topic_len = v.topic_len;
        msg.payload = v.payload;
        msg.payload_len = v.payload_len;
        msg.qos = v.qos;
        msg.retain = v.retain;
        msg.dup = v.dup;
        msg.packet_id = v.packet_id;
        c->cb.on_message(c, &msg, c->user);
    }

    if (v.qos == 1) {
        r = mqtt__send_ack(c, MQTT_PKT_PUBACK, v.packet_id);
        if (r != MQTT_OK)
            return r;
    }
    return MQTT_OK;
}

static int mqtt__handle_packet(mqtt_client *c, const mqtt_packet *pkt)
{
    uint16_t pid = 0;

    switch (pkt->type) {
    case MQTT_PKT_PUBLISH:
        return mqtt__handle_publish(c, pkt);

    case MQTT_PKT_PUBACK: {
        mqtt_pending *p;
        if (mqtt_packet_decode_pid(pkt, &pid) != MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        p = mqtt__pending_find(c, pid);
        if (!p)
            return MQTT_OK; /* late/duplicate acknowledgement: ignore */
        if (p->kind != 0 || p->qos != 1) {
            /* PUBACK is only valid for a QoS 1 PUBLISH. */
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        mqtt__pending_remove(c, pid, 0);
        if (c->cb.on_puback)
            c->cb.on_puback(c, pid, c->user);
        return MQTT_OK;
    }

    case MQTT_PKT_PUBREC: {
        mqtt_pending *p;
        if (mqtt_packet_decode_pid(pkt, &pid) != MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        p = mqtt__pending_find(c, pid);
        if (!p)
            return MQTT_OK; /* late/duplicate acknowledgement: ignore */
        if (p->qos != 2) {
            /* PUBREC is only valid for a QoS 2 PUBLISH. */
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        if (c->cb.on_pubrec)
            c->cb.on_pubrec(c, pid, c->user);
        if (p->kind == 0) {
            /* QoS 2 flow: send PUBREL and wait for PUBCOMP. */
            free(p->topic);
            p->topic = NULL;
            p->topic_len = 0;
            free(p->payload);
            p->payload = NULL;
            p->payload_len = 0;
            p->kind = 1;
            return mqtt__send_ack(c, MQTT_PKT_PUBREL, pid);
        }
        if (p->kind == 1)
            return mqtt__send_ack(c, MQTT_PKT_PUBREL, pid);
        c->last_error = MQTT_ERR_PROTOCOL;
        mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
        return MQTT_ERR_PROTOCOL;
    }

    case MQTT_PKT_PUBREL:
        if (mqtt_packet_decode_pid(pkt, &pid) != MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        mqtt__in_qos2_remove(c, pid);
        if (c->cb.on_pubrel)
            c->cb.on_pubrel(c, pid, c->user);
        return mqtt__send_ack(c, MQTT_PKT_PUBCOMP, pid);

    case MQTT_PKT_PUBCOMP: {
        mqtt_pending *p;
        if (mqtt_packet_decode_pid(pkt, &pid) != MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        p = mqtt__pending_find(c, pid);
        if (!p)
            return MQTT_OK; /* late/duplicate acknowledgement: ignore */
        if (p->qos != 2 || p->kind != 1) {
            /* PUBCOMP is only valid after our PUBREL. */
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        mqtt__pending_remove(c, pid, 1);
        if (c->cb.on_pubcomp)
            c->cb.on_pubcomp(c, pid, c->user);
        return MQTT_OK;
    }

    case MQTT_PKT_SUBACK: {
        const uint8_t *codes = NULL;
        size_t count = 0;
        if (mqtt_packet_decode_suback(pkt, &pid, &codes, &count) !=
            MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        mqtt__pid_mark(c, pid, 0);
        if (c->cb.on_suback)
            c->cb.on_suback(c, pid, codes, count, c->user);
        return MQTT_OK;
    }

    case MQTT_PKT_UNSUBACK:
        if (mqtt_packet_decode_pid(pkt, &pid) != MQTT_OK) {
            c->last_error = MQTT_ERR_PROTOCOL;
            mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
            return MQTT_ERR_PROTOCOL;
        }
        mqtt__pid_mark(c, pid, 0);
        if (c->cb.on_unsuback)
            c->cb.on_unsuback(c, pid, c->user);
        return MQTT_OK;

    case MQTT_PKT_PINGRESP:
        c->ping_outstanding = 0;
        if (c->cb.on_pingresp)
            c->cb.on_pingresp(c, c->user);
        return MQTT_OK;

    case MQTT_PKT_CONNACK:
    case MQTT_PKT_CONNECT:
    case MQTT_PKT_SUBSCRIBE:
    case MQTT_PKT_UNSUBSCRIBE:
    case MQTT_PKT_PINGREQ:
    case MQTT_PKT_DISCONNECT:
    default:
        /* The first and only CONNACK is consumed during the handshake; any
         * other server-to-client packet not listed as valid here is a
         * protocol violation for an MQTT client. */
        c->last_error = MQTT_ERR_PROTOCOL;
        mqtt__close_fd(c, MQTT_DISCONNECT_PROTOCOL);
        return MQTT_ERR_PROTOCOL;
    }
}

/* ---------------------------------------------------------------------- */
/* Keep alive                                                             */
/* ---------------------------------------------------------------------- */

static int mqtt__keepalive_due_ms(const mqtt_client *c)
{
    int64_t now;
    int64_t interval;

    if (!c || !c->connected || c->keep_alive == 0)
        return -1;
    now = mqtt__now_ms();
    interval = (int64_t)c->keep_alive * 1000;
    if (c->ping_outstanding) {
        int64_t left = interval - (now - c->ping_sent_ms);
        return left <= 0 ? 0 : (int)left;
    }
    {
        int64_t left = interval - (now - c->last_tx_ms);
        return left <= 0 ? 0 : (int)left;
    }
}

static int mqtt__keepalive_tick(mqtt_client *c)
{
    int64_t now;
    int64_t interval;

    if (!c || !c->connected || c->keep_alive == 0)
        return MQTT_OK;
    now = mqtt__now_ms();
    interval = (int64_t)c->keep_alive * 1000;
    if (c->ping_outstanding) {
        if (now - c->ping_sent_ms >= interval) {
            c->last_error = MQTT_ERR_TIMEOUT;
            mqtt__close_fd(c, MQTT_DISCONNECT_KEEPALIVE);
            return MQTT_ERR_TIMEOUT;
        }
        return MQTT_OK;
    }
    if (now - c->last_tx_ms >= interval) {
        mqtt_buf b;
        int r;
        mqtt_buf_init(&b);
        r = mqtt_packet_pingreq(&b);
        if (r == MQTT_OK)
            r = mqtt__send_buf(c, &b);
        mqtt_buf_free(&b);
        if (r != MQTT_OK)
            return r;
        c->ping_outstanding = 1;
        c->ping_sent_ms = mqtt__now_ms();
    }
    return MQTT_OK;
}

/* ---------------------------------------------------------------------- */
/* Public client API                                                      */
/* ---------------------------------------------------------------------- */

int mqtt_client_init(mqtt_client *c, const mqtt_callbacks *cb, void *user)
{
    pthread_mutexattr_t attr;

    if (!c)
        return MQTT_ERR_INVALID;
    memset(c, 0, sizeof(*c));
    c->fd = -1;
    if (pthread_mutexattr_init(&attr) != 0) {
        c->last_error = MQTT_ERR;
        return MQTT_ERR;
    }
    /* Recursive is required so callbacks may call back into the client. */
    if (pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_RECURSIVE) != 0) {
        (void)pthread_mutexattr_destroy(&attr);
        c->last_error = MQTT_ERR;
        return MQTT_ERR;
    }
    if (pthread_mutex_init(&c->lock, &attr) != 0) {
        (void)pthread_mutexattr_destroy(&attr);
        c->last_error = MQTT_ERR;
        return MQTT_ERR;
    }
    (void)pthread_mutexattr_destroy(&attr);
    c->lock_initialized = 1;
    if (cb)
        c->cb = *cb;
    c->user = user;
    return MQTT_OK;
}

void mqtt_client_destroy(mqtt_client *c)
{
    int had_lock;

    if (!c)
        return;
    /* A zero-initialized (but never initialized) client has no resources.
     * This also makes a second destroy() harmless. */
    if (!c->lock_initialized)
        return;
    had_lock = c->lock_initialized;
    if (had_lock)
        (void)pthread_mutex_lock(&c->lock);
    if (c->fd >= 0) {
        close(c->fd);
        c->fd = -1;
    }
    c->connected = 0;
    free(c->rx);
    c->rx = NULL;
    c->rx_len = 0;
    c->rx_cap = 0;
    mqtt__pending_free_all(c);
    free(c->in_qos2);
    c->in_qos2 = NULL;
    c->in_qos2_len = 0;
    c->in_qos2_cap = 0;
    if (had_lock) {
        (void)pthread_mutex_unlock(&c->lock);
        (void)pthread_mutex_destroy(&c->lock);
        c->lock_initialized = 0;
    }
}

static int mqtt__connect_fd_locked(mqtt_client *c, int fd,
                                   const mqtt_connect_options *opts,
                                   int timeout_ms)
{
    int r;

    if (!c || fd < 0)
        return MQTT_ERR_INVALID;
    if (!opts || !opts->client_id) {
        close(fd); /* ownership was transferred to the client */
        return MQTT_ERR_INVALID;
    }
    if (c->fd >= 0) {
        int was = c->connected;
        (void)shutdown(c->fd, SHUT_RDWR);
        close(c->fd);
        c->fd = -1;
        c->connected = 0;
        c->ping_outstanding = 0;
        c->connection_generation++;
        if (was && c->cb.on_disconnect)
            c->cb.on_disconnect(c, MQTT_DISCONNECT_USER, c->user);
    }
    c->fd = fd;
    c->connected = 0;
    (void)mqtt__set_nonblocking(fd, 0);
    mqtt__set_nosigpipe(fd);
    r = mqtt__handshake(c, opts, timeout_ms);
    if (r != MQTT_OK && c->fd >= 0)
        mqtt__close_fd(c, MQTT_DISCONNECT_IO);
    return r;
}

static int mqtt__connect_tcp_locked(mqtt_client *c, const char *host,
                                    uint16_t port,
                                    const mqtt_connect_options *opts,
                                    int timeout_ms)
{
    int err = MQTT_ERR_IO;
    int fd;

    if (!c || !host || !opts || !opts->client_id)
        return MQTT_ERR_INVALID;
    fd = mqtt__tcp_connect(host, port, timeout_ms, &err);
    if (fd < 0) {
        c->last_error = err;
        return err;
    }
    return mqtt__connect_fd_locked(c, fd, opts, timeout_ms);
}

static int mqtt__disconnect_locked(mqtt_client *c, int send_disconnect)
{
    int r = MQTT_OK;

    if (!c)
        return MQTT_ERR_INVALID;
    if (send_disconnect && c->fd >= 0) {
        mqtt_buf b;
        mqtt_buf_init(&b);
        if (mqtt_packet_disconnect(&b) == MQTT_OK)
            r = mqtt__send_buf(c, &b);
        mqtt_buf_free(&b);
    }
    if (c->fd >= 0)
        mqtt__close_fd(c, MQTT_DISCONNECT_USER);
    if (c->clean_session) {
        mqtt__pending_free_all(c);
        mqtt__in_qos2_clear(c);
    }
    return r;
}

static int mqtt__publish_locked(mqtt_client *c, const char *topic,
                                const void *payload, size_t payload_len,
                                uint8_t qos, uint8_t retain,
                                uint16_t *packet_id_out)
{
    mqtt_buf b;
    uint16_t pid = 0;
    mqtt_pending *p = NULL;
    size_t topic_len;
    int r;

    if (!c || !topic || qos > 2 || retain > 1)
        return MQTT_ERR_INVALID;
    if (!c->connected || c->fd < 0)
        return MQTT_ERR_STATE;
    topic_len = strlen(topic);
    if (qos > 0) {
        pid = mqtt__pid_alloc(c);
        if (pid == 0)
            return MQTT_ERR_STATE;
    }

    mqtt_buf_init(&b);
    r = mqtt_packet_publish(&b, topic, topic_len, payload, payload_len, qos,
                            retain, 0, pid);
    if (r != MQTT_OK) {
        mqtt_buf_free(&b);
        if (pid)
            mqtt__pid_mark(c, pid, 0);
        return r;
    }

    if (qos > 0) {
        p = mqtt__pending_append(c, pid, 0, qos, retain, topic, topic_len,
                                 payload, payload_len);
        if (!p) {
            mqtt_buf_free(&b);
            mqtt__pid_mark(c, pid, 0);
            return MQTT_ERR_NOMEM;
        }
    }

    r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    if (r != MQTT_OK) {
        if (qos > 0)
            mqtt__pending_remove(c, pid, -1);
        return r;
    }
    if (packet_id_out)
        *packet_id_out = pid;
    return MQTT_OK;
}

static int mqtt__subscribe_locked(mqtt_client *c,
                                  const mqtt_subscription *subs,
                                  size_t count, uint16_t *packet_id_out)
{
    mqtt_buf b;
    uint16_t pid;
    int r;

    if (!c || !subs || count == 0)
        return MQTT_ERR_INVALID;
    if (!c->connected || c->fd < 0)
        return MQTT_ERR_STATE;
    pid = mqtt__pid_alloc(c);
    if (pid == 0)
        return MQTT_ERR_STATE;

    mqtt_buf_init(&b);
    r = mqtt_packet_subscribe(&b, pid, subs, count);
    if (r == MQTT_OK)
        r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    if (r != MQTT_OK) {
        mqtt__pid_mark(c, pid, 0);
        return r;
    }
    if (packet_id_out)
        *packet_id_out = pid;
    return MQTT_OK;
}

static int mqtt__unsubscribe_locked(mqtt_client *c,
                                    const char *const *filters,
                                    size_t count, uint16_t *packet_id_out)
{
    mqtt_buf b;
    uint16_t pid;
    int r;

    if (!c || !filters || count == 0)
        return MQTT_ERR_INVALID;
    if (!c->connected || c->fd < 0)
        return MQTT_ERR_STATE;
    pid = mqtt__pid_alloc(c);
    if (pid == 0)
        return MQTT_ERR_STATE;

    mqtt_buf_init(&b);
    r = mqtt_packet_unsubscribe(&b, pid, filters, count);
    if (r == MQTT_OK)
        r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    if (r != MQTT_OK) {
        mqtt__pid_mark(c, pid, 0);
        return r;
    }
    if (packet_id_out)
        *packet_id_out = pid;
    return MQTT_OK;
}

static int mqtt__ping_locked(mqtt_client *c)
{
    mqtt_buf b;
    int r;

    if (!c || !c->connected || c->fd < 0)
        return MQTT_ERR_STATE;
    mqtt_buf_init(&b);
    r = mqtt_packet_pingreq(&b);
    if (r == MQTT_OK)
        r = mqtt__send_buf(c, &b);
    mqtt_buf_free(&b);
    if (r == MQTT_OK) {
        c->ping_outstanding = 1;
        c->ping_sent_ms = mqtt__now_ms();
    }
    return r;
}

static int mqtt__poll_locked(mqtt_client *c, int timeout_ms)
{
    int64_t deadline = 0;
    int processed = 0;

    if (!c || !c->connected || c->fd < 0)
        return MQTT_ERR_STATE;
    if (timeout_ms >= 0)
        deadline = mqtt__now_ms() + timeout_ms;

    for (;;) {
        int r = mqtt__keepalive_tick(c);
        if (r != MQTT_OK)
            return r;

        for (;;) {
            mqtt_packet pkt;
            int nr = mqtt__next_packet(c, &pkt);
            if (nr < 0)
                return c->last_error ? c->last_error : MQTT_ERR_PROTOCOL;
            if (nr == 0)
                break;
            r = mqtt__handle_packet(c, &pkt);
            mqtt__rx_consume(c, pkt.total_len);
            if (r != MQTT_OK)
                return r;
            processed++;
        }
        if (processed > 0)
            return processed;

        if (timeout_ms == 0) {
            int n = mqtt__recv_nowait(c);
            if (n < 0)
                return n;
            if (n == 0)
                return 0;
            continue;
        }

        {
            int64_t now = mqtt__now_ms();
            int wait_ms;
            int due;
            int n;
            int fd = c->fd;
            uint32_t generation = c->connection_generation;
            int pr;
            struct pollfd pfd;

            if (timeout_ms > 0 && now >= deadline)
                return 0;
            if (timeout_ms < 0)
                wait_ms = -1;
            else {
                int64_t left = deadline - now;
                if (left > INT_MAX)
                    left = INT_MAX;
                wait_ms = (int)left;
            }
            due = mqtt__keepalive_due_ms(c);
            if (due >= 0 && (wait_ms < 0 || due < wait_ms))
                wait_ms = due;

            /* Use bounded slices even for an infinite timeout.  This lets
             * the poller notice a concurrent close/reconnect promptly, even
             * in the unlikely event that the old file descriptor number was
             * reused by another socket. */
            if (wait_ms < 0 || wait_ms > 1000)
                wait_ms = 1000;

            /* Wait for readability without holding the client lock, so other
             * threads may publish, ping or disconnect this client. */
            pfd.fd = fd;
            pfd.events = POLLIN;
            pfd.revents = 0;
            mqtt__unlock(c);
            do {
                pr = poll(&pfd, 1, wait_ms);
            } while (pr < 0 && errno == EINTR);
            mqtt__lock(c);

            if (!c->connected || c->fd != fd ||
                c->connection_generation != generation)
                return MQTT_ERR_CLOSED;
            if (pr < 0) {
                c->last_error = MQTT_ERR_IO;
                mqtt__close_fd(c, MQTT_DISCONNECT_IO);
                return MQTT_ERR_IO;
            }
            if (pr == 0)
                continue;
            n = mqtt__recv_nowait(c);
            if (n < 0)
                return n;
            /* n == 0: another polling thread consumed the data; wait again. */
        }
    }
}

/* Locking wrappers: every public operation on a client is serialized by the
 * client's recursive mutex. */

int mqtt_client_connect_tcp(mqtt_client *c, const char *host, uint16_t port,
                            const mqtt_connect_options *opts,
                            int timeout_ms)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__connect_tcp_locked(c, host, port, opts, timeout_ms);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_connect_fd(mqtt_client *c, int fd,
                           const mqtt_connect_options *opts, int timeout_ms)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__connect_fd_locked(c, fd, opts, timeout_ms);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_disconnect(mqtt_client *c, int send_disconnect)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__disconnect_locked(c, send_disconnect);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_publish(mqtt_client *c, const char *topic,
                        const void *payload, size_t payload_len, uint8_t qos,
                        uint8_t retain, uint16_t *packet_id_out)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__publish_locked(c, topic, payload, payload_len, qos, retain,
                             packet_id_out);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_subscribe(mqtt_client *c, const mqtt_subscription *subs,
                          size_t count, uint16_t *packet_id_out)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__subscribe_locked(c, subs, count, packet_id_out);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_unsubscribe(mqtt_client *c, const char *const *filters,
                            size_t count, uint16_t *packet_id_out)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__unsubscribe_locked(c, filters, count, packet_id_out);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_ping(mqtt_client *c)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__ping_locked(c);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_poll(mqtt_client *c, int timeout_ms)
{
    int r = mqtt__lock(c);
    if (r != MQTT_OK)
        return r;
    r = mqtt__poll_locked(c, timeout_ms);
    mqtt__unlock(c);
    return r;
}

int mqtt_client_loop(mqtt_client *c, int poll_timeout_ms)
{
    if (!c)
        return MQTT_ERR_INVALID;
    for (;;) {
        int r = mqtt__lock(c);
        int connected;
        if (r != MQTT_OK)
            return r;
        connected = c->connected;
        mqtt__unlock(c);
        if (!connected)
            return MQTT_OK;
        r = mqtt_client_poll(c, poll_timeout_ms);
        if (r == MQTT_ERR_STATE)
            return MQTT_OK;
        if (r < 0)
            return r;
    }
}

int mqtt_client_is_connected(const mqtt_client *c)
{
    mqtt_client *m = (mqtt_client *)c;
    int connected;
    if (!c)
        return 0;
    if (mqtt__lock(m) != MQTT_OK)
        return 0;
    connected = c->connected && c->fd >= 0;
    mqtt__unlock(m);
    return connected;
}

int mqtt_client_last_error(const mqtt_client *c)
{
    mqtt_client *m = (mqtt_client *)c;
    int err;
    if (!c)
        return MQTT_ERR_INVALID;
    if (mqtt__lock(m) != MQTT_OK)
        return MQTT_ERR_STATE;
    err = c->last_error;
    mqtt__unlock(m);
    return err;
}

#endif /* MQTT_IMPLEMENTATION_ONCE */
#endif /* MQTT_IMPLEMENTATION */