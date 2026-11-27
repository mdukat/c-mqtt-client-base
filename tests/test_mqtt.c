/*
 * SPDX-License-Identifier: MIT
 *
 * Tests for mqtt.h, driven by the examples and normative statements of
 * MQTT Version 3.1.1 (OASIS Standard, 29 October 2014).
 */

#define MQTT_IMPLEMENTATION
#include "../mqtt.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

static int g_checks;
static int g_failures;

#define CHECK(cond)                                                          \
    do {                                                                     \
        g_checks++;                                                          \
        if (!(cond)) {                                                       \
            g_failures++;                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);  \
        }                                                                    \
    } while (0)

static void dump_hex(const char *label, const uint8_t *p, size_t n)
{
    size_t i;
    fprintf(stderr, "  %s (%zu):", label, n);
    for (i = 0; i < n; i++)
        fprintf(stderr, " %02X", p[i]);
    fprintf(stderr, "\n");
}

static void check_bytes_line(int line, const char *what, const uint8_t *got,
                             const uint8_t *expected, size_t n)
{
    g_checks++;
    if (memcmp(got, expected, n) != 0) {
        g_failures++;
        fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, line, what);
        dump_hex("got     ", got, n);
        dump_hex("expected", expected, n);
    }
}

#define CHECK_BYTES(got, expected, n) \
    check_bytes_line(__LINE__, #got, (got), (expected), (n))

static void check_bytes_buf_line(int line, const char *what,
                                 const mqtt_buf *b, const uint8_t *expected,
                                 size_t n)
{
    g_checks++;
    if (b->len != n || memcmp(b->data, expected, n) != 0) {
        g_failures++;
        fprintf(stderr, "FAIL %s:%d: %s (len %zu, expected %zu)\n", __FILE__,
                line, what, b->len, n);
        dump_hex("got     ", b->data, b->len);
        dump_hex("expected", expected, n);
    }
}

#define CHECK_BUF(b, expected, n) \
    check_bytes_buf_line(__LINE__, #b, (b), (expected), (n))

/* ---------------------------------------------------------------------- */
/* Test context and callbacks                                             */
/* ---------------------------------------------------------------------- */

typedef struct test_ctx {
    int connack_count;
    mqtt_connack connack;
    int message_count;
    char last_topic[256];
    size_t last_topic_len;
    uint8_t last_payload[512];
    size_t last_payload_len;
    uint8_t last_qos;
    uint8_t last_retain;
    uint8_t last_dup;
    uint16_t last_msg_pid;
    int puback_count;
    uint16_t last_puback;
    int pubrec_count;
    uint16_t last_pubrec;
    int pubrel_count;
    uint16_t last_pubrel;
    int pubcomp_count;
    uint16_t last_pubcomp;
    int suback_count;
    uint16_t last_suback_pid;
    uint8_t last_suback_codes[16];
    size_t last_suback_n;
    int unsuback_count;
    uint16_t last_unsuback;
    int pingresp_count;
    int disconnect_count;
    int last_reason;
    int reentrant_publish;
    int reentrant_done;
    mqtt_client *client;
} test_ctx;

static void cb_connack(mqtt_client *c, const mqtt_connack *ack, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->connack_count++;
    ctx->connack = *ack;
}

static void cb_message(mqtt_client *c, const mqtt_message *msg, void *user)
{
    test_ctx *ctx = (test_ctx *)user;

    ctx->message_count++;
    ctx->last_topic_len = msg->topic_len;
    if (msg->topic_len < sizeof(ctx->last_topic)) {
        memcpy(ctx->last_topic, msg->topic, msg->topic_len);
        ctx->last_topic[msg->topic_len] = '\0';
    }
    ctx->last_payload_len = msg->payload_len;
    if (msg->payload_len <= sizeof(ctx->last_payload))
        memcpy(ctx->last_payload, msg->payload, msg->payload_len);
    ctx->last_qos = msg->qos;
    ctx->last_retain = msg->retain;
    ctx->last_dup = msg->dup;
    ctx->last_msg_pid = msg->packet_id;

    /* Exercise recursive locking: publish from inside a callback. */
    if (ctx->reentrant_publish && !ctx->reentrant_done) {
        ctx->reentrant_done = 1;
        CHECK(mqtt_client_publish(c, "reply/topic", "ok", 2, 0, 0, NULL) ==
              MQTT_OK);
    }
}

static void cb_puback(mqtt_client *c, uint16_t pid, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->puback_count++;
    ctx->last_puback = pid;
}

static void cb_pubrec(mqtt_client *c, uint16_t pid, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->pubrec_count++;
    ctx->last_pubrec = pid;
}

static void cb_pubrel(mqtt_client *c, uint16_t pid, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->pubrel_count++;
    ctx->last_pubrel = pid;
}

static void cb_pubcomp(mqtt_client *c, uint16_t pid, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->pubcomp_count++;
    ctx->last_pubcomp = pid;
}

static void cb_suback(mqtt_client *c, uint16_t pid, const uint8_t *codes,
                      size_t count, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->suback_count++;
    ctx->last_suback_pid = pid;
    ctx->last_suback_n = count;
    if (count > sizeof(ctx->last_suback_codes))
        count = sizeof(ctx->last_suback_codes);
    memcpy(ctx->last_suback_codes, codes, count);
}

static void cb_unsuback(mqtt_client *c, uint16_t pid, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->unsuback_count++;
    ctx->last_unsuback = pid;
}

static void cb_pingresp(mqtt_client *c, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->pingresp_count++;
}

static void cb_disconnect(mqtt_client *c, int reason, void *user)
{
    test_ctx *ctx = (test_ctx *)user;
    (void)c;
    ctx->disconnect_count++;
    ctx->last_reason = reason;
}

static mqtt_callbacks make_callbacks(void)
{
    mqtt_callbacks cb;
    memset(&cb, 0, sizeof(cb));
    cb.on_connack = cb_connack;
    cb.on_message = cb_message;
    cb.on_puback = cb_puback;
    cb.on_pubrec = cb_pubrec;
    cb.on_pubrel = cb_pubrel;
    cb.on_pubcomp = cb_pubcomp;
    cb.on_suback = cb_suback;
    cb.on_unsuback = cb_unsuback;
    cb.on_pingresp = cb_pingresp;
    cb.on_disconnect = cb_disconnect;
    return cb;
}

/* ---------------------------------------------------------------------- */
/* Example 1.5.3.1: UTF-8 encoded string                                  */
/* ---------------------------------------------------------------------- */

static void test_utf8_example(void)
{
    /* "A" followed by U+2A6D4 = 00 05 41 F0 AA 9B 94 (Figure 1.2). */
    static const uint8_t expected[] = {0x00, 0x05, 0x41, 0xF0,
                                       0xAA, 0x9B, 0x94};
    static const char s[] = "A\xF0\xAA\x9B\x94";
    static const uint8_t bom[] = {0xEF, 0xBB, 0xBF};
    mqtt_buf b;

    mqtt_buf_init(&b);
    CHECK(mqtt_utf8_validate(s, 5) == 1);
    CHECK(mqtt_buf_put_string(&b, s, 5) == MQTT_OK);
    CHECK_BUF(&b, expected, sizeof(expected));
    mqtt_buf_free(&b);

    CHECK(mqtt_utf8_validate(bom, sizeof(bom)) == 1); /* U+FEFF is valid */
    CHECK(mqtt_utf8_validate("\x00", 1) == 0);        /* [MQTT-1.5.3-2] */
    CHECK(mqtt_utf8_validate("\x80", 1) == 0);
    CHECK(mqtt_utf8_validate("\xC0\x80", 2) == 0);       /* overlong */
    CHECK(mqtt_utf8_validate("\xED\xA0\x80", 3) == 0);   /* surrogate */
    CHECK(mqtt_utf8_validate("\xF4\x90\x80\x80", 4) == 0); /* > U+10FFFF */
    CHECK(mqtt_utf8_validate("\xE2\x82", 2) == 0);       /* truncated */

    mqtt_buf_init(&b);
    CHECK(mqtt_buf_put_string(&b, "a\x00b", 3) != MQTT_OK);
    mqtt_buf_free(&b);
}

/* ---------------------------------------------------------------------- */
/* Section 2.2.3: Remaining Length and Table 2.4                          */
/* ---------------------------------------------------------------------- */

struct rl_case {
    uint32_t value;
    uint8_t bytes[4];
    size_t n;
};

static void test_remaining_length_examples(void)
{
    static const struct rl_case cases[] = {
        {0u, {0x00, 0, 0, 0}, 1},
        {64u, {0x40, 0, 0, 0}, 1},
        {127u, {0x7F, 0, 0, 0}, 1},
        {128u, {0x80, 0x01, 0, 0}, 2},
        {321u, {0xC1, 0x02, 0, 0}, 2},
        {16383u, {0xFF, 0x7F, 0, 0}, 2},
        {16384u, {0x80, 0x80, 0x01, 0}, 3},
        {2097151u, {0xFF, 0xFF, 0x7F, 0}, 3},
        {2097152u, {0x80, 0x80, 0x80, 0x01}, 4},
        {268435455u, {0xFF, 0xFF, 0xFF, 0x7F}, 4},
    };
    size_t i;

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        uint8_t out[4] = {0, 0, 0, 0};
        uint32_t value = 0;
        size_t consumed = 0;
        int n = mqtt_remaining_length_encode(cases[i].value, out);
        g_checks++;
        if (n != (int)cases[i].n ||
            memcmp(out, cases[i].bytes, cases[i].n) != 0) {
            g_failures++;
            fprintf(stderr, "FAIL remaining length encode %u\n",
                    (unsigned)cases[i].value);
            dump_hex("got     ", out, (size_t)(n < 0 ? 0 : n));
            dump_hex("expected", cases[i].bytes, cases[i].n);
        }
        CHECK(mqtt_remaining_length_decode(cases[i].bytes, cases[i].n,
                                           &value, &consumed) == 1);
        CHECK(value == cases[i].value);
        CHECK(consumed == cases[i].n);
    }

    {
        uint8_t out[4];
        uint32_t value;
        size_t consumed;
        static const uint8_t incomplete[] = {0x80};
        static const uint8_t too_long[] = {0xFF, 0xFF, 0xFF, 0xFF, 0x7F};
        CHECK(mqtt_remaining_length_encode(268435456u, out) == -1);
        CHECK(mqtt_remaining_length_decode(incomplete, 1, &value,
                                           &consumed) == 0);
        CHECK(mqtt_remaining_length_decode(too_long, sizeof(too_long), &value,
                                           &consumed) == -1);
    }
}

/* ---------------------------------------------------------------------- */
/* Table 2.1 and fixed headers                                            */
/* ---------------------------------------------------------------------- */

static void test_packet_type_headers(void)
{
    mqtt_buf b;
    mqtt_connect_options opts;
    mqtt_subscription sub;
    const char *filter = "t";
    uint8_t code = MQTT_SUBACK_QOS1;

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "c";
    opts.clean_session = 1;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x10);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x20);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 0, 0, 0, 0) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x30);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 1, 0, 0, 1) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x32);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 2, 1, 1, 1) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x3D); /* DUP=1, QoS=2, RETAIN=1 */
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, 1) == MQTT_OK && b.data != NULL && b.data[0] == 0x40);
    CHECK(b.data != NULL && b.data[1] == 0x02);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, 1) == MQTT_OK && b.data != NULL && b.data[0] == 0x50);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrel(&b, 1) == MQTT_OK && b.data != NULL && b.data[0] == 0x62);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubcomp(&b, 1) == MQTT_OK && b.data != NULL && b.data[0] == 0x70);
    mqtt_buf_free(&b);

    sub.filter = "t";
    sub.qos = 1;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_subscribe(&b, 1, &sub, 1) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x82);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_suback(&b, 1, &code, 1) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0x90);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsubscribe(&b, 1, &filter, 1) == MQTT_OK);
    CHECK(b.data != NULL && b.data[0] == 0xA2);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsuback(&b, 1) == MQTT_OK && b.data != NULL && b.data[0] == 0xB0);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingreq(&b) == MQTT_OK && b.data != NULL && b.data[0] == 0xC0);
    CHECK(b.data != NULL && b.len == 2 && b.data[1] == 0x00);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingresp(&b) == MQTT_OK && b.data != NULL && b.data[0] == 0xD0);
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_disconnect(&b) == MQTT_OK && b.data != NULL && b.data[0] == 0xE0);
    mqtt_buf_free(&b);
}

/* ---------------------------------------------------------------------- */
/* Figure 3.6: CONNECT variable header non-normative example              */
/* ---------------------------------------------------------------------- */

static void test_connect_variable_header_example(void)
{
    static const uint8_t expected_vh[] = {
        0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xCE, 0x00, 0x0A};
    static const uint8_t expected_full[] = {
        0x10, 0x19, 0x00, 0x04, 'M', 'Q', 'T', 'T', 0x04, 0xCE,
        0x00, 0x0A, 0x00, 0x01, 'A', 0x00, 0x01, 'w', 0x00, 0x01,
        'm', 0x00, 0x01, 'u', 0x00, 0x01, 'p'};
    mqtt_connect_options opts;
    mqtt_buf b;

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "A";
    opts.clean_session = 1;
    opts.keep_alive = 10;
    opts.will_topic = "w";
    opts.will_payload = "m";
    opts.will_payload_len = 1;
    opts.will_qos = 1;
    opts.will_retain = 0;
    opts.username = "u";
    opts.password = "p";
    opts.password_len = 1;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_OK);
    CHECK(b.len >= 2 + sizeof(expected_vh));
    CHECK_BYTES(b.data + 2, expected_vh, sizeof(expected_vh));
    CHECK_BUF(&b, expected_full, sizeof(expected_full));
    mqtt_buf_free(&b);

    /* No Will and no credentials: flags = CleanSession only. */
    memset(&opts, 0, sizeof(opts));
    opts.client_id = "A";
    opts.clean_session = 1;
    opts.keep_alive = 60;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_OK);
    CHECK(b.len > 12);
    CHECK(b.data != NULL && b.data[9] == 0x02); /* body[7]: Connect Flags */
    CHECK(b.data != NULL && b.data[10] == 0x00 && b.data[11] == 0x3C); /* Keep Alive */
    mqtt_buf_free(&b);

    /* Invalid combinations required to be rejected. */
    memset(&opts, 0, sizeof(opts));
    opts.client_id = "A";
    opts.clean_session = 1;
    opts.password = "p";
    opts.password_len = 1;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "";
    opts.clean_session = 0;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "A";
    opts.clean_session = 1;
    opts.will_topic = "w";
    opts.will_qos = 3;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "A";
    opts.clean_session = 1;
    opts.will_topic = "w/#";
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connect(&b, &opts) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);
}

/* ---------------------------------------------------------------------- */
/* Table 3.3 / Figure 3.11: PUBLISH variable header                       */
/* ---------------------------------------------------------------------- */

static void test_publish_examples(void)
{
    static const uint8_t expected_ab[] = {
        0x32, 0x07, 0x00, 0x03, 'a', '/', 'b', 0x00, 0x0A};
    static const uint8_t expected_qos0_retain[] = {
        0x31, 0x07, 0x00, 0x03, 'a', '/', 'b', 'h', 'i'};
    static const uint8_t expected_1234[] = {
        0x32, 0x05, 0x00, 0x01, 't', 0x12, 0x34};
    mqtt_buf b;
    mqtt_packet pkt;
    mqtt_publish_view view;
    size_t used = 0;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, NULL, 0, 1, 0, 0, 10) ==
          MQTT_OK);
    CHECK_BUF(&b, expected_ab, sizeof(expected_ab));
    CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) == MQTT_PARSE_OK);
    CHECK(used == b.len);
    CHECK(mqtt_packet_decode_publish(&pkt, &view) == MQTT_OK);
    CHECK(view.topic_len == 3 && memcmp(view.topic, "a/b", 3) == 0);
    CHECK(view.packet_id == 10 && view.qos == 1);
    CHECK(view.payload_len == 0);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "hi", 2, 0, 1, 0, 0) ==
          MQTT_OK);
    CHECK_BUF(&b, expected_qos0_retain, sizeof(expected_qos0_retain));
    mqtt_buf_free(&b);

    /* Section 2.3.1 non-normative comment: Packet Identifier 0x1234. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 1, 0, 0, 0x1234) ==
          MQTT_OK);
    CHECK_BUF(&b, expected_1234, sizeof(expected_1234));
    CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&pkt, &view) == MQTT_OK);
    CHECK(view.packet_id == 0x1234);
    mqtt_buf_free(&b);

    /* Invalid PUBLISH arguments. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 0, 0, 0, 1) ==
          MQTT_ERR_INVALID); /* QoS 0 must not carry a packet id */
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 1, 0, 0, 0) ==
          MQTT_ERR_INVALID); /* QoS > 0 requires a packet id */
    CHECK(mqtt_packet_publish(&b, "t", 1, NULL, 0, 0, 0, 1, 0) ==
          MQTT_ERR_INVALID); /* DUP must be 0 for QoS 0 */
    CHECK(mqtt_packet_publish(&b, "a/#", 3, NULL, 0, 0, 0, 0, 0) ==
          MQTT_ERR_INVALID); /* wildcard in topic name */
    CHECK(mqtt_packet_publish(&b, "", 0, NULL, 0, 0, 0, 0, 0) ==
          MQTT_ERR_INVALID);
    mqtt_buf_free(&b);

    /* Parser rejects QoS = 3 and DUP=1 on QoS 0. */
    {
        static const uint8_t qos3[] = {0x36, 0x03, 0x00, 0x01, 't'};
        static const uint8_t qos0dup[] = {0x38, 0x03, 0x00, 0x01, 't'};
        static const uint8_t badrel[] = {0x60, 0x02, 0x00, 0x01};
        CHECK(mqtt_packet_parse(qos3, sizeof(qos3), &pkt, &used) ==
              MQTT_PARSE_ERROR);
        CHECK(mqtt_packet_parse(qos0dup, sizeof(qos0dup), &pkt, &used) ==
              MQTT_PARSE_ERROR);
        CHECK(mqtt_packet_parse(badrel, sizeof(badrel), &pkt, &used) ==
              MQTT_PARSE_ERROR);
    }
}

/* ---------------------------------------------------------------------- */
/* Figure 3.21 / 3.23 / Table 3.5: SUBSCRIBE                              */
/* ---------------------------------------------------------------------- */

static void test_subscribe_examples(void)
{
    static const uint8_t expected[] = {
        0x82, 0x0E, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b', 0x01,
        0x00, 0x03, 'c', '/', 'd', 0x02};
    static const uint8_t expected_suback[] = {
        0x90, 0x05, 0x00, 0x0A, 0x00, 0x02, 0x80};
    mqtt_subscription subs[2];
    mqtt_buf b;
    mqtt_packet pkt;
    mqtt_subscription_view views[4];
    uint16_t pid = 0;
    size_t count = 0;
    size_t used = 0;

    subs[0].filter = "a/b";
    subs[0].qos = 1;
    subs[1].filter = "c/d";
    subs[1].qos = 2;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_subscribe(&b, 10, subs, 2) == MQTT_OK);
    CHECK_BUF(&b, expected, sizeof(expected));
    CHECK(b.data != NULL && b.data[2] == 0x00 && b.data[3] == 0x0A); /* Figure 3.21 */
    CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_subscribe(&pkt, &pid, views, 4, &count) ==
          MQTT_OK);
    CHECK(pid == 10 && count == 2);
    CHECK(views[0].qos == 1 && views[1].qos == 2);
    CHECK(views[0].filter_len == 3 &&
          memcmp(views[0].filter, "a/b", 3) == 0);
    CHECK(views[1].filter_len == 3 &&
          memcmp(views[1].filter, "c/d", 3) == 0);
    mqtt_buf_free(&b);

    {
        uint8_t codes[] = {0, 2, 128};
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_suback(&b, 10, codes, 3) == MQTT_OK);
        CHECK_BUF(&b, expected_suback, sizeof(expected_suback));
        CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) ==
              MQTT_PARSE_OK);
        {
            const uint8_t *got_codes = NULL;
            size_t got_count = 0;
            CHECK(mqtt_packet_decode_suback(&pkt, &pid, &got_codes,
                                            &got_count) == MQTT_OK);
            CHECK(pid == 10 && got_count == 3);
            CHECK(got_codes[0] == 0 && got_codes[1] == 2 &&
                  got_codes[2] == 128);
        }
        mqtt_buf_free(&b);
    }

    /* Invalid SUBSCRIBE / SUBACK values. */
    {
        mqtt_subscription bad[1];
        static const uint8_t bad_code = 3;
        bad[0].filter = "sport/tennis#";
        bad[0].qos = 1;
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_subscribe(&b, 1, bad, 1) == MQTT_ERR_INVALID);
        bad[0].filter = "a/b";
        bad[0].qos = 3;
        CHECK(mqtt_packet_subscribe(&b, 1, bad, 1) == MQTT_ERR_INVALID);
        CHECK(mqtt_packet_subscribe(&b, 0, bad, 1) == MQTT_ERR_INVALID);
        CHECK(mqtt_packet_subscribe(&b, 1, bad, 0) == MQTT_ERR_INVALID);
        CHECK(mqtt_packet_suback(&b, 1, &bad_code, 1) == MQTT_ERR_INVALID);
        mqtt_buf_free(&b);
    }
}

/* ---------------------------------------------------------------------- */
/* Table 3.7 / Figure 3.30: UNSUBSCRIBE                                   */
/* ---------------------------------------------------------------------- */

static void test_unsubscribe_example(void)
{
    static const uint8_t expected[] = {
        0xA2, 0x0C, 0x00, 0x0A, 0x00, 0x03, 'a', '/', 'b',
        0x00, 0x03, 'c', '/', 'd'};
    static const uint8_t expected_unsuback[] = {0xB0, 0x02, 0x00, 0x0A};
    const char *filters[2] = {"a/b", "c/d"};
    mqtt_buf b;
    mqtt_packet pkt;
    mqtt_topic_filter_view views[4];
    uint16_t pid = 0;
    size_t count = 0;
    size_t used = 0;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsubscribe(&b, 10, filters, 2) == MQTT_OK);
    CHECK_BUF(&b, expected, sizeof(expected));
    CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_unsubscribe(&pkt, &pid, views, 4, &count) ==
          MQTT_OK);
    CHECK(pid == 10 && count == 2);
    CHECK(views[0].filter_len == 3 &&
          memcmp(views[0].filter, "a/b", 3) == 0);
    CHECK(views[1].filter_len == 3 &&
          memcmp(views[1].filter, "c/d", 3) == 0);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsuback(&b, 10) == MQTT_OK);
    CHECK_BUF(&b, expected_unsuback, sizeof(expected_unsuback));
    CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_pid(&pkt, &pid) == MQTT_OK && pid == 10);
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsubscribe(&b, 0, filters, 2) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_unsubscribe(&b, 1, filters, 0) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);
}

/* ---------------------------------------------------------------------- */
/* Section 3.4 - 3.7, 3.11 - 3.14: acknowledgement packets                 */
/* ---------------------------------------------------------------------- */

static void test_ack_examples(void)
{
    static const uint8_t puback[] = {0x40, 0x02, 0x00, 0x0A};
    static const uint8_t pubrec[] = {0x50, 0x02, 0x00, 0x0A};
    static const uint8_t pubrel[] = {0x62, 0x02, 0x00, 0x0A};
    static const uint8_t pubcomp[] = {0x70, 0x02, 0x00, 0x0A};
    static const uint8_t unsuback[] = {0xB0, 0x02, 0x00, 0x0A};
    static const uint8_t pingreq[] = {0xC0, 0x00};
    static const uint8_t pingresp[] = {0xD0, 0x00};
    static const uint8_t disconnect[] = {0xE0, 0x00};
    mqtt_buf b;
    uint16_t pid = 0;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, 10) == MQTT_OK && b.len == 4);
    CHECK_BUF(&b, puback, sizeof(puback));
    {
        mqtt_packet pkt;
        size_t used;
        CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) ==
              MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_pid(&pkt, &pid) == MQTT_OK && pid == 10);
    }
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, 10) == MQTT_OK);
    CHECK_BUF(&b, pubrec, sizeof(pubrec));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrel(&b, 10) == MQTT_OK);
    CHECK_BUF(&b, pubrel, sizeof(pubrel));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubcomp(&b, 10) == MQTT_OK);
    CHECK_BUF(&b, pubcomp, sizeof(pubcomp));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsuback(&b, 10) == MQTT_OK);
    CHECK_BUF(&b, unsuback, sizeof(unsuback));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingreq(&b) == MQTT_OK);
    CHECK_BUF(&b, pingreq, sizeof(pingreq));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingresp(&b) == MQTT_OK);
    CHECK_BUF(&b, pingresp, sizeof(pingresp));
    mqtt_buf_free(&b);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_disconnect(&b) == MQTT_OK);
    CHECK_BUF(&b, disconnect, sizeof(disconnect));
    mqtt_buf_free(&b);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, 0) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_pubrec(&b, 0) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_pubrel(&b, 0) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_pubcomp(&b, 0) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_unsuback(&b, 0) == MQTT_ERR_INVALID);
    mqtt_buf_free(&b);
}

/* ---------------------------------------------------------------------- */
/* Table 3.1: CONNACK return codes                                        */
/* ---------------------------------------------------------------------- */

static void test_connack_codes(void)
{
    uint8_t rc;
    for (rc = 0; rc <= 5; rc++) {
        mqtt_buf b;
        mqtt_packet pkt;
        mqtt_connack ack;
        size_t used = 0;
        memset(&ack, 0, sizeof(ack));
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_connack(&b, 0, rc) == MQTT_OK);
        CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) ==
              MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_connack(&pkt, &ack) == MQTT_OK);
        CHECK(ack.session_present == 0 && ack.return_code == rc);
        mqtt_buf_free(&b);
    }
    {
        static const uint8_t sp1[] = {0x20, 0x02, 0x01, 0x00};
        static const uint8_t bad_sp[] = {0x20, 0x02, 0x01, 0x01};
        static const uint8_t bad_reserved[] = {0x20, 0x02, 0x02, 0x00};
        mqtt_buf b;
        mqtt_packet pkt;
        mqtt_connack ack;
        size_t used = 0;
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_connack(&b, 1, 0) == MQTT_OK);
        CHECK_BUF(&b, sp1, sizeof(sp1));
        CHECK(mqtt_packet_parse(b.data, b.len, &pkt, &used) ==
              MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_connack(&pkt, &ack) == MQTT_OK);
        CHECK(ack.session_present == 1);
        mqtt_buf_free(&b);
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_connack(&b, 1, 1) == MQTT_ERR_INVALID);
        mqtt_buf_free(&b);
        CHECK(mqtt_packet_parse(bad_sp, sizeof(bad_sp), &pkt, &used) ==
              MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_connack(&pkt, &ack) == MQTT_ERR_INVALID);
        CHECK(mqtt_packet_parse(bad_reserved, sizeof(bad_reserved), &pkt,
                                &used) == MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_connack(&pkt, &ack) == MQTT_ERR_INVALID);
    }
}

/* ---------------------------------------------------------------------- */
/* Section 4.7: Topic matching examples                                   */
/* ---------------------------------------------------------------------- */

struct match_case {
    const char *filter;
    const char *topic;
    int expected;
};

static void test_topic_matching_examples(void)
{
    static const struct match_case cases[] = {
        /* 4.7.1.2 multi-level wildcard examples. */
        {"sport/tennis/player1/#", "sport/tennis/player1", 1},
        {"sport/tennis/player1/#", "sport/tennis/player1/ranking", 1},
        {"sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon",
         1},
        {"sport/#", "sport", 1},
        {"#", "sport/tennis/player1", 1},
        {"#", "a", 1},
        {"sport/tennis/#", "sport/tennis/player1", 1},
        {"sport/tennis/#", "sport/tennis/", 1},
        /* 4.7.1.3 single-level wildcard examples. */
        {"sport/tennis/+", "sport/tennis/player1", 1},
        {"sport/tennis/+", "sport/tennis/player2", 1},
        {"sport/tennis/+", "sport/tennis/player1/ranking", 0},
        {"sport/+", "sport", 0},
        {"sport/+", "sport/", 1},
        {"+", "sport", 1},
        {"+/tennis/#", "sport/tennis/player1", 1},
        {"sport/+/player1", "sport/tennis/player1", 1},
        {"+/+", "/finance", 1},
        {"/+", "/finance", 1},
        {"+", "/finance", 0},
        /* 4.7.2 topics beginning with '$'. */
        {"#", "$SYS/monitor/Clients", 0},
        {"+/monitor/Clients", "$SYS/monitor/Clients", 0},
        {"$SYS/#", "$SYS/", 1},
        {"$SYS/#", "$SYS/monitor/Clients", 1},
        {"$SYS/monitor/+", "$SYS/monitor/Clients", 1},
        {"$SYS/#", "$SYS", 1},
        {"#", "normal/topic", 1},
        /* 4.7.3 topic semantics. */
        {"ACCOUNTS", "Accounts", 0},
        {"Accounts payable", "Accounts payable", 1},
        {"/finance", "finance", 0},
        {"/", "/", 1},
        {"sport//player", "sport//player", 1},
        {"sport/+/player", "sport//player", 1},
        {"a/+/c", "a/b/c", 1},
        {"a/#", "a/b/c", 1},
        {"a/#", "a", 1},
    };
    size_t i;

    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
        int got = mqtt_topic_matches(cases[i].filter, cases[i].topic);
        g_checks++;
        if (got != cases[i].expected) {
            g_failures++;
            fprintf(stderr,
                    "FAIL topic match filter=\"%s\" topic=\"%s\": got %d "
                    "expected %d\n",
                    cases[i].filter, cases[i].topic, got,
                    cases[i].expected);
        }
    }

    /* Filter validity examples from 4.7.1.2 and 4.7.1.3. */
    CHECK(mqtt_topic_filter_valid("sport/tennis/#", 14) == 1);
    CHECK(mqtt_topic_filter_valid("#", 1) == 1);
    CHECK(mqtt_topic_filter_valid("sport/tennis#", 13) == 0);
    CHECK(mqtt_topic_filter_valid("sport/tennis/#/ranking", 21) == 0);
    CHECK(mqtt_topic_filter_valid("+", 1) == 1);
    CHECK(mqtt_topic_filter_valid("+/tennis/#", 10) == 1);
    CHECK(mqtt_topic_filter_valid("sport+", 6) == 0);
    CHECK(mqtt_topic_filter_valid("sport/+/player1", 15) == 1);
    CHECK(mqtt_topic_filter_valid("", 0) == 0);
    CHECK(mqtt_topic_name_valid("ACCOUNTS", 8) == 1);
    CHECK(mqtt_topic_name_valid("Accounts payable", 16) == 1);
    CHECK(mqtt_topic_name_valid("sport+", 6) == 0);
    CHECK(mqtt_topic_name_valid("a/#", 3) == 0);
    CHECK(mqtt_topic_name_valid("a\0b", 3) == 0);

    /* Section 3.8.4: delivery QoS is the minimum of published and granted. */
    CHECK(mqtt_qos_min(0, 1) == 0);
    CHECK(mqtt_qos_min(2, 1) == 1);
    CHECK(mqtt_qos_min(2, 0) == 0);
    CHECK(mqtt_qos_min(2, 2) == 2);
    CHECK(mqtt_qos_min(3, 1) == -1);
}

/* ---------------------------------------------------------------------- */
/* Parser robustness                                                      */
/* ---------------------------------------------------------------------- */

static void test_parser_robustness(void)
{
    mqtt_packet pkt;
    size_t used = 0;
    static const uint8_t empty[] = {0};
    static const uint8_t one[] = {0x10};
    static const uint8_t incomplete_rl[] = {0x10, 0x80};
    static const uint8_t reserved0[] = {0x00, 0x00};
    static const uint8_t reserved15[] = {0xF0, 0x00};
    static const uint8_t bad_connect_flags[] = {0x11, 0x00};
    static const uint8_t pubrel_bad_flags[] = {0x60, 0x02, 0x00, 0x01};
    static const uint8_t bad_utf8_publish[] = {
        0x30, 0x04, 0x00, 0x02, 0xC0, 0x80};
    static const uint8_t wildcard_publish[] = {
        0x30, 0x05, 0x00, 0x03, 'a', '/', '#'};
    static const uint8_t bad_connack_len[] = {0x20, 0x03, 0x00, 0x00, 0x00};
    static const uint8_t bad_suback[] = {0x90, 0x03, 0x00, 0x01, 0x03};
    static const uint8_t zero_pid_publish[] = {
        0x32, 0x05, 0x00, 0x01, 't', 0x00, 0x00};
    mqtt_publish_view view;
    mqtt_connack ack;
    uint16_t pid;
    const uint8_t *codes;
    size_t count;

    CHECK(mqtt_packet_parse(empty, 0, &pkt, &used) == MQTT_PARSE_INCOMPLETE);
    CHECK(mqtt_packet_parse(one, 1, &pkt, &used) == MQTT_PARSE_INCOMPLETE);
    CHECK(mqtt_packet_parse(incomplete_rl, 2, &pkt, &used) ==
          MQTT_PARSE_INCOMPLETE);
    CHECK(mqtt_packet_parse(reserved0, 2, &pkt, &used) == MQTT_PARSE_ERROR);
    CHECK(mqtt_packet_parse(reserved15, 2, &pkt, &used) == MQTT_PARSE_ERROR);
    CHECK(mqtt_packet_parse(bad_connect_flags, 2, &pkt, &used) ==
          MQTT_PARSE_ERROR);
    CHECK(mqtt_packet_parse(pubrel_bad_flags, sizeof(pubrel_bad_flags), &pkt,
                            &used) == MQTT_PARSE_ERROR);

    CHECK(mqtt_packet_parse(bad_utf8_publish, sizeof(bad_utf8_publish), &pkt,
                            &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&pkt, &view) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_parse(wildcard_publish, sizeof(wildcard_publish), &pkt,
                            &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&pkt, &view) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_parse(zero_pid_publish, sizeof(zero_pid_publish), &pkt,
                            &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&pkt, &view) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_parse(bad_connack_len, sizeof(bad_connack_len), &pkt,
                            &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_connack(&pkt, &ack) == MQTT_ERR_INVALID);
    CHECK(mqtt_packet_parse(bad_suback, sizeof(bad_suback), &pkt, &used) ==
          MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_suback(&pkt, &pid, &codes, &count) ==
          MQTT_ERR_INVALID);
}

/* ---------------------------------------------------------------------- */
/* TCP / socket helpers for flow tests                                    */
/* ---------------------------------------------------------------------- */

static int send_all_fd(int fd, const void *data, size_t len)
{
    const uint8_t *p = (const uint8_t *)data;
    while (len > 0) {
        ssize_t n = send(fd, p, len, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return 0;
        }
        if (n == 0)
            return 0;
        p += (size_t)n;
        len -= (size_t)n;
    }
    return 1;
}

static int read_exact_fd(int fd, void *data, size_t len)
{
    uint8_t *p = (uint8_t *)data;
    while (len > 0) {
        ssize_t n = recv(fd, p, len, 0);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return 0;
        }
        if (n == 0)
            return 0;
        p += (size_t)n;
        len -= (size_t)n;
    }
    return 1;
}

static int make_tcp_pair(int *cfd, int *sfd, uint16_t *port_out)
{
    int lfd;
    int cfd2;
    int sfd2;
    int one = 1;
    struct sockaddr_in addr;
    socklen_t alen;
    struct timeval tv;

    lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0)
        return 0;
    (void)setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(lfd, 1) != 0) {
        close(lfd);
        return 0;
    }
    alen = (socklen_t)sizeof(addr);
    if (getsockname(lfd, (struct sockaddr *)&addr, &alen) != 0) {
        close(lfd);
        return 0;
    }
    if (port_out)
        *port_out = ntohs(addr.sin_port);

    cfd2 = socket(AF_INET, SOCK_STREAM, 0);
    if (cfd2 < 0) {
        close(lfd);
        return 0;
    }
    if (connect(cfd2, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(cfd2);
        close(lfd);
        return 0;
    }
    sfd2 = accept(lfd, NULL, NULL);
    close(lfd);
    if (sfd2 < 0) {
        close(cfd2);
        return 0;
    }
    tv.tv_sec = 2;
    tv.tv_usec = 0;
    (void)setsockopt(sfd2, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    (void)setsockopt(sfd2, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    *cfd = cfd2;
    *sfd = sfd2;
    return 1;
}

static int read_packet_fd(int fd, uint8_t *out, size_t cap, size_t *out_len)
{
    uint8_t hdr;
    uint8_t rlb[4];
    size_t n = 0;
    uint32_t rl = 0;

    if (!read_exact_fd(fd, &hdr, 1))
        return 0;
    for (;;) {
        size_t used = 0;
        int r;
        if (n >= sizeof(rlb))
            return 0;
        if (!read_exact_fd(fd, &rlb[n], 1))
            return 0;
        n++;
        r = mqtt_remaining_length_decode(rlb, n, &rl, &used);
        if (r == 1)
            break;
        if (r < 0)
            return 0;
    }
    if ((size_t)rl + 1u + n > cap)
        return 0;
    out[0] = hdr;
    memcpy(out + 1, rlb, n);
    if (rl > 0 && !read_exact_fd(fd, out + 1u + n, rl))
        return 0;
    *out_len = 1u + n + rl;
    return 1;
}

static int send_buf_fd(int fd, const mqtt_buf *b)
{
    return b->error == MQTT_OK && send_all_fd(fd, b->data, b->len);
}

static int setup_connected(mqtt_client *c, test_ctx *ctx, int *sfd_out,
                           int clean_session, uint16_t keep_alive)
{
    int cfd = -1;
    int sfd = -1;
    mqtt_buf b;
    mqtt_callbacks cb;
    mqtt_connect_options opts;
    uint8_t pkt[512];
    size_t plen = 0;
    int r;

    memset(ctx, 0, sizeof(*ctx));
    if (!make_tcp_pair(&cfd, &sfd, NULL))
        return 0;

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);

    cb = make_callbacks();
    r = mqtt_client_init(c, &cb, ctx);
    if (r != MQTT_OK) {
        close(cfd);
        close(sfd);
        return 0;
    }
    ctx->client = c;

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "test-client";
    opts.clean_session = (uint8_t)(clean_session ? 1 : 0);
    opts.keep_alive = keep_alive;

    r = mqtt_client_connect_fd(c, cfd, &opts, 2000);
    if (r != MQTT_OK) {
        close(sfd);
        mqtt_client_destroy(c);
        return 0;
    }
    if (!read_packet_fd(sfd, pkt, sizeof(pkt), &plen) || pkt[0] != 0x10) {
        close(sfd);
        mqtt_client_destroy(c);
        return 0;
    }
    *sfd_out = sfd;
    return 1;
}

/* ---------------------------------------------------------------------- */
/* Network: CONNECT / CONNACK and DISCONNECT                              */
/* ---------------------------------------------------------------------- */

static void test_network_connect_disconnect(void)
{
    int cfd = -1;
    int sfd = -1;
    test_ctx ctx;
    mqtt_client c;
    mqtt_buf b;
    mqtt_callbacks cb;
    mqtt_connect_options opts;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    size_t used = 0;

    memset(&ctx, 0, sizeof(ctx));
    CHECK(make_tcp_pair(&cfd, &sfd, NULL));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);

    cb = make_callbacks();
    CHECK(mqtt_client_init(&c, &cb, &ctx) == MQTT_OK);
    ctx.client = &c;
    memset(&opts, 0, sizeof(opts));
    opts.client_id = "client-1";
    opts.clean_session = 1;
    opts.keep_alive = 60;

    CHECK(mqtt_client_connect_fd(&c, cfd, &opts, 2000) == MQTT_OK);
    CHECK(mqtt_client_is_connected(&c) == 1);
    CHECK(ctx.connack_count == 1 && ctx.connack.return_code == 0);
    CHECK(ctx.connack.session_present == 0);

    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(parsed.type == MQTT_PKT_CONNECT);
    CHECK(parsed.body_len >= 10);
    CHECK(parsed.body[0] == 0x00 && parsed.body[1] == 0x04);
    CHECK(memcmp(parsed.body + 2, "MQTT", 4) == 0);
    CHECK(parsed.body[6] == 0x04);
    CHECK(parsed.body[7] == 0x02); /* clean session */
    CHECK(parsed.body[8] == 0x00 && parsed.body[9] == 0x3C);
    CHECK(parsed.body_len > 12);
    CHECK(parsed.body[10] == 0x00 && parsed.body[11] == 0x08);
    CHECK(memcmp(parsed.body + 12, "client-1", 8) == 0);

    CHECK(mqtt_client_disconnect(&c, 1) == MQTT_OK);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(ctx.disconnect_count == 1 &&
          ctx.last_reason == MQTT_DISCONNECT_USER);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 2 && pkt[0] == 0xE0 && pkt[1] == 0x00);

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_connect_refused(void)
{
    int cfd = -1;
    int sfd = -1;
    test_ctx ctx;
    mqtt_client c;
    mqtt_buf b;
    mqtt_callbacks cb;
    mqtt_connect_options opts;

    memset(&ctx, 0, sizeof(ctx));
    CHECK(make_tcp_pair(&cfd, &sfd, NULL));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, MQTT_CONNACK_NOT_AUTHORIZED) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);

    cb = make_callbacks();
    CHECK(mqtt_client_init(&c, &cb, &ctx) == MQTT_OK);
    ctx.client = &c;
    memset(&opts, 0, sizeof(opts));
    opts.client_id = "refused";
    opts.clean_session = 1;

    CHECK(mqtt_client_connect_fd(&c, cfd, &opts, 2000) == MQTT_ERR_REFUSED);
    CHECK(c.connect_return_code == MQTT_CONNACK_NOT_AUTHORIZED);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(mqtt_client_last_error(&c) == MQTT_ERR_REFUSED);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: QoS 0/1/2 outgoing flows (Figures 4.1, 4.2, 4.3)              */
/* ---------------------------------------------------------------------- */

static void test_network_outgoing_qos0(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    mqtt_publish_view view;
    size_t used = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "a/b", "x", 1, 0, 0, NULL) == MQTT_OK);
    CHECK(mqtt_client_pending_count(&c) == 0);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(parsed.type == MQTT_PKT_PUBLISH);
    CHECK((parsed.flags >> 1 & 3) == 0);
    CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
    CHECK(view.topic_len == 3 && memcmp(view.topic, "a/b", 3) == 0);
    CHECK(view.payload_len == 1 && view.payload[0] == 'x');
    CHECK(mqtt_client_poll(&c, 0) == 0); /* QoS 0 has no response */

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_outgoing_qos1(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    mqtt_publish_view view;
    size_t used = 0;
    uint16_t pid = 0;
    mqtt_buf b;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "qos/one", "data", 4, 1, 0, &pid) ==
          MQTT_OK);
    CHECK(pid != 0);
    CHECK(mqtt_client_pending_count(&c) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
    CHECK(view.qos == 1 && view.packet_id == pid && view.dup == 0);
    CHECK(view.payload_len == 4 && memcmp(view.payload, "data", 4) == 0);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.puback_count == 1 && ctx.last_puback == pid);
    CHECK(mqtt_client_pending_count(&c) == 0);

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_outgoing_qos2(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    mqtt_publish_view view;
    size_t used = 0;
    uint16_t pid = 0;
    mqtt_buf b;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "qos/two", "data", 4, 2, 0, &pid) ==
          MQTT_OK);
    CHECK(pid != 0);
    CHECK(mqtt_client_pending_count(&c) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
    CHECK(view.qos == 2 && view.packet_id == pid);

    /* PUBREC -> PUBREL */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.pubrec_count == 1 && ctx.last_pubrec == pid);
    CHECK(mqtt_client_pending_count(&c) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(parsed.type == MQTT_PKT_PUBREL && parsed.flags == 2);
    {
        uint16_t rel_pid = 0;
        CHECK(mqtt_packet_decode_pid(&parsed, &rel_pid) == MQTT_OK);
        CHECK(rel_pid == pid);
    }

    /* Duplicate PUBREC causes PUBREL to be re-sent. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(pkt[0] == 0x62 && plen == 4 && pkt[2] == 0x00 &&
          pkt[3] == (uint8_t)(pid & 0xFF));

    /* PUBCOMP completes the flow. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubcomp(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.pubcomp_count == 1 && ctx.last_pubcomp == pid);
    CHECK(mqtt_client_pending_count(&c) == 0);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: mismatched and unknown acknowledgements                       */
/* ---------------------------------------------------------------------- */

static void test_network_mismatched_acks(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;
    uint16_t pid = 0;
    int r;

    /* PUBREC for a QoS 1 PUBLISH is a protocol violation. */
    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "bad/pubrec", "x", 1, 1, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    r = mqtt_client_poll(&c, 2000);
    CHECK(r == MQTT_ERR_PROTOCOL);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(ctx.disconnect_count == 1);
    CHECK(mqtt_client_last_error(&c) == MQTT_ERR_PROTOCOL);
    mqtt_client_destroy(&c);
    close(sfd);

    /* PUBACK for a QoS 2 PUBLISH is a protocol violation. */
    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "bad/puback", "x", 1, 2, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    r = mqtt_client_poll(&c, 2000);
    CHECK(r == MQTT_ERR_PROTOCOL);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(ctx.disconnect_count == 1);
    CHECK(mqtt_client_last_error(&c) == MQTT_ERR_PROTOCOL);
    mqtt_client_destroy(&c);
    close(sfd);

    /* PUBCOMP before PUBREC/PUBREL is a protocol violation. */
    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "bad/pubcomp", "x", 1, 1, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubcomp(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    r = mqtt_client_poll(&c, 2000);
    CHECK(r == MQTT_ERR_PROTOCOL);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(ctx.disconnect_count == 1);
    CHECK(mqtt_client_last_error(&c) == MQTT_ERR_PROTOCOL);
    mqtt_client_destroy(&c);
    close(sfd);

    /* An unknown/late PUBACK is ignored, not treated as a violation. */
    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, 59999) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    r = mqtt_client_poll(&c, 2000);
    CHECK(r == 1);
    CHECK(mqtt_client_is_connected(&c) == 1);
    CHECK(ctx.puback_count == 0);
    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: incoming PUBLISH and QoS acknowledgements                     */
/* ---------------------------------------------------------------------- */

static void test_network_incoming_messages(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));

    /* QoS 0: no response. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "zero", 4, 0, 1, 0, 0) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.message_count == 1);
    CHECK(ctx.last_topic_len == 3 && strcmp(ctx.last_topic, "a/b") == 0);
    CHECK(ctx.last_payload_len == 4 &&
          memcmp(ctx.last_payload, "zero", 4) == 0);
    CHECK(ctx.last_qos == 0 && ctx.last_retain == 1 &&
          ctx.last_msg_pid == 0);

    /* QoS 1: message then PUBACK. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "one", 3, 1, 0, 0, 42) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.message_count == 2 && ctx.last_qos == 1);
    CHECK(ctx.last_msg_pid == 42);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x40 && pkt[1] == 0x02 && pkt[2] == 0x00 &&
          pkt[3] == 42);

    /* QoS 2: PUBLISH -> PUBREC, then PUBREL -> PUBCOMP. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "two", 3, 2, 0, 0, 7) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.message_count == 3 && ctx.last_qos == 2 &&
          ctx.last_msg_pid == 7);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x50 && pkt[2] == 0x00 && pkt[3] == 7);

    /* Duplicate PUBLISH before PUBREL: acknowledged, not delivered again. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "two", 3, 2, 0, 1, 7) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.message_count == 3);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x50 && pkt[2] == 0x00 && pkt[3] == 7);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrel(&b, 7) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.pubrel_count == 1 && ctx.last_pubrel == 7);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x70 && pkt[2] == 0x00 && pkt[3] == 7);

    /* After PUBCOMP the same Packet Identifier is a new publication. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "a/b", 3, "again", 5, 2, 0, 0, 7) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.message_count == 4);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x50 && pkt[3] == 7);
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrel(&b, 7) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x70 && pkt[3] == 7);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: SUBSCRIBE / UNSUBSCRIBE                                       */
/* ---------------------------------------------------------------------- */

static void test_network_subscribe_unsubscribe(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    size_t used = 0;
    mqtt_subscription subs[2];
    const char *filters[2] = {"a/b", "c/d"};
    mqtt_subscription_view views[4];
    uint16_t pid = 0;
    uint16_t got_pid = 0;
    size_t count = 0;
    uint8_t codes[2] = {MQTT_SUBACK_QOS1, MQTT_SUBACK_FAILURE};

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    subs[0].filter = "a/b";
    subs[0].qos = 1;
    subs[1].filter = "c/d";
    subs[1].qos = 2;
    CHECK(mqtt_client_subscribe(&c, subs, 2, &pid) == MQTT_OK);
    CHECK(pid != 0);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(parsed.type == MQTT_PKT_SUBSCRIBE);
    CHECK(mqtt_packet_decode_subscribe(&parsed, &got_pid, views, 4,
                                       &count) == MQTT_OK);
    CHECK(got_pid == pid && count == 2);
    CHECK(views[0].qos == 1 && views[1].qos == 2);
    CHECK(memcmp(views[0].filter, "a/b", 3) == 0);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_suback(&b, pid, codes, 2) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.suback_count == 1 && ctx.last_suback_pid == pid);
    CHECK(ctx.last_suback_n == 2 && ctx.last_suback_codes[0] == 1 &&
          ctx.last_suback_codes[1] == 0x80);

    pid = 0;
    CHECK(mqtt_client_unsubscribe(&c, filters, 2, &pid) == MQTT_OK);
    CHECK(pid != 0);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(parsed.type == MQTT_PKT_UNSUBSCRIBE);
    {
        mqtt_topic_filter_view fviews[4];
        size_t fcount = 0;
        CHECK(mqtt_packet_decode_unsubscribe(&parsed, &got_pid, fviews, 4,
                                             &fcount) == MQTT_OK);
        CHECK(got_pid == pid && fcount == 2);
    }

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_unsuback(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.unsuback_count == 1 && ctx.last_unsuback == pid);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: PINGREQ / PINGRESP and keep alive                             */
/* ---------------------------------------------------------------------- */

static void test_network_ping_and_keepalive(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 1));
    CHECK(mqtt_client_ping(&c) == MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 2 && pkt[0] == 0xC0 && pkt[1] == 0x00);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingresp(&b) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.pingresp_count == 1);

    /* Force the keep-alive timer to be due, then poll: PINGREQ is sent. */
    c.last_tx_ms = mqtt__now_ms() - 2000;
    CHECK(mqtt_client_poll(&c, 0) == 0);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 2 && pkt[0] == 0xC0);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pingresp(&b) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.pingresp_count == 2);

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_keepalive_timeout(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 1));
    c.ping_outstanding = 1;
    c.ping_sent_ms = mqtt__now_ms() - 2000;
    CHECK(mqtt_client_poll(&c, 0) == MQTT_ERR_TIMEOUT);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(ctx.disconnect_count == 1 &&
          ctx.last_reason == MQTT_DISCONNECT_KEEPALIVE);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: retransmission on reconnect (section 4.4)                     */
/* ---------------------------------------------------------------------- */

static void test_network_retransmit_qos1(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    int cfd2 = -1;
    int sfd2 = -1;
    mqtt_buf b;
    mqtt_connect_options opts;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    mqtt_publish_view view;
    size_t used = 0;
    uint16_t pid = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 0, 0));
    CHECK(mqtt_client_publish(&c, "retry/one", "payload", 7, 1, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
    CHECK(view.dup == 0 && view.packet_id == pid);

    /* Close without a DISCONNECT packet; pending state must survive. */
    CHECK(mqtt_client_disconnect(&c, 0) == MQTT_OK);
    close(sfd);
    CHECK(mqtt_client_pending_count(&c) == 1);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "test-client";
    opts.clean_session = 0;
    opts.keep_alive = 0;
    CHECK(make_tcp_pair(&cfd2, &sfd2, NULL));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(send_buf_fd(sfd2, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_connect_fd(&c, cfd2, &opts, 2000) == MQTT_OK);

    CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
    CHECK(pkt[0] == 0x10); /* CONNECT */
    CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
    CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
    CHECK(view.dup == 1 && view.packet_id == pid && view.qos == 1);
    CHECK(view.payload_len == 7 &&
          memcmp(view.payload, "payload", 7) == 0);

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_puback(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd2, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(mqtt_client_pending_count(&c) == 0);

    mqtt_client_destroy(&c);
    close(sfd2);
}

static void test_network_retransmit_pubrel(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    int cfd2 = -1;
    int sfd2 = -1;
    mqtt_buf b;
    mqtt_connect_options opts;
    uint8_t pkt[512];
    size_t plen = 0;
    uint16_t pid = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 0, 0));
    CHECK(mqtt_client_publish(&c, "retry/two", "payload", 7, 2, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen)); /* PUBLISH */

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubrec(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen)); /* PUBREL */
    CHECK(pkt[0] == 0x62);

    CHECK(mqtt_client_disconnect(&c, 0) == MQTT_OK);
    close(sfd);
    CHECK(mqtt_client_pending_count(&c) == 1);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "test-client";
    opts.clean_session = 0;
    opts.keep_alive = 0;
    CHECK(make_tcp_pair(&cfd2, &sfd2, NULL));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(send_buf_fd(sfd2, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_connect_fd(&c, cfd2, &opts, 2000) == MQTT_OK);

    CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
    CHECK(pkt[0] == 0x10); /* CONNECT */
    CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
    CHECK(plen == 4 && pkt[0] == 0x62 && pkt[2] == (uint8_t)(pid >> 8) &&
          pkt[3] == (uint8_t)(pid & 0xFF));

    mqtt_buf_init(&b);
    CHECK(mqtt_packet_pubcomp(&b, pid) == MQTT_OK);
    CHECK(send_buf_fd(sfd2, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(mqtt_client_pending_count(&c) == 0);

    mqtt_client_destroy(&c);
    close(sfd2);
}

static void test_network_retransmit_order(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    int cfd2 = -1;
    int sfd2 = -1;
    mqtt_buf b;
    mqtt_connect_options opts;
    uint8_t pkt[512];
    size_t plen = 0;
    mqtt_packet parsed;
    mqtt_publish_view view;
    size_t used = 0;
    uint16_t pids[3];
    int i;

    CHECK(setup_connected(&c, &ctx, &sfd, 0, 0));
    for (i = 0; i < 3; i++) {
        char payload[8];
        int n = snprintf(payload, sizeof(payload), "m%d", i + 1);
        CHECK(mqtt_client_publish(&c, "order/test", payload, (size_t)n, 1,
                                  0, &pids[i]) == MQTT_OK);
        CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
        CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
        CHECK(view.packet_id == pids[i] && view.dup == 0);
    }
    CHECK(mqtt_client_pending_count(&c) == 3);
    CHECK(mqtt_client_disconnect(&c, 0) == MQTT_OK);
    close(sfd);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "test-client";
    opts.clean_session = 0;
    CHECK(make_tcp_pair(&cfd2, &sfd2, NULL));
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_connack(&b, 0, 0) == MQTT_OK);
    CHECK(send_buf_fd(sfd2, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_connect_fd(&c, cfd2, &opts, 2000) == MQTT_OK);

    CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
    CHECK(pkt[0] == 0x10);
    for (i = 0; i < 3; i++) {
        CHECK(read_packet_fd(sfd2, pkt, sizeof(pkt), &plen));
        CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
        CHECK(view.dup == 1 && view.packet_id == pids[i]);
        CHECK(view.payload_len == 2 && view.payload[0] == 'm' &&
              view.payload[1] == (uint8_t)('1' + i));
    }

    for (i = 0; i < 3; i++) {
        mqtt_buf_init(&b);
        CHECK(mqtt_packet_puback(&b, pids[i]) == MQTT_OK);
        CHECK(send_buf_fd(sfd2, &b));
        mqtt_buf_free(&b);
    }
    for (i = 0; i < 5 && mqtt_client_pending_count(&c) > 0; i++)
        CHECK(mqtt_client_poll(&c, 2000) >= 0);
    CHECK(mqtt_client_pending_count(&c) == 0);

    mqtt_client_destroy(&c);
    close(sfd2);
}

static void test_network_incoming_ack_order(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    uint8_t pkt[512];
    size_t plen = 0;
    int total = 0;
    int i;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    {
        mqtt_buf b1;
        mqtt_buf b2;
        mqtt_buf_init(&b1);
        mqtt_buf_init(&b2);
        CHECK(mqtt_packet_publish(&b1, "order/in", 8, "1", 1, 1, 0, 0, 1) ==
              MQTT_OK);
        CHECK(mqtt_packet_publish(&b2, "order/in", 8, "2", 1, 1, 0, 0, 2) ==
              MQTT_OK);
        CHECK(send_buf_fd(sfd, &b1));
        CHECK(send_buf_fd(sfd, &b2));
        mqtt_buf_free(&b1);
        mqtt_buf_free(&b2);
    }

    while (total < 2) {
        int r = mqtt_client_poll(&c, 2000);
        CHECK(r >= 0);
        if (r <= 0)
            break;
        total += r;
    }
    CHECK(total == 2);
    CHECK(ctx.message_count == 2);
    for (i = 1; i <= 2; i++) {
        CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
        CHECK(plen == 4 && pkt[0] == 0x40 && pkt[1] == 0x02 &&
              pkt[2] == 0x00 && pkt[3] == (uint8_t)i);
    }

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_clean_session_discards_state(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    uint16_t pid = 0;
    uint8_t pkt[512];
    size_t plen = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    CHECK(mqtt_client_publish(&c, "clean/one", "x", 1, 1, 0, &pid) ==
          MQTT_OK);
    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(mqtt_client_pending_count(&c) == 1);
    CHECK(mqtt_client_disconnect(&c, 0) == MQTT_OK);
    CHECK(mqtt_client_pending_count(&c) == 0); /* CleanSession=1 */
    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Network: TCP connect path with a tiny server thread                    */
/* ---------------------------------------------------------------------- */

typedef struct accept_arg {
    int listen_fd;
    int ok;
} accept_arg;

static void *accept_thread(void *p)
{
    accept_arg *a = (accept_arg *)p;
    struct timeval tv;
    int fd = accept(a->listen_fd, NULL, NULL);
    if (fd >= 0) {
        uint8_t pkt[512];
        size_t plen = 0;
        tv.tv_sec = 2;
        tv.tv_usec = 0;
        (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        if (read_packet_fd(fd, pkt, sizeof(pkt), &plen) && plen > 0 &&
            (pkt[0] >> 4) == MQTT_PKT_CONNECT) {
            mqtt_buf b;
            mqtt_buf_init(&b);
            if (mqtt_packet_connack(&b, 0, 0) == MQTT_OK &&
                send_buf_fd(fd, &b))
                a->ok = 1;
            mqtt_buf_free(&b);
        }
        close(fd);
    }
    return NULL;
}

static void test_network_connect_tcp(void)
{
    int lfd;
    struct sockaddr_in addr;
    socklen_t alen;
    uint16_t port;
    pthread_t th;
    accept_arg arg;
    test_ctx ctx;
    mqtt_client c;
    mqtt_callbacks cb;
    mqtt_connect_options opts;

    lfd = socket(AF_INET, SOCK_STREAM, 0);
    CHECK(lfd >= 0);
    if (lfd < 0)
        return;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    CHECK(bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
    CHECK(listen(lfd, 1) == 0);
    alen = (socklen_t)sizeof(addr);
    CHECK(getsockname(lfd, (struct sockaddr *)&addr, &alen) == 0);
    port = ntohs(addr.sin_port);

    arg.listen_fd = lfd;
    arg.ok = 0;
    CHECK(pthread_create(&th, NULL, accept_thread, &arg) == 0);

    memset(&ctx, 0, sizeof(ctx));
    cb = make_callbacks();
    CHECK(mqtt_client_init(&c, &cb, &ctx) == MQTT_OK);
    memset(&opts, 0, sizeof(opts));
    opts.client_id = "tcp-connect";
    opts.clean_session = 1;
    CHECK(mqtt_client_connect_tcp(&c, "127.0.0.1", port, &opts, 3000) ==
          MQTT_OK);
    CHECK(pthread_join(th, NULL) == 0);
    CHECK(arg.ok == 1);
    CHECK(mqtt_client_is_connected(&c) == 1);
    mqtt_client_destroy(&c);
    close(lfd);
}

/* ---------------------------------------------------------------------- */
/* Thread safety: concurrent publishers and callback re-entry             */
/* ---------------------------------------------------------------------- */

typedef struct pub_thread_arg {
    mqtt_client *c;
    int id;
    int ok;
} pub_thread_arg;

static void *publisher_thread(void *p)
{
    pub_thread_arg *a = (pub_thread_arg *)p;
    int i;
    a->ok = 1;
    for (i = 0; i < 25; i++) {
        char payload[32];
        int n = snprintf(payload, sizeof(payload), "%d:%d", a->id, i);
        if (mqtt_client_publish(a->c, "threads/test", payload,
                                (size_t)n, 0, 0, NULL) != MQTT_OK) {
            a->ok = 0;
            break;
        }
        if (!mqtt_client_is_connected(a->c) ||
            mqtt_client_pending_count(a->c) != 0) {
            a->ok = 0;
            break;
        }
    }
    return NULL;
}

static void test_network_thread_safety(void)
{
    enum { NTHREADS = 4, PER_THREAD = 25 };
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    pthread_t th[NTHREADS];
    pub_thread_arg args[NTHREADS];
    int i;
    int total = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    for (i = 0; i < NTHREADS; i++) {
        args[i].c = &c;
        args[i].id = i;
        args[i].ok = 0;
        CHECK(pthread_create(&th[i], NULL, publisher_thread, &args[i]) == 0);
    }

    for (i = 0; i < NTHREADS * PER_THREAD; i++) {
        uint8_t pkt[512];
        size_t plen = 0;
        mqtt_packet parsed;
        mqtt_publish_view view;
        size_t used = 0;
        if (!read_packet_fd(sfd, pkt, sizeof(pkt), &plen))
            break;
        if (mqtt_packet_parse(pkt, plen, &parsed, &used) != MQTT_PARSE_OK)
            break;
        if (parsed.type != MQTT_PKT_PUBLISH)
            break;
        if (mqtt_packet_decode_publish(&parsed, &view) != MQTT_OK)
            break;
        if (view.topic_len != 12 ||
            memcmp(view.topic, "threads/test", 12) != 0)
            break;
        total++;
    }

    for (i = 0; i < NTHREADS; i++) {
        CHECK(pthread_join(th[i], NULL) == 0);
        CHECK(args[i].ok == 1);
    }
    CHECK(total == NTHREADS * PER_THREAD);
    CHECK(mqtt_client_is_connected(&c) == 1);

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_callback_reentry(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    ctx.reentrant_publish = 1;
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "incoming", 8, "x", 1, 0, 0, 0, 0) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);
    CHECK(mqtt_client_poll(&c, 2000) == 1);
    CHECK(ctx.reentrant_done == 1);

    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen > 2 && pkt[0] == 0x30);
    {
        mqtt_packet parsed;
        mqtt_publish_view view;
        size_t used = 0;
        CHECK(mqtt_packet_parse(pkt, plen, &parsed, &used) == MQTT_PARSE_OK);
        CHECK(mqtt_packet_decode_publish(&parsed, &view) == MQTT_OK);
        CHECK(view.topic_len == 11 &&
              memcmp(view.topic, "reply/topic", 11) == 0);
        CHECK(view.payload_len == 2 &&
              memcmp(view.payload, "ok", 2) == 0);
    }

    mqtt_client_destroy(&c);
    close(sfd);
}

typedef struct poll_thread_arg {
    mqtt_client *c;
    int timeout_ms;
    int result;
} poll_thread_arg;

static void *polling_thread(void *p)
{
    poll_thread_arg *a = (poll_thread_arg *)p;
    a->result = mqtt_client_poll(a->c, a->timeout_ms);
    return NULL;
}

static void test_network_concurrent_poll_and_publish(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    pthread_t th;
    poll_thread_arg arg;
    mqtt_buf b;
    uint8_t pkt[512];
    size_t plen = 0;
    int64_t t0;
    int64_t t1;
    struct timespec ts;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    arg.c = &c;
    arg.timeout_ms = 5000;
    arg.result = 12345;
    CHECK(pthread_create(&th, NULL, polling_thread, &arg) == 0);

    ts.tv_sec = 0;
    ts.tv_nsec = 100000000L; /* give the poll thread time to block */
    nanosleep(&ts, NULL);

    t0 = mqtt__now_ms();
    CHECK(mqtt_client_publish(&c, "concurrent/out", "x", 1, 0, 0, NULL) ==
          MQTT_OK);
    t1 = mqtt__now_ms();
    /* If poll held the mutex for its whole 5 s wait this would block. */
    CHECK(t1 - t0 < 2000);

    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen > 2 && pkt[0] == 0x30);

    /* Wake the poller with an inbound message. */
    mqtt_buf_init(&b);
    CHECK(mqtt_packet_publish(&b, "concurrent/in", 13, "y", 1, 0, 0, 0, 0) ==
          MQTT_OK);
    CHECK(send_buf_fd(sfd, &b));
    mqtt_buf_free(&b);

    CHECK(pthread_join(th, NULL) == 0);
    CHECK(arg.result >= 1);
    CHECK(ctx.message_count == 1);

    mqtt_client_destroy(&c);
    close(sfd);
}

static void test_network_concurrent_poll_and_disconnect(void)
{
    test_ctx ctx;
    mqtt_client c;
    int sfd = -1;
    pthread_t th;
    poll_thread_arg arg;
    uint8_t pkt[512];
    size_t plen = 0;
    int64_t t0;
    int64_t t1;
    struct timespec ts;

    CHECK(setup_connected(&c, &ctx, &sfd, 1, 0));
    arg.c = &c;
    arg.timeout_ms = 5000;
    arg.result = 12345;
    CHECK(pthread_create(&th, NULL, polling_thread, &arg) == 0);

    ts.tv_sec = 0;
    ts.tv_nsec = 100000000L;
    nanosleep(&ts, NULL);

    t0 = mqtt__now_ms();
    CHECK(mqtt_client_disconnect(&c, 1) == MQTT_OK);
    t1 = mqtt__now_ms();
    /* disconnect shuts the socket down, waking the poller immediately. */
    CHECK(t1 - t0 < 2000);

    CHECK(pthread_join(th, NULL) == 0);
    CHECK(arg.result == MQTT_ERR_CLOSED);
    CHECK(mqtt_client_is_connected(&c) == 0);

    CHECK(read_packet_fd(sfd, pkt, sizeof(pkt), &plen));
    CHECK(plen == 2 && pkt[0] == 0xE0 && pkt[1] == 0x00);

    mqtt_client_destroy(&c);
    close(sfd);
}

/* ---------------------------------------------------------------------- */
/* Client API state and argument errors                                   */
/* ---------------------------------------------------------------------- */

static void test_client_state_errors(void)
{
    mqtt_client c;
    mqtt_callbacks cb = make_callbacks();
    test_ctx ctx;
    mqtt_connect_options opts;

    memset(&ctx, 0, sizeof(ctx));
    CHECK(mqtt_client_init(NULL, NULL, NULL) == MQTT_ERR_INVALID);
    CHECK(mqtt_client_init(&c, &cb, &ctx) == MQTT_OK);
    CHECK(mqtt_client_is_connected(&c) == 0);
    CHECK(mqtt_client_last_error(&c) == MQTT_OK);
    CHECK(mqtt_client_pending_count(&c) == 0);
    CHECK(mqtt_client_publish(&c, "t", NULL, 0, 0, 0, NULL) ==
          MQTT_ERR_STATE);
    {
        mqtt_subscription sub;
        sub.filter = "t";
        sub.qos = 0;
        CHECK(mqtt_client_subscribe(&c, &sub, 1, NULL) == MQTT_ERR_STATE);
    }
    {
        const char *f = "t";
        CHECK(mqtt_client_unsubscribe(&c, &f, 1, NULL) == MQTT_ERR_STATE);
    }
    CHECK(mqtt_client_ping(&c) == MQTT_ERR_STATE);
    CHECK(mqtt_client_poll(&c, 0) == MQTT_ERR_STATE);
    CHECK(mqtt_client_disconnect(&c, 1) == MQTT_OK);

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "x";
    opts.clean_session = 1;
    CHECK(mqtt_client_connect_fd(&c, -1, &opts, 100) == MQTT_ERR_INVALID);
    CHECK(mqtt_client_connect_tcp(&c, "invalid.invalid.invalid", 1883,
                                  &opts, 200) != MQTT_OK);

    CHECK(mqtt_client_is_connected(NULL) == 0);
    CHECK(mqtt_client_last_error(NULL) == MQTT_ERR_INVALID);
    CHECK(mqtt_client_pending_count(NULL) == 0);
    mqtt_client_destroy(&c);
    mqtt_client_destroy(NULL);
}

/* ---------------------------------------------------------------------- */

int main(void)
{
    signal(SIGPIPE, SIG_IGN);
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);

    printf("MQTT 3.1.1 client tests\n");
    printf("=======================\n");

    printf("[1] Figure 1.2 UTF-8 example\n");
    test_utf8_example();
    printf("[2] Section 2.2.3 Remaining Length / Table 2.4\n");
    test_remaining_length_examples();
    printf("[3] Table 2.1 / fixed headers\n");
    test_packet_type_headers();
    printf("[4] Figure 3.6 CONNECT variable header example\n");
    test_connect_variable_header_example();
    printf("[5] Table 3.3 / Figure 3.11 PUBLISH examples\n");
    test_publish_examples();
    printf("[6] Figure 3.21 / 3.23 SUBSCRIBE examples\n");
    test_subscribe_examples();
    printf("[7] Table 3.7 / Figure 3.30 UNSUBSCRIBE example\n");
    test_unsubscribe_example();
    printf("[8] ACK / PING / DISCONNECT packets\n");
    test_ack_examples();
    printf("[9] Table 3.1 CONNACK return codes\n");
    test_connack_codes();
    printf("[10] Section 4.7 topic matching examples\n");
    test_topic_matching_examples();
    printf("[11] Parser robustness\n");
    test_parser_robustness();

    printf("[12] Network CONNECT / DISCONNECT\n");
    test_network_connect_disconnect();
    printf("[13] Network CONNACK refusal\n");
    test_network_connect_refused();
    printf("[14] Network QoS 0 flow (Figure 4.1)\n");
    test_network_outgoing_qos0();
    printf("[15] Network QoS 1 flow (Figure 4.2)\n");
    test_network_outgoing_qos1();
    printf("[16] Network QoS 2 flow (Figure 4.3)\n");
    test_network_outgoing_qos2();
    printf("[17] Network incoming PUBLISH / acknowledgements\n");
    test_network_incoming_messages();
    printf("[17b] Network mismatched acknowledgements\n");
    test_network_mismatched_acks();
    printf("[18] Network SUBSCRIBE / UNSUBSCRIBE\n");
    test_network_subscribe_unsubscribe();
    printf("[19] Network PING / keep alive\n");
    test_network_ping_and_keepalive();
    test_network_keepalive_timeout();
    printf("[20] Network retransmission (section 4.4)\n");
    test_network_retransmit_qos1();
    test_network_retransmit_pubrel();
    test_network_retransmit_order();
    test_network_incoming_ack_order();
    test_network_clean_session_discards_state();
    printf("[21] Network TCP connect\n");
    test_network_connect_tcp();
    printf("[22] Thread safety / concurrent publishers / callback re-entry\n");
    test_network_thread_safety();
    test_network_callback_reentry();
    test_network_concurrent_poll_and_publish();
    test_network_concurrent_poll_and_disconnect();
    printf("[23] Client state and argument errors\n");
    test_client_state_errors();

    printf("\n%d checks, %d failure(s)\n", g_checks, g_failures);
    return g_failures == 0 ? 0 : 1;
}
