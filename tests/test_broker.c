/*
 * SPDX-License-Identifier: MIT
 *
 * Live integration tests for mqtt.h against the Go broker in
 * ~/go-mqtt-broker.
 *
 * Usage: test_broker <host> <port>
 *
 * These tests use real TCP connections and the broker's real session,
 * routing, retained-message, Will and QoS state machines.
 */

#define MQTT_IMPLEMENTATION
#include "../mqtt.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static int g_checks;
static int g_failures;
static const char *g_host;
static uint16_t g_port;
static char g_prefix[160];

#define CHECK(cond)                                                          \
    do {                                                                     \
        g_checks++;                                                          \
        if (!(cond)) {                                                       \
            g_failures++;                                                    \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond);  \
        }                                                                    \
    } while (0)

#define LIVE_MAX_MSGS 64
#define LIVE_SAVE_PAYLOAD 256

typedef struct live_msg {
    char topic[160];
    size_t topic_len;
    uint8_t payload[LIVE_SAVE_PAYLOAD];
    size_t payload_len;
    uint8_t qos;
    uint8_t retain;
    uint8_t dup;
    uint16_t packet_id;
    uint32_t crc;
} live_msg;

typedef struct live_ctx {
    int connack_count;
    mqtt_connack connack;
    int msg_count;
    live_msg msgs[LIVE_MAX_MSGS];
    int puback_count;
    int pubrec_count;
    int pubcomp_count;
    int suback_count;
    uint16_t suback_pid;
    uint8_t suback_codes[16];
    size_t suback_n;
    int unsuback_count;
    int pingresp_count;
    int disconnect_count;
    mqtt_client *client;
} live_ctx;

static uint32_t fnv1a(const uint8_t *data, size_t len)
{
    uint32_t h = 2166136261u;
    size_t i;
    for (i = 0; i < len; i++) {
        h ^= data[i];
        h *= 16777619u;
    }
    return h;
}

static void on_connack(mqtt_client *c, const mqtt_connack *ack, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    ctx->connack_count++;
    ctx->connack = *ack;
}

static void on_message(mqtt_client *c, const mqtt_message *msg, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    live_msg *m;

    (void)c;
    if (ctx->msg_count >= LIVE_MAX_MSGS)
        return;
    m = &ctx->msgs[ctx->msg_count++];
    m->topic_len = msg->topic_len;
    if (msg->topic_len < sizeof(m->topic)) {
        memcpy(m->topic, msg->topic, msg->topic_len);
        m->topic[msg->topic_len] = '\0';
    }
    m->payload_len = msg->payload_len;
    m->qos = msg->qos;
    m->retain = msg->retain;
    m->dup = msg->dup;
    m->packet_id = msg->packet_id;
    m->crc = fnv1a(msg->payload, msg->payload_len);
    if (msg->payload_len > LIVE_SAVE_PAYLOAD)
        memcpy(m->payload, msg->payload, LIVE_SAVE_PAYLOAD);
    else if (msg->payload_len > 0)
        memcpy(m->payload, msg->payload, msg->payload_len);
}

static void on_puback(mqtt_client *c, uint16_t pid, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    (void)pid;
    ctx->puback_count++;
}

static void on_pubrec(mqtt_client *c, uint16_t pid, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    (void)pid;
    ctx->pubrec_count++;
}

static void on_pubcomp(mqtt_client *c, uint16_t pid, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    (void)pid;
    ctx->pubcomp_count++;
}

static void on_suback(mqtt_client *c, uint16_t pid, const uint8_t *codes,
                      size_t count, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    size_t i;
    (void)c;
    ctx->suback_count++;
    ctx->suback_pid = pid;
    ctx->suback_n = count;
    if (count > sizeof(ctx->suback_codes))
        count = sizeof(ctx->suback_codes);
    for (i = 0; i < count; i++)
        ctx->suback_codes[i] = codes[i];
}

static void on_unsuback(mqtt_client *c, uint16_t pid, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    (void)pid;
    ctx->unsuback_count++;
}

static void on_pingresp(mqtt_client *c, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    ctx->pingresp_count++;
}

static void on_disconnect(mqtt_client *c, int reason, void *user)
{
    live_ctx *ctx = (live_ctx *)user;
    (void)c;
    (void)reason;
    ctx->disconnect_count++;
}

static mqtt_callbacks make_callbacks(void)
{
    mqtt_callbacks cb;
    memset(&cb, 0, sizeof(cb));
    cb.on_connack = on_connack;
    cb.on_message = on_message;
    cb.on_puback = on_puback;
    cb.on_pubrec = on_pubrec;
    cb.on_pubcomp = on_pubcomp;
    cb.on_suback = on_suback;
    cb.on_unsuback = on_unsuback;
    cb.on_pingresp = on_pingresp;
    cb.on_disconnect = on_disconnect;
    return cb;
}

static int live_connect(mqtt_client *c, live_ctx *ctx, const char *id,
                        int clean_session, uint16_t keep_alive,
                        const char *will_topic, const char *will_payload,
                        uint8_t will_qos)
{
    mqtt_callbacks cb;
    mqtt_connect_options opts;
    int r;

    memset(ctx, 0, sizeof(*ctx));
    ctx->client = c;
    cb = make_callbacks();
    if (mqtt_client_init(c, &cb, ctx) != MQTT_OK)
        return 0;

    memset(&opts, 0, sizeof(opts));
    opts.client_id = id;
    opts.clean_session = (uint8_t)(clean_session ? 1 : 0);
    opts.keep_alive = keep_alive;
    if (will_topic) {
        opts.will_topic = will_topic;
        opts.will_payload = will_payload;
        opts.will_payload_len = will_payload ? strlen(will_payload) : 0;
        opts.will_qos = will_qos;
    }

    r = mqtt_client_connect_tcp(c, g_host, g_port, &opts, 5000);
    if (r != MQTT_OK) {
        fprintf(stderr, "connect %s failed: %s\n", id, mqtt_strerror(r));
        mqtt_client_destroy(c);
        return 0;
    }
    return 1;
}

static void live_close(mqtt_client *c, int send_disconnect)
{
    (void)mqtt_client_disconnect(c, send_disconnect);
    mqtt_client_destroy(c);
}

static int pump_until(mqtt_client *c, live_ctx *ctx, int timeout_ms,
                      int *counter, int target)
{
    int64_t deadline = mqtt__now_ms() + timeout_ms;

    for (;;) {
        int64_t now;
        int64_t left;
        int step;
        int r;

        if (*counter >= target)
            return 1;
        now = mqtt__now_ms();
        left = deadline - now;
        if (left <= 0)
            return 0;
        step = left > 25 ? 25 : (int)left;
        r = mqtt_client_poll(c, step);
        if (r < 0) {
            fprintf(stderr, "poll failed while waiting: %s (%d)\n",
                    mqtt_strerror(r), r);
            (void)ctx;
            return 0;
        }
    }
}

static int drain_client(mqtt_client *c, int timeout_ms)
{
    int64_t deadline = mqtt__now_ms() + timeout_ms;

    while (mqtt__now_ms() < deadline) {
        int64_t left = deadline - mqtt__now_ms();
        int step = left > 25 ? 25 : (int)left;
        int r = mqtt_client_poll(c, step);
        if (r < 0)
            return 0;
    }
    return 1;
}

static int subscribe_one(mqtt_client *c, live_ctx *ctx, const char *filter,
                         uint8_t qos)
{
    mqtt_subscription sub;
    uint16_t pid = 0;
    sub.filter = filter;
    sub.qos = qos;
    if (mqtt_client_subscribe(c, &sub, 1, &pid) != MQTT_OK)
        return 0;
    return pump_until(c, ctx, 5000, &ctx->suback_count, 1);
}

static void make_topic(char *buf, size_t size, const char *suffix)
{
    snprintf(buf, size, "%s/%s", g_prefix, suffix);
}

static void make_id(char *buf, size_t size, const char *tag)
{
    snprintf(buf, size, "cm%ld%s", (long)getpid(), tag);
}

/* ---------------------------------------------------------------------- */

static void test_connect_ping_disconnect(void)
{
    live_ctx ctx;
    mqtt_client c;
    char id[64];

    make_id(id, sizeof(id), "ping");
    CHECK(live_connect(&c, &ctx, id, 1, 30, NULL, NULL, 0));
    CHECK(ctx.connack_count == 1);
    CHECK(ctx.connack.return_code == 0);
    CHECK(ctx.connack.session_present == 0);
    CHECK(mqtt_client_is_connected(&c));
    CHECK(mqtt_client_ping(&c) == MQTT_OK);
    CHECK(pump_until(&c, &ctx, 5000, &ctx.pingresp_count, 1));
    CHECK(mqtt_client_disconnect(&c, 1) == MQTT_OK);
    CHECK(!mqtt_client_is_connected(&c));
    CHECK(ctx.disconnect_count == 1);
    mqtt_client_destroy(&c);
}

static void test_empty_client_id(void)
{
    live_ctx ctx;
    mqtt_client c;

    /* MQTT-3.1.3-7: an empty ClientId is valid with CleanSession=1.  The
     * broker assigns a unique id. */
    CHECK(live_connect(&c, &ctx, "", 1, 30, NULL, NULL, 0));
    CHECK(ctx.connack.return_code == 0);
    live_close(&c, 1);
}

static void test_qos0(void)
{
    live_ctx sctx, pctx;
    mqtt_client sub, pub;
    char topic[256];
    char sid[64], pid[64];

    make_topic(topic, sizeof(topic), "qos0");
    make_id(sid, sizeof(sid), "s0");
    make_id(pid, sizeof(pid), "p0");

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 0));
    CHECK(sctx.suback_n == 1 && sctx.suback_codes[0] == MQTT_SUBACK_QOS0);

    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, "zero", 4, 0, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 1));
    CHECK(sctx.msgs[0].payload_len == 4);
    CHECK(memcmp(sctx.msgs[0].payload, "zero", 4) == 0);
    CHECK(sctx.msgs[0].qos == 0);
    CHECK(sctx.msgs[0].retain == 0);
    CHECK(strcmp(sctx.msgs[0].topic, topic) == 0);

    live_close(&pub, 1);
    live_close(&sub, 1);
}

static void test_qos1(void)
{
    live_ctx sctx, pctx;
    mqtt_client sub, pub;
    char topic[256];
    char sid[64], pid[64];

    make_topic(topic, sizeof(topic), "qos1");
    make_id(sid, sizeof(sid), "s1");
    make_id(pid, sizeof(pid), "p1");

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 1));
    CHECK(sctx.suback_n == 1 && sctx.suback_codes[0] == MQTT_SUBACK_QOS1);

    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, "one", 3, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 1));
    CHECK(mqtt_client_pending_count(&pub) == 0);

    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 1));
    CHECK(sctx.msgs[0].qos == 1);
    CHECK(sctx.msgs[0].payload_len == 3);
    CHECK(memcmp(sctx.msgs[0].payload, "one", 3) == 0);

    live_close(&pub, 1);
    live_close(&sub, 1);
}

static void test_qos2(void)
{
    live_ctx sctx, pctx;
    mqtt_client sub, pub;
    char topic[256];
    char sid[64], pid[64];

    make_topic(topic, sizeof(topic), "qos2");
    make_id(sid, sizeof(sid), "s2");
    make_id(pid, sizeof(pid), "p2");

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 2));
    CHECK(sctx.suback_n == 1 && sctx.suback_codes[0] == MQTT_SUBACK_QOS2);

    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, "two", 3, 2, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 10000, &pctx.pubcomp_count, 1));
    CHECK(pctx.pubrec_count == 1);
    CHECK(mqtt_client_pending_count(&pub) == 0);

    CHECK(pump_until(&sub, &sctx, 10000, &sctx.msg_count, 1));
    CHECK(drain_client(&sub, 1000));
    CHECK(sub.in_qos2_len == 0);
    CHECK(sctx.msg_count == 1); /* exactly once */
    CHECK(sctx.msgs[0].qos == 2);
    CHECK(sctx.msgs[0].payload_len == 3);
    CHECK(memcmp(sctx.msgs[0].payload, "two", 3) == 0);

    live_close(&pub, 1);
    live_close(&sub, 1);
}

static void test_wildcards_and_unsubscribe(void)
{
    live_ctx sctx, pctx;
    mqtt_client sub, pub;
    char plus_filter[256];
    char hash_filter[256];
    char topic1[256];
    char topic2[256];
    char topic3[256];
    char sid[64], pid[64];
    mqtt_subscription subs[2];
    const char *filters[2];
    uint16_t sub_pid = 0;
    uint16_t unsub_pid = 0;

    snprintf(plus_filter, sizeof(plus_filter), "%s/+/status", g_prefix);
    snprintf(hash_filter, sizeof(hash_filter), "%s/#", g_prefix);
    make_topic(topic1, sizeof(topic1), "a/status");
    make_topic(topic2, sizeof(topic2), "a/deep/b");
    make_topic(topic3, sizeof(topic3), "b/status");
    make_id(sid, sizeof(sid), "s3");
    make_id(pid, sizeof(pid), "p3");

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    subs[0].filter = plus_filter;
    subs[0].qos = 1;
    subs[1].filter = hash_filter;
    subs[1].qos = 1;
    CHECK(mqtt_client_subscribe(&sub, subs, 2, &sub_pid) == MQTT_OK);
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.suback_count, 1));
    CHECK(sctx.suback_n == 2);
    CHECK(sctx.suback_codes[0] == MQTT_SUBACK_QOS1);
    CHECK(sctx.suback_codes[1] == MQTT_SUBACK_QOS1);

    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic1, "a", 1, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 1));
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 1));
    CHECK(strcmp(sctx.msgs[0].topic, topic1) == 0);

    CHECK(mqtt_client_publish(&pub, topic2, "b", 1, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 2));
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 2));
    CHECK(strcmp(sctx.msgs[1].topic, topic2) == 0);

    filters[0] = plus_filter;
    filters[1] = hash_filter;
    CHECK(mqtt_client_unsubscribe(&sub, filters, 2, &unsub_pid) ==
          MQTT_OK);
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.unsuback_count, 1));

    CHECK(mqtt_client_publish(&pub, topic3, "c", 1, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 3));
    CHECK(drain_client(&sub, 400));
    CHECK(sctx.msg_count == 2); /* no messages after unsubscribe */

    live_close(&pub, 1);
    live_close(&sub, 1);
}

static void test_retained(void)
{
    live_ctx pctx, sctx, s2ctx;
    mqtt_client pub, sub, sub2;
    char topic[256];
    char pid[64], sid[64], sid2[64];

    make_topic(topic, sizeof(topic), "retained");
    make_id(pid, sizeof(pid), "pr");
    make_id(sid, sizeof(sid), "sr");
    make_id(sid2, sizeof(sid2), "sr2");

    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, "retained-value", 14, 1, 1,
                              NULL) == MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 1));

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 1));
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 1));
    CHECK(sctx.msgs[0].retain == 1);
    CHECK(sctx.msgs[0].payload_len == 14);
    CHECK(memcmp(sctx.msgs[0].payload, "retained-value", 14) == 0);

    /* Zero-byte retained PUBLISH removes the retained message. */
    CHECK(mqtt_client_publish(&pub, topic, NULL, 0, 1, 1, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 2));
    CHECK(drain_client(&sub, 300));

    CHECK(live_connect(&sub2, &s2ctx, sid2, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub2, &s2ctx, topic, 1));
    CHECK(drain_client(&sub2, 500));
    CHECK(s2ctx.msg_count == 0);

    live_close(&sub2, 1);
    live_close(&sub, 1);
    live_close(&pub, 1);
}

static void test_will(void)
{
    live_ctx sctx, wctx, w2ctx;
    mqtt_client sub, will_client, normal_client;
    char topic[256];
    char sid[64], wid[64], nid[64];

    make_topic(topic, sizeof(topic), "will");
    make_id(sid, sizeof(sid), "sw");
    make_id(wid, sizeof(wid), "ww");
    make_id(nid, sizeof(nid), "wn");

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 1));

    CHECK(live_connect(&will_client, &wctx, wid, 1, 30, topic, "gone", 1));
    /* Close without DISCONNECT: the broker must publish the Will. */
    live_close(&will_client, 0);
    CHECK(pump_until(&sub, &sctx, 5000, &sctx.msg_count, 1));
    CHECK(sctx.msgs[0].payload_len == 4);
    CHECK(memcmp(sctx.msgs[0].payload, "gone", 4) == 0);
    CHECK(sctx.msgs[0].qos == 1);

    /* A normal DISCONNECT deletes the Will; nothing must be published. */
    CHECK(live_connect(&normal_client, &w2ctx, nid, 1, 30, topic,
                       "should-not-appear", 1));
    live_close(&normal_client, 1);
    CHECK(drain_client(&sub, 600));
    CHECK(sctx.msg_count == 1);

    live_close(&sub, 1);
}

static void test_persistent_session(void)
{
    live_ctx sctx, pctx, s2ctx, cctx;
    mqtt_client sub, pub, sub2, cleanup;
    char topic[256];
    char sid[64], pid[64], cid[64];

    make_topic(topic, sizeof(topic), "persistent");
    make_id(sid, sizeof(sid), "sp");
    make_id(pid, sizeof(pid), "pp");
    make_id(cid, sizeof(cid), "spc");

    /* Establish a persistent session with a subscription, then disconnect. */
    CHECK(live_connect(&sub, &sctx, sid, 0, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 1));
    live_close(&sub, 1);

    /* Publish while the subscriber is offline. */
    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, "offline", 7, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 5000, &pctx.puback_count, 1));
    live_close(&pub, 1);

    /* Reconnect with CleanSession=0: Session Present must be 1 and the
     * queued message must be delivered. */
    CHECK(live_connect(&sub2, &s2ctx, sid, 0, 30, NULL, NULL, 0));
    CHECK(s2ctx.connack.session_present == 1);
    CHECK(pump_until(&sub2, &s2ctx, 5000, &s2ctx.msg_count, 1));
    CHECK(s2ctx.msgs[0].payload_len == 7);
    CHECK(memcmp(s2ctx.msgs[0].payload, "offline", 7) == 0);
    CHECK(s2ctx.msgs[0].qos == 1);
    live_close(&sub2, 1);

    /* Remove the stored session by connecting with CleanSession=1. */
    CHECK(live_connect(&cleanup, &cctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(cctx.connack.session_present == 0);
    live_close(&cleanup, 1);
}

static void test_large_payload(void)
{
    live_ctx sctx, pctx;
    mqtt_client sub, pub;
    char topic[256];
    char sid[64], pid[64];
    size_t len = 200000;
    uint8_t *payload;
    uint32_t expected_crc;
    size_t i;

    make_topic(topic, sizeof(topic), "large");
    make_id(sid, sizeof(sid), "sl");
    make_id(pid, sizeof(pid), "pl");

    payload = (uint8_t *)malloc(len);
    CHECK(payload != NULL);
    if (!payload)
        return;
    for (i = 0; i < len; i++)
        payload[i] = (uint8_t)(i * 31u + 7u);
    expected_crc = fnv1a(payload, len);

    CHECK(live_connect(&sub, &sctx, sid, 1, 30, NULL, NULL, 0));
    CHECK(subscribe_one(&sub, &sctx, topic, 1));
    CHECK(live_connect(&pub, &pctx, pid, 1, 30, NULL, NULL, 0));
    CHECK(mqtt_client_publish(&pub, topic, payload, len, 1, 0, NULL) ==
          MQTT_OK);
    CHECK(pump_until(&pub, &pctx, 20000, &pctx.puback_count, 1));
    CHECK(pump_until(&sub, &sctx, 20000, &sctx.msg_count, 1));
    CHECK(sctx.msgs[0].payload_len == len);
    CHECK(sctx.msgs[0].crc == expected_crc);
    CHECK(sctx.msgs[0].qos == 1);

    live_close(&pub, 1);
    live_close(&sub, 1);
    free(payload);
}

static void test_keepalive(void)
{
    live_ctx ctx;
    mqtt_client c;
    char id[64];

    make_id(id, sizeof(id), "ka");
    CHECK(live_connect(&c, &ctx, id, 1, 1, NULL, NULL, 0));
    /* Pretend the last packet was sent two seconds ago; the next poll must
     * send PINGREQ and the broker must answer with PINGRESP. */
    c.last_tx_ms = mqtt__now_ms() - 2000;
    CHECK(pump_until(&c, &ctx, 5000, &ctx.pingresp_count, 1));
    CHECK(mqtt_client_is_connected(&c));
    live_close(&c, 1);
}

/* ---------------------------------------------------------------------- */

int main(int argc, char **argv)
{
    unsigned long port;

    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);

    if (argc < 3) {
        fprintf(stderr, "usage: %s <host> <port>\n", argv[0]);
        return 2;
    }
    g_host = argv[1];
    port = strtoul(argv[2], NULL, 10);
    if (port == 0 || port > 65535) {
        fprintf(stderr, "invalid port\n");
        return 2;
    }
    g_port = (uint16_t)port;
    snprintf(g_prefix, sizeof(g_prefix), "cmqtt/%ld/%ld",
             (long)getpid(), (long)time(NULL));

    printf("Live broker tests against %s:%u\n", g_host, (unsigned)g_port);
    printf("Topic prefix: %s\n", g_prefix);

    printf("[1] CONNECT, PINGREQ/PINGRESP, DISCONNECT\n");
    test_connect_ping_disconnect();
    printf("[2] empty ClientId with CleanSession=1\n");
    test_empty_client_id();
    printf("[3] QoS 0 publish/receive\n");
    test_qos0();
    printf("[4] QoS 1 publish/receive\n");
    test_qos1();
    printf("[5] QoS 2 publish/receive\n");
    test_qos2();
    printf("[6] wildcards and UNSUBSCRIBE\n");
    test_wildcards_and_unsubscribe();
    printf("[7] retained messages and deletion\n");
    test_retained();
    printf("[8] Will on abnormal disconnect, suppressed on DISCONNECT\n");
    test_will();
    printf("[9] persistent session and offline queue\n");
    test_persistent_session();
    printf("[10] large payload (200000 bytes)\n");
    test_large_payload();
    printf("[11] keep alive\n");
    test_keepalive();

    printf("\n%d checks, %d failure(s)\n", g_checks, g_failures);
    return g_failures == 0 ? 0 : 1;
}
