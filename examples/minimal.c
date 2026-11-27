/*
 * SPDX-License-Identifier: MIT
 *
 * Minimal MQTT 3.1.1 client example.
 *
 * Build:  cc -std=c99 -pthread -I. examples/minimal.c -o minimal
 * Run:    ./minimal [host] [port]        (default 127.0.0.1 1883)
 *
 * It connects, subscribes to "demo/topic", publishes one QoS 1 message,
 * waits up to five seconds for messages, then disconnects cleanly.
 */

#define MQTT_IMPLEMENTATION
#include "../mqtt.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    int got_message;
} app_state;

static void on_connack(mqtt_client *c, const mqtt_connack *ack, void *user)
{
    (void)c;
    (void)user;
    if (ack->return_code == 0)
        printf("connected (session present: %u)\n", ack->session_present);
    else
        printf("connection refused, code %u\n", ack->return_code);
}

static void on_message(mqtt_client *c, const mqtt_message *msg, void *user)
{
    app_state *app = (app_state *)user;
    (void)c;
    printf("message on %.*s (QoS %u): %.*s\n", (int)msg->topic_len,
           msg->topic, msg->qos, (int)msg->payload_len,
           (const char *)msg->payload);
    app->got_message = 1;
}

static void on_disconnect(mqtt_client *c, int reason, void *user)
{
    (void)c;
    (void)user;
    printf("disconnected (reason %d)\n", reason);
}

int main(int argc, char **argv)
{
    const char *host = argc > 1 ? argv[1] : "127.0.0.1";
    unsigned long port = argc > 2 ? strtoul(argv[2], NULL, 10) : 1883;
    mqtt_client client;
    mqtt_callbacks cb;
    mqtt_connect_options opts;
    mqtt_subscription sub;
    app_state app;
    uint16_t pid = 0;
    int i;

    memset(&cb, 0, sizeof(cb));
    cb.on_connack = on_connack;
    cb.on_message = on_message;
    cb.on_disconnect = on_disconnect;

    memset(&app, 0, sizeof(app));
    if (mqtt_client_init(&client, &cb, &app) != MQTT_OK) {
        fprintf(stderr, "failed to initialize client\n");
        return 1;
    }

    memset(&opts, 0, sizeof(opts));
    opts.client_id = "mqtt.h-minimal";
    opts.clean_session = 1;
    opts.keep_alive = 30;

    if (mqtt_client_connect_tcp(&client, host, (uint16_t)port, &opts,
                               5000) != MQTT_OK) {
        fprintf(stderr, "connect to %s:%lu failed: %s\n", host, port,
                mqtt_strerror(mqtt_client_last_error(&client)));
        mqtt_client_destroy(&client);
        return 1;
    }

    sub.filter = "demo/topic";
    sub.qos = 1;
    if (mqtt_client_subscribe(&client, &sub, 1, &pid) != MQTT_OK)
        fprintf(stderr, "subscribe failed: %s\n",
                mqtt_strerror(mqtt_client_last_error(&client)));

    if (mqtt_client_publish(&client, "demo/topic", "hello from mqtt.h", 17,
                            1, 0, &pid) != MQTT_OK)
        fprintf(stderr, "publish failed: %s\n",
                mqtt_strerror(mqtt_client_last_error(&client)));

    for (i = 0; i < 50 && !app.got_message; i++) {
        int r = mqtt_client_poll(&client, 100);
        if (r < 0) {
            fprintf(stderr, "poll failed: %s\n", mqtt_strerror(r));
            break;
        }
    }

    mqtt_client_disconnect(&client, 1);
    mqtt_client_destroy(&client);
    return 0;
}
