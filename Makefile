# SPDX-License-Identifier: MIT

CC      ?= cc
CFLAGS  ?= -std=c99 -O2 -g
CFLAGS  += -Wall -Wextra -Wpedantic -pthread
CPPFLAGS += -I.

.PHONY: all check check-broker test example clean

all: example test

example: examples/minimal.c mqtt.h
	$(CC) $(CPPFLAGS) $(CFLAGS) examples/minimal.c -o minimal

test: tests/test_mqtt.c mqtt.h
	$(CC) $(CPPFLAGS) $(CFLAGS) tests/test_mqtt.c -o tests/test_mqtt

tests/test_broker: tests/test_broker.c mqtt.h
	$(CC) $(CPPFLAGS) $(CFLAGS) tests/test_broker.c -o tests/test_broker

check: test
	./tests/test_mqtt

# Requires ~/go-mqtt-broker (or GO_MQTT_BROKER=/path) and Go.
check-broker: tests/test_broker
	./tests/run_broker_test.sh ./tests/test_broker

clean:
	rm -f minimal tests/test_mqtt tests/test_broker
