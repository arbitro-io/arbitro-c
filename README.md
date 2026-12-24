# arbitro-c

Official C client for the [Arbitro](https://github.com/arbitro-io/arbitro) message broker.

Single-file, zero-dependency, embeddable in any C/C++ project. Targets C99 with POSIX and Windows (Winsock2) support.

## Features

- Zero heap allocations on the hot path (publish, deliver, ack)
- Full feature parity with Rust, TypeScript, and Go clients
- Single-header option via amalgamation script
- Cross-platform: Linux, macOS, Windows, FreeBSD

## Requirements

- C99 compiler (GCC, Clang, MSVC)
- Arbitro broker reachable on `127.0.0.1:9898`

## Install

### CMake

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
sudo cmake --install build
```

### Makefile (no CMake needed)

```bash
make
sudo make install
```

### Single-file embed

```bash
cp include/arbitro/arbitro.h your_project/
cp src/arbitro.c your_project/
# Add to your build: cc -std=c99 -D_POSIX_C_SOURCE=200112L -c arbitro.c
```

### Single-header amalgamation

```bash
python scripts/amalgamate.py > arbitro_single.h
```

Then in exactly one `.c` file:

```c
#define ARBITRO_IMPLEMENTATION
#include "arbitro_single.h"
```

## Run the Broker

```bash
docker run --rm -p 9898:9898 ghcr.io/arbitro-io/arbitro-server:latest
```

## Quick Start

```c
#include <arbitro/arbitro.h>
#include <stdio.h>

void on_msg(arbitro_msg_t *msg, void *ud) {
    printf("%.*s: %.*s\n",
        (int)msg->subject_len, msg->subject,
        (int)msg->data_len, msg->data);
    arbitro_msg_ack(msg);
    arbitro_client_stop(msg->client);
}

int main(void) {
    arbitro_client_t *c;
    uint32_t stream_id, consumer_id;
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};

    if (arbitro_client_connect("127.0.0.1", ARBITRO_DEFAULT_PORT, NULL, &c) != ARBITRO_OK)
        return 1;

    scfg.subject_filter = "orders.>";
    arbitro_stream_upsert(c, "orders", &scfg, &stream_id);

    ccfg.name = "workers";
    ccfg.filter = "orders.>";
    ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100;
    arbitro_consumer_upsert(c, "orders", &ccfg, &consumer_id);

    arbitro_subscribe(c, stream_id, consumer_id, on_msg, NULL);
    arbitro_publish(c, stream_id,
                    (const uint8_t *)"orders.new", 10,
                    (const uint8_t *)"hello", 5);
    arbitro_client_run(c);
    return arbitro_client_close(c) == ARBITRO_OK ? 0 : 1;
}
```

## How a client works

A client has no thread of its own. It sends, receives, answers the broker's
pings, reconnects and runs your callbacks while you are inside
`arbitro_client_run`, `arbitro_client_poll`, or a call that waits for the broker.

- Use a client from one thread. Only `arbitro_client_stop` may be called from
  another one. For more threads, open more clients.
- Keep polling: a client that is not polled does not answer pings, and the broker
  hangs up on it after its idle timeout (5 minutes by default).
- A callback may call anything, also calls that wait. Messages that arrive
  meanwhile are handed over after it returns, never inside it.
- Publishes, acks and nacks leave in the order of your calls, many in one write:
  at the next poll or waiting call, or when the buffer is full.
  `arbitro_client_flush` sends them now.
- `arbitro_client_close` sends what is queued and waits until the broker has read
  it, about two seconds at most. Anything but `ARBITRO_OK` means that the last
  publishes and acks may not have arrived.

## Publish

```c
// Fire-and-forget (zero alloc, hot path). A refusal of the broker is counted
// in metrics.publish_errors.
arbitro_publish(c, stream_id, subject, subject_len, payload, payload_len);

// Synchronous — waits for broker ack, returns assigned sequence
uint64_t seq;
arbitro_publish_sync(c, stream_id, subject, subject_len, payload, payload_len, &seq);

// With dedup message ID
arbitro_publish_with_id(c, stream_id, subject, subject_len,
                        msg_id, msg_id_len, payload, payload_len);

// Batch publish
arbitro_batch_entry_t entries[] = {
    { .subject = (const uint8_t *)"a.x", .subject_len = 3,
      .payload = buf_a, .payload_len = len_a },
    { .subject = (const uint8_t *)"a.y", .subject_len = 3,
      .payload = buf_b, .payload_len = len_b },
};
uint64_t first_seq;
arbitro_publish_batch(c, stream_id, entries, 2, &first_seq);

// With TLV headers
arbitro_header_t hdrs[] = {
    { .key = (const uint8_t *)"trace-id", .key_len = 8,
      .val = (const uint8_t *)"abc123", .val_len = 6 },
};
arbitro_publish_with_headers(c, stream_id, subject, subject_len,
                             hdrs, 1, payload, payload_len);

// Delayed publish: delivered after N ms, at most ARBITRO_MAX_DELAY_MS (7 days)
arbitro_publish_delayed(c, stream_id, subject, subject_len,
                        payload, payload_len, 5000);

// The same with a dedup message ID
arbitro_publish_delayed_with_id(c, stream_id, subject, subject_len,
                                msg_id, msg_id_len, payload, payload_len, 5000);
```

## Subscribe

```c
// msg points into the read buffer (zero-copy): it is valid until the callback returns
void on_msg(arbitro_msg_t *msg, void *userdata) {
    arbitro_msg_owned_t *kept = userdata;

    if (process(msg->data, msg->data_len) != 0) {
        arbitro_msg_nack_delay(msg, 1000); // again in a second; arbitro_msg_nack: at once
        return;
    }
    arbitro_msg_copy(msg, kept); // to use it after the callback: free it with arbitro_msg_owned_free
    arbitro_msg_ack(msg);
}
```

`arbitro_msg_ack` waits for nothing. `arbitro_msg_ack_sync(msg, &taken)` waits
until the broker has the ack: `taken` is 0 if the message was acked before or is to
be delivered again. Every call is a round-trip, so use it where you have to know.

```c
arbitro_msg_owned_t kept = {0};
arbitro_subscribe(c, stream_id, consumer_id, on_msg, &kept);

// Either: run until arbitro_client_stop. Anything but ARBITRO_OK: the connection
// is over for good (or a reconnect could not open a subscription again).
arbitro_client_run(c);

// Or: poll. ARBITRO_ERR_TIMEOUT means that nothing came.
arbitro_client_poll(c, 1000); // timeout_ms

arbitro_msg_owned_free(&kept);
```

## Service (Request/Reply RPC)

Start the same service in as many processes, and in as many languages, as you
like: they share its requests, and each gets the replies to its own.

```c
// The handler writes its reply into out_buf (ARBITRO_SERVICE_REPLY_MAX bytes) and
// returns ARBITRO_OK: the client replies, if the requester expects one, and acks.
// After a negative error code the request comes again in 250 ms, here or at
// another instance, so a handler must stand being called twice for one request.
int on_add(const arbitro_request_t *req,
           uint8_t *out_buf, uint32_t out_cap,
           uint32_t *out_len, void *ud) {
    (void)ud;
    if (out_cap < sizeof(int32_t)) return ARBITRO_ERR_ARG;
    int32_t result = compute(req->payload, req->payload_len);
    memcpy(out_buf, &result, sizeof(result));
    *out_len = sizeof(result);
    return ARBITRO_OK;
}
```

```c
// Server side. At most 10 requests at a time, over all instances together.
arbitro_service_t *svc;
arbitro_service_create(c, "calc", 10, &svc);
arbitro_service_handle(svc, "add", on_add, NULL); // answers `add` and `add.<anything>`
arbitro_client_run(c);
arbitro_service_destroy(svc); // before arbitro_client_close
```

```c
// Client side: waits for the reply, at most 5 seconds.
// ARBITRO_ERR_TOOLARGE: the reply has resp_len bytes, more than resp has room for.
// ARBITRO_ERR_BROKER: there is no such service.
uint8_t resp[256];
uint32_t resp_len;
int rc = arbitro_request(c, "calc", "add",
                         payload, payload_len,
                         5000,
                         resp, sizeof(resp), &resp_len);

// From one service to another
arbitro_service_request(svc, "other-service", "method",
                        payload, payload_len, 5000,
                        resp, sizeof(resp), &resp_len);

// The same without a reply
arbitro_service_send(svc, "other-service", "notify", payload, payload_len);
```

## Stream Management

```c
arbitro_stream_cfg_t cfg = {
    .subject_filter = "orders.>",
    .max_msgs = 1000000,
    .max_bytes = 1ULL << 30,
    .max_age_ms = 86400000,
    .idempotency_window_ms = 5000,
};

// `replicas` and `journal` have no effect yet: a stream is kept on one node.

// Takes the stream that is there, or makes it. arbitro_stream_upsert is the same.
uint32_t stream_id;
arbitro_stream_create(c, "orders", &cfg, &stream_id);

uint64_t purged;
arbitro_stream_purge(c, "orders", &purged);

uint64_t drained;
arbitro_subject_drain(c, "orders", "orders.cancelled.>", &drained);

arbitro_message_delete(c, "orders", 42);

int exists = arbitro_stream_exists(c, "orders"); // 1, 0, or an error below 0

arbitro_stream_info_t info;
arbitro_stream_info(c, "orders", &info);

arbitro_stream_info_t list[32]; // NULL instead of it only counts them
size_t n;
arbitro_stream_list(c, list, 32, &n);

arbitro_stream_delete(c, "orders", 0); // its messages go with it
```

## Consumer Management

```c
arbitro_consumer_cfg_t cfg = {
    .name = "workers",
    .filter = "orders.>",
    .ack_policy = ARBITRO_ACK_EXPLICIT,
    .max_inflight = 1000,
    .ack_wait_ms = 30000,
};

// Takes the consumer that is there, or makes it. arbitro_consumer_upsert is the same.
uint32_t consumer_id;
arbitro_consumer_create(c, "orders", &cfg, &consumer_id);

arbitro_consumer_info_t info;
arbitro_consumer_info(c, "orders", "workers", &info);

arbitro_consumer_info_t list[32];
size_t n;
arbitro_consumer_list(c, "orders", list, 32, &n);

arbitro_consumer_delete(c, "orders", "workers");
```

## Connection Options

```c
arbitro_opts_t opts;
arbitro_opts_init(&opts);
opts.connect_timeout_ms = 5000;
opts.request_timeout_ms = 5000;
opts.frame_buf_size = 64 * 1024;
opts.max_buffered_bytes = 64 << 20; // messages held while a callback waits for a reply
opts.reconnect = 1;
opts.reconnect_max = 10;       // attempts in a row; 0 = for ever
opts.reconnect_delay_ms = 500; // grows with every failure, to 30 s at most

arbitro_client_connect("127.0.0.1", ARBITRO_DEFAULT_PORT, &opts, &c);
```

After a reconnect the client opens all subscriptions and crons again. A call that
waited when the connection broke returns `ARBITRO_ERR_CLOSED` at once: whether the
broker did it is not known. The broker delivers messages again that were not acked
in time, so a handler must stand seeing a message twice.

## Utilities

```c
// Resolve stream name to ID (cached)
uint32_t id;
arbitro_resolve_stream_id(c, "orders", &id);

// Send what is queued now: publishes, acks and nacks
arbitro_client_flush(c);

// Ping the broker; metrics.last_pong_rtt_ns has the answer
arbitro_client_ping(c);

// For your own event loop. When fd is readable: arbitro_client_poll(c, 0) until it
// returns ARBITRO_ERR_TIMEOUT. It changes with every reconnect, and is -1 without
// a connection. A publish that finds no room returns ARBITRO_ERR_WOULDBLOCK.
arbitro_client_set_nonblock(c, 1);
int fd = arbitro_client_fd(c);

// Metrics snapshot
arbitro_metrics_t m;
arbitro_client_metrics(c, &m);
printf("published: %llu, delivered: %llu\n",
       (unsigned long long)m.publishes_sent,
       (unsigned long long)m.deliveries_recv);
```

## Error Handling

All functions that can fail return `int` — `ARBITRO_OK` (0) on success, negative error codes on failure.

```c
int rc = arbitro_publish_sync(c, stream_id, subject, subject_len, payload, payload_len, NULL);
if (rc == ARBITRO_ERR_BROKER) {
    fprintf(stderr, "refused: %s\n", arbitro_errcode_str(arbitro_client_errcode(c)));
} else if (rc != ARBITRO_OK) {
    fprintf(stderr, "publish failed: %s\n", arbitro_err_str(rc));
}
```

| Code | Constant | Meaning |
|------|----------|---------|
| 0 | `ARBITRO_OK` | Success |
| -1 | `ARBITRO_ERR_SOCKET` | Socket creation failed |
| -2 | `ARBITRO_ERR_CONNECT` | Connection failed |
| -3 | `ARBITRO_ERR_HANDSHAKE` | Handshake rejected |
| -4 | `ARBITRO_ERR_CLOSED` | The connection ended, or the client is closing |
| -5 | `ARBITRO_ERR_TIMEOUT` | Nothing came in time |
| -6 | `ARBITRO_ERR_PROTOCOL` | Protocol violation |
| -7 | `ARBITRO_ERR_TOOLARGE` | A frame, or a reply, is larger than there is room for |
| -8 | `ARBITRO_ERR_NOMEM` | Allocation failed |
| -9 | `ARBITRO_ERR_BROKER` | The broker refused; `arbitro_client_errcode` says why |
| -10 | `ARBITRO_ERR_ARG` | Invalid argument |
| -11 | `ARBITRO_ERR_NOTFOUND` | Resource not found |
| -12 | `ARBITRO_ERR_STATE` | Invalid state |
| -13 | `ARBITRO_ERR_POOL` | Too many calls wait at the same time |
| -14 | `ARBITRO_ERR_AUTH` | The token was refused |
| -15 | `ARBITRO_ERR_WOULDBLOCK` | No room in the queue, nothing was queued: poll and call again |

## Build Options

| CMake Option | Default | Description |
|---|---|---|
| `ARBITRO_BUILD_TESTS` | ON | Build unit + integration tests |
| `ARBITRO_BUILD_EXAMPLES` | ON | Build examples |
| `ARBITRO_BUILD_BENCHMARKS` | ON | Build benchmarks |
| `ARBITRO_SANITIZERS` | OFF | Enable ASan + UBSan |
| `ARBITRO_TLS` | OFF | Enable TLS (requires OpenSSL) |

## Testing

```bash
# Unit tests (no broker needed)
make clean all test

# Everything (broker on ARBITRO_ADDR, default 127.0.0.1:9898), about 20 seconds
cmake -B build && cmake --build build
ARBITRO_ADDR=127.0.0.1:9898 ctest --test-dir build --timeout 60 --output-on-failure

# With sanitizers
make CFLAGS="-std=c99 -Wall -Wextra -Wpedantic -Werror -fsanitize=address,undefined -fno-omit-frame-pointer" clean all test
```

## Benchmarks

```bash
make benchmarks

# Publish throughput, until the broker has confirmed the last one
./build/bench_publish --msgs 1000000 --payload 64

# Publish→deliver→ack latency
./build/bench_roundtrip --msgs 1000 --payload 64

# Full throughput: single + sync + batch modes with MB/s reporting
./build/bench_throughput --msgs 1000 --batch 64 --payload 64

# Per-subject inflight cap isolation + deliver+ack throughput
./build/bench_limits

# Reconnect correctness under chaos (kill/restart broker during run)
./build/bench_chaos
```

## License

MIT
