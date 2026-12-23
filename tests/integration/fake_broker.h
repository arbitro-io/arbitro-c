#ifndef ARB_FAKE_BROKER_H
#define ARB_FAKE_BROKER_H

/* A broker that does exactly what one test tells it to: stop reading, stop
   answering, answer late, hang up. And a runner for tests that may hang or
   crash: each in a process of its own, under a deadline. */

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "arbitro/arbitro.h"

/* No test uses all of it. */
#pragma GCC diagnostic ignored "-Wunused-function"

#define FB_PUBLISH         0x0101
#define FB_PUBLISH_BATCH   0x0103
#define FB_PUBLISH_REPLY   0x0104
#define FB_ACK             0x0201
#define FB_NACK            0x0202
#define FB_REP_OK          0x0203
#define FB_REP_ERROR       0x0204
#define FB_REP_BATCH       0x0205
#define FB_BATCH_ACK       0x0206
#define FB_BATCH_NACK      0x020A
#define FB_SUBSCRIBE       0x0301
#define FB_UNSUBSCRIBE     0x0302
#define FB_SUBSCRIBE_BATCH 0x0303
#define FB_REP_SUB_BATCH   0x0304
#define FB_CREATE_STREAM   0x0401
#define FB_GET_STREAM      0x0403
#define FB_CREATE_CONSUMER 0x0501
#define FB_GET_CONSUMER    0x0503
#define FB_PING            0x0601
#define FB_PONG            0x0602
#define FB_DISCONNECT      0x0605
#define FB_CREATE_CRON     0x0701
#define FB_DELETE_CRON     0x0702
#define FB_CRON_FIRE       0x0704
#define FB_CRON_ACK        0x0705
#define FB_PUBLISH_DELAYED 0x0801

#define FB_FANOUT (1ULL << 63)

/* ── one test, one process ─────────────────────────────────────────────── */

static int fb_total = 0, fb_failed = 0;

static uint64_t fb_now(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static void fb_sleep(int ms) {
    struct timespec ts;
    ts.tv_sec = ms / 1000;
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
}

/* A test returns 1 when it passes. */
#define CHECK(cond, ...) do { \
    if (!(cond)) { \
        printf("\n      line %d: %s — ", __LINE__, #cond); \
        printf(__VA_ARGS__); \
        fflush(stdout); \
        return 0; \
    } \
} while (0)

static void fb_run(const char *name, int seconds, int (*test)(void)) {
    uint64_t t0 = fb_now();
    int st = 0;
    pid_t child;

    fb_total++;
    printf("[%d] %s ... ", fb_total, name);
    fflush(stdout);
    child = fork();
    if (child == 0) exit(test() ? 0 : 1);
    while (waitpid(child, &st, WNOHANG) == 0) {
        if (fb_now() - t0 > (uint64_t)seconds * 1000) {
            kill(child, SIGKILL);
            waitpid(child, &st, 0);
            printf("FAIL — still running after %d s\n", seconds);
            fb_failed++;
            return;
        }
        fb_sleep(2);
    }
    if (WIFEXITED(st) && WEXITSTATUS(st) == 0) {
        printf("PASS (%llu ms)\n", (unsigned long long)(fb_now() - t0));
        return;
    }
    fb_failed++;
    if (WIFSIGNALED(st)) printf("FAIL — killed by signal %d\n", WTERMSIG(st));
    else printf("\n    FAIL\n");
}

static int fb_summary(void) {
    printf("=== %d/%d passed (%d failed) ===\n",
           fb_total - fb_failed, fb_total, fb_failed);
    return fb_failed ? 1 : 0;
}

/* ── little endian ─────────────────────────────────────────────────────── */

static void fb_put(uint8_t *p, uint64_t v, int bytes) {
    int i;
    for (i = 0; i < bytes; i++) p[i] = (uint8_t)(v >> (8 * i));
}

static uint64_t fb_get(const uint8_t *p, int bytes) {
    uint64_t v = 0;
    int i;
    for (i = 0; i < bytes; i++) v |= (uint64_t)p[i] << (8 * i);
    return v;
}

/* ── the broker ────────────────────────────────────────────────────────── */

typedef struct fake_broker {
    int       listener;
    uint16_t  port;
    pthread_t thread;
    int       gate[2];
    void    (*script)(struct fake_broker *);
    void     *arg;
} fake_broker_t;

typedef struct {
    uint16_t action;
    uint8_t  flags;
    uint32_t len;
    uint64_t seq;
    uint8_t *body;
} fb_frame_t;

typedef struct {
    uint32_t    consumer;
    uint32_t    sub;
    uint64_t    seq;
    const char *subject;
    const void *data;
    uint32_t    len;
} fb_entry_t;

static void fb_listen_on(fake_broker_t *b, uint16_t port) {
    struct sockaddr_in a;
    socklen_t alen = sizeof(a);
    int one = 1;
    b->listener = socket(AF_INET, SOCK_STREAM, 0);
    setsockopt(b->listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    a.sin_port = htons(port);
    if (bind(b->listener, (struct sockaddr *)&a, sizeof(a)) != 0 ||
        listen(b->listener, 16) != 0 ||
        getsockname(b->listener, (struct sockaddr *)&a, &alen) != 0) {
        perror("fake broker");
        exit(1);
    }
    b->port = ntohs(a.sin_port);
}

static void *fb_main(void *arg) {
    fake_broker_t *b = (fake_broker_t *)arg;
    b->script(b);
    return NULL;
}

static void fb_start(fake_broker_t *b, void (*script)(fake_broker_t *), void *arg) {
    memset(b, 0, sizeof(*b));
    signal(SIGPIPE, SIG_IGN);
    b->script = script;
    b->arg = arg;
    if (pipe(b->gate) != 0) exit(1);
    fb_listen_on(b, 0);
    pthread_create(&b->thread, NULL, fb_main, b);
}

static void fb_stop(fake_broker_t *b) {
    pthread_join(b->thread, NULL);
    close(b->listener);
    close(b->gate[0]);
    close(b->gate[1]);
}

/* The test lets the script go on. */
static void fb_open_gate(fake_broker_t *b) {
    if (write(b->gate[1], "x", 1) != 1) exit(1);
}

static void fb_wait_gate(fake_broker_t *b) {
    char x;
    if (read(b->gate[0], &x, 1) != 1) exit(1);
}

/* 0, or -1 when the client hung up; errno says how. */
static int fb_read(int fd, void *to, size_t n) {
    uint8_t *p = (uint8_t *)to;
    while (n > 0) {
        ssize_t got = recv(fd, p, n, 0);
        if (got < 0 && errno == EINTR) continue;
        if (got <= 0) {
            if (got == 0) errno = 0;
            return -1;
        }
        p += got;
        n -= (size_t)got;
    }
    return 0;
}

static int fb_accept(fake_broker_t *b) {
    uint8_t hello[8];
    struct timeval patience;
    int fd = accept(b->listener, NULL, NULL);
    int one = 1;
    if (fd < 0) return -1;
    patience.tv_sec = 20;
    patience.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience));
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (fb_read(fd, hello, sizeof(hello)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

/* The next frame; its body lives until the next call with the same `f`. */
static int fb_next(int fd, fb_frame_t *f) {
    uint8_t h[16];
    if (fb_read(fd, h, sizeof(h)) != 0) return -1;
    f->action = (uint16_t)fb_get(h, 2);
    f->flags = h[2];
    f->len = (uint32_t)fb_get(h + 4, 4);
    f->seq = fb_get(h + 8, 8);
    f->body = (uint8_t *)realloc(f->body, f->len + 1u);
    if (fb_read(fd, f->body, f->len) != 0) return -1;
    f->body[f->len] = 0;
    return 0;
}

/* The next frame of that kind; the others are passed over. */
static int fb_expect(int fd, fb_frame_t *f, uint16_t action) {
    while (fb_next(fd, f) == 0)
        if (f->action == action) return 0;
    return -1;
}

static void fb_send(int fd, const void *data, size_t n) {
    const uint8_t *p = (const uint8_t *)data;
    while (n > 0) {
        ssize_t sent = send(fd, p, n, MSG_NOSIGNAL);
        if (sent < 0 && errno == EINTR) continue;
        if (sent <= 0) return;
        p += sent;
        n -= (size_t)sent;
    }
}

static void fb_answer(int fd, uint16_t action, uint64_t seq,
                      const void *body, uint32_t len) {
    uint8_t *f = (uint8_t *)calloc(1, 16 + (size_t)len);
    fb_put(f, action, 2);
    fb_put(f + 4, len, 4);
    fb_put(f + 8, seq, 8);
    if (len) memcpy(f + 16, body, len);
    fb_send(fd, f, 16 + (size_t)len);
    free(f);
}

static void fb_ok(int fd, uint64_t seq, uint64_t ref) {
    uint8_t body[8];
    fb_put(body, ref, 8);
    fb_answer(fd, FB_REP_OK, seq, body, sizeof(body));
}

static void fb_refuse(int fd, uint64_t seq, uint16_t code) {
    uint8_t body[16];
    memset(body, 0, sizeof(body));
    fb_put(body, seq, 8);
    fb_put(body + 8, code, 2);
    fb_answer(fd, FB_REP_ERROR, seq, body, sizeof(body));
}

/* Returns the frame (free it) and its size. */
static uint8_t *fb_batch_frame(const fb_entry_t *e, int n, size_t *out_len) {
    size_t len = 16 + 4, off;
    uint8_t *f;
    int i;
    for (i = 0; i < n; i++) len += 24 + strlen(e[i].subject) + e[i].len;
    f = (uint8_t *)calloc(1, len);
    fb_put(f, FB_REP_BATCH, 2);
    fb_put(f + 4, 1, 4);
    fb_put(f + 8, len - 16, 4);
    fb_put(f + 16, (uint64_t)n, 2);
    off = 20;
    for (i = 0; i < n; i++) {
        size_t slen = strlen(e[i].subject);
        fb_put(f + off, e[i].consumer, 4);
        fb_put(f + off + 4, e[i].seq, 8);
        fb_put(f + off + 12, slen, 2);
        fb_put(f + off + 16, slen + e[i].len, 4);
        fb_put(f + off + 20, e[i].sub, 4);
        memcpy(f + off + 24, e[i].subject, slen);
        if (e[i].len) memcpy(f + off + 24 + slen, e[i].data, e[i].len);
        off += 24 + slen + e[i].len;
    }
    *out_len = len;
    return f;
}

static void fb_deliver(int fd, const fb_entry_t *e, int n) {
    size_t len;
    uint8_t *f = fb_batch_frame(e, n, &len);
    fb_send(fd, f, len);
    free(f);
}

#define FB_NUMBERED_MAX 1000

/* `n` messages for consumer 7 with the bodies body-<seq>. */
static void fb_deliver_numbered(int fd, uint32_t sub, uint64_t from, int n) {
    static __thread fb_entry_t e[FB_NUMBERED_MAX];
    static __thread char text[FB_NUMBERED_MAX][24];
    int i;
    for (i = 0; i < n; i++) {
        e[i].consumer = 7;
        e[i].sub = sub;
        e[i].seq = from + (uint64_t)i;
        e[i].subject = "a.b";
        e[i].data = text[i];
        e[i].len = (uint32_t)snprintf(text[i], sizeof(text[i]), "body-%llu",
                                      (unsigned long long)e[i].seq);
    }
    fb_deliver(fd, e, n);
}

/* The number behind `"key":` in a JSON body. */
static uint32_t fb_json_u32(const fb_frame_t *f, const char *key) {
    char want[64];
    const char *at;
    snprintf(want, sizeof(want), "\"%s\":", key);
    at = strstr((const char *)f->body, want);
    return at ? (uint32_t)strtoul(at + strlen(want), NULL, 10) : 0;
}

/* Answer the next Subscribe and return the id the client gave it. */
static uint32_t fb_take_subscribe(int fd, fb_frame_t *f, uint64_t mode) {
    uint32_t sub, consumer;
    if (fb_expect(fd, f, FB_SUBSCRIBE) != 0) return 0;
    sub = fb_json_u32(f, "subscription_id");
    consumer = fb_json_u32(f, "consumer_id");
    fb_ok(fd, f->seq, consumer | mode);
    return sub;
}

static arbitro_client_t *fb_dial(const fake_broker_t *b, const arbitro_opts_t *o) {
    arbitro_client_t *c = NULL;
    int rc = arbitro_client_connect("127.0.0.1", b->port, o, &c);
    if (rc != ARBITRO_OK) {
        printf("dial: %s\n", arbitro_err_str(rc));
        exit(1);
    }
    return c;
}

#endif
