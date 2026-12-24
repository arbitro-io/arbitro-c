/* What the application sends leaves in the order of its calls, and all of it.
   No real broker is needed. */

#include "fake_broker.h"

static const uint8_t *B(const char *s) { return (const uint8_t *)s; }

/* The log of what the broker got: one letter per thing, in order. */
typedef struct {
    char     what[4096];
    int      len;
    uint64_t acked, nacked;
    uint64_t seq_sum;
    uint32_t delays[8];
    int      delay_count;
} log_t;

static void put(log_t *l, char c) {
    if (l->len < (int)sizeof(l->what) - 1) l->what[l->len++] = c;
}

static void write_down(log_t *l, const fb_frame_t *f) {
    uint32_t i, n;
    switch (f->action) {
    case FB_PUBLISH:     put(l, 'P'); break;
    case FB_UNSUBSCRIBE: put(l, 'U'); break;
    case FB_DISCONNECT:  put(l, 'D'); break;
    case FB_CRON_ACK:    put(l, 'C'); break;
    case FB_SUBSCRIBE:   put(l, 'S'); break;
    case FB_ACK:
        put(l, 'A');
        l->acked++;
        l->seq_sum += fb_get(f->body + 8, 8);
        break;
    case FB_NACK:
        put(l, 'N');
        l->nacked++;
        if (l->delay_count < 8) l->delays[l->delay_count++] = 0;
        break;
    case FB_BATCH_ACK:
    case FB_BATCH_NACK:
        n = (uint32_t)fb_get(f->body + 4, 4);
        for (i = 0; i < n; i++) {
            const uint8_t *e = f->body + 8 + i * 16;
            if (f->action == FB_BATCH_ACK) {
                put(l, 'A');
                l->acked++;
                l->seq_sum += fb_get(e, 8);
            } else {
                put(l, 'N');
                l->nacked++;
                if (l->delay_count < 8) l->delays[l->delay_count++] = (uint32_t)fb_get(e + 12, 4);
            }
        }
        break;
    default: break;
    }
}

/* ── one of each ──────────────────────────────────────────────────────── */

static void write_all_down(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, sub, 1, 6);
    while (fb_next(fd, &f) == 0) {
        write_down((log_t *)b->arg, &f);
        if (f.action == FB_UNSUBSCRIBE) fb_ok(fd, f.seq, 0);
    }
    free(f.body);
    close(fd);
}

static void on_one_of_each(arbitro_msg_t *m, void *ud) {
    int *failed = (int *)ud;
    int rc = ARBITRO_OK;
    switch (m->seq) {
    case 1: rc = arbitro_msg_ack(m); break;
    case 2: rc = arbitro_msg_nack(m); break;
    case 3: rc = arbitro_msg_nack_delay(m, 1500); break;
    case 4: rc = arbitro_msg_nack_delay(m, 2500); break;
    case 5: rc = arbitro_publish(m->client, 1, B("a"), 1, B("x"), 1); break;
    default: rc = arbitro_msg_ack(m); break;
    }
    if (rc != ARBITRO_OK) (*failed)++;
    if (m->seq == 6) arbitro_client_stop(m->client);
}

static int in_call_order(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    log_t l = {0};
    int failed = 0;
    fb_start(&b, write_all_down, &l);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_one_of_each, &failed) == 0, "subscribe");
    CHECK(arbitro_client_run(c) == ARBITRO_OK, "run");
    CHECK(arbitro_unsubscribe(c, 7) == ARBITRO_OK, "unsubscribe");
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(failed == 0, "%d calls failed", failed);
    CHECK(strcmp(l.what, "ANNNPAUD") == 0, "the broker got %s", l.what);
    CHECK(l.delay_count == 3 && l.delays[0] == 0 && l.delays[1] == 1500 && l.delays[2] == 2500,
          "delays %u %u %u", l.delays[0], l.delays[1], l.delays[2]);
    return 1;
}

/* A request does not overtake what was published before it. */
static void answer_and_write_down(fake_broker_t *b) {
    fb_frame_t f = {0};
    log_t *l = (log_t *)b->arg;
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_GET_STREAM) { put(l, 'G'); fb_ok(fd, f.seq, 5); }
        else write_down(l, &f);
    }
    free(f.body);
    close(fd);
}

static int publishes_before_a_request(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    arbitro_stream_info_t info;
    log_t l = {0};
    fb_start(&b, answer_and_write_down, &l);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_publish(c, 1, B("a"), 1, B("x"), 1) == 0, "publish");
    CHECK(arbitro_stream_info(c, "s", &info) == 0, "stream_info");
    CHECK(arbitro_publish(c, 1, B("a"), 1, B("x"), 1) == 0, "publish");
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(strcmp(l.what, "PGPD") == 0, "the broker got %s", l.what);
    return 1;
}

/* ── many ─────────────────────────────────────────────────────────────── */

#define MANY 100000

typedef struct { log_t log; int deaf_ms; } many_t;

/* Sends all messages, and only then begins to read. */
static void deliver_many(fake_broker_t *b) {
    many_t *m = (many_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b), i;
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    for (i = 0; i < MANY; i += 1000) fb_deliver_numbered(fd, sub, 1 + (uint64_t)i, 1000);
    fb_sleep(m->deaf_ms);
    while (fb_next(fd, &f) == 0) write_down(&m->log, &f);
    free(f.body);
    close(fd);
}

typedef struct { int hits, failed, nack; } count_t;

static void on_count(arbitro_msg_t *m, void *ud) {
    count_t *n = (count_t *)ud;
    int rc = n->nack && m->seq % 2 ? arbitro_msg_nack_delay(m, 250) : arbitro_msg_ack(m);
    if (rc != ARBITRO_OK) n->failed++;
    n->hits++;
}

static int burst(int nack, int nonblock) {
    fake_broker_t b;
    arbitro_opts_t o;
    arbitro_client_t *c;
    count_t n = {0};
    many_t m;
    uint64_t end = fb_now() + 10000, want = MANY;
    int rc = ARBITRO_OK;
    memset(&m, 0, sizeof(m));
    m.deaf_ms = 300;
    n.nack = nack;
    arbitro_opts_init(&o);
    o.send_buf_size = 16 * 1024;
    fb_start(&b, deliver_many, &m);
    c = fb_dial(&b, &o);
    CHECK(arbitro_subscribe(c, 1, 7, on_count, &n) == 0, "subscribe");
    if (nonblock) CHECK(arbitro_client_set_nonblock(c, 1) == 0, "nonblock");
    while (n.hits < MANY && fb_now() < end) {
        rc = arbitro_client_poll(c, 20);
        CHECK(rc == ARBITRO_OK || rc == ARBITRO_ERR_TIMEOUT || rc == ARBITRO_ERR_WOULDBLOCK,
              "poll after %d: %s", n.hits, arbitro_err_str(rc));
    }
    CHECK(n.hits == MANY, "%d messages", n.hits);
    CHECK(n.failed == 0, "%d calls failed", n.failed);
    /* Closing alone gives up after a second, and a slow machine needs more. */
    while ((rc = arbitro_client_flush(c)) == ARBITRO_ERR_WOULDBLOCK && fb_now() < end)
        arbitro_client_poll(c, 20);
    CHECK(rc == ARBITRO_OK, "flush: %s", arbitro_err_str(rc));
    rc = arbitro_client_close(c);
    CHECK(rc == ARBITRO_OK, "close: %s", arbitro_err_str(rc));
    fb_stop(&b);
    if (nack) want /= 2;
    CHECK(m.log.acked == want, "%llu acks", (unsigned long long)m.log.acked);
    CHECK(m.log.nacked == MANY - want, "%llu nacks", (unsigned long long)m.log.nacked);
    if (!nack)
        CHECK(m.log.seq_sum == (uint64_t)MANY * (MANY + 1) / 2, "not each one once");
    return 1;
}

static int acks_in_a_burst(void)          { return burst(0, 0); }
static int acks_in_a_burst_nonblock(void) { return burst(0, 1); }
static int nacks_in_a_burst(void)         { return burst(1, 0); }

/* ── batches of more than one frame ───────────────────────────────────── */

typedef struct { int refuse, frames, entries; } batches_t;

static void take_batches(fake_broker_t *b) {
    batches_t *s = (batches_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_expect(fd, &f, FB_PUBLISH_BATCH) == 0) {
        s->entries += (int)fb_get(f.body + 4, 4);
        if (++s->frames == s->refuse) fb_refuse(fd, f.seq, 0x0103);
        else fb_ok(fd, f.seq, (uint64_t)s->entries);
    }
    free(f.body);
    close(fd);
}

/* 600 entries are three frames. */
static int every_part_of_a_batch_counts(void) {
    static arbitro_batch_entry_t e[600];
    int i, refuse;
    for (i = 0; i < 600; i++) {
        e[i].subject = B("a.b");
        e[i].subject_len = 3;
        e[i].payload = B("x");
        e[i].payload_len = 1;
    }
    for (refuse = 0; refuse <= 3; refuse++) {
        fake_broker_t b;
        batches_t s = {0};
        arbitro_client_t *c;
        uint64_t first = 0;
        int rc;
        s.refuse = refuse;
        fb_start(&b, take_batches, &s);
        c = fb_dial(&b, NULL);
        rc = arbitro_publish_batch_sync(c, 1, e, 600, &first);
        arbitro_client_close(c);
        fb_stop(&b);
        CHECK(rc == (refuse ? ARBITRO_ERR_BROKER : ARBITRO_OK), "part %d refused: %s", refuse,
              arbitro_err_str(rc));
        if (refuse) continue;
        CHECK(s.frames == 3 && s.entries == 600, "%d in %d frames", s.entries, s.frames);
        CHECK(first == 256, "the number of the first part, and not %llu", (unsigned long long)first);
    }
    return 1;
}

/* ── cron ─────────────────────────────────────────────────────────────── */

static void fire(int fd, const char *name) {
    uint8_t body[64] = {0};
    size_t n = strlen(name);
    fb_put(body, n, 2);
    fb_put(body + 10, 1, 8);
    memcpy(body + 18, name, n);
    fb_answer(fd, FB_CRON_FIRE, 0, body, (uint32_t)(18 + n));
}

typedef struct { int ok, bad; } cron_acks_t;

static void fire_around_the_reply(fake_broker_t *b) {
    cron_acks_t *a = (cron_acks_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    if (fb_expect(fd, &f, FB_CREATE_CRON) == 0) {
        fire(fd, "tick");
        fb_ok(fd, f.seq, 0);
        fire(fd, "nobody");
    }
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_DELETE_CRON) {
            fb_refuse(fd, f.seq, 0x0502);
            fire(fd, "tick");
        }
        if (f.action == FB_CRON_ACK) {
            if (f.body[2]) a->bad++;
            else a->ok++;
        }
    }
    free(f.body);
    close(fd);
}

static int on_tick(const arbitro_cron_fire_t *fire_, void *ud) {
    (void)fire_;
    (*(int *)ud)++;
    return 0;
}

static int crons_are_answered(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    cron_acks_t a = {0};
    int ticks = 0, i, rc;
    fb_start(&b, fire_around_the_reply, &a);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_cron_create(c, "tick", "* * * * *", NULL, on_tick, &ticks) == 0, "create");
    for (i = 0; i < 10; i++) arbitro_client_poll(c, 10);
    CHECK(ticks == 1, "%d ticks: the one before the reply is lost", ticks);
    rc = arbitro_cron_delete(c, "tick");
    CHECK(rc == ARBITRO_ERR_BROKER, "delete: %s", arbitro_err_str(rc));
    for (i = 0; i < 10; i++) arbitro_client_poll(c, 10);
    CHECK(ticks == 2, "%d ticks: a cron that was not deleted still counts", ticks);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(a.ok == 2 && a.bad == 1, "%d answered well, %d as nobody's", a.ok, a.bad);
    return 1;
}

int main(void) {
    printf("=== outgoing ===\n");
    fb_run("acks, nacks, publishes and unsubscribe in call order", 10, in_call_order);
    fb_run("a request does not overtake a publish", 10, publishes_before_a_request);
    fb_run("100,000 acks in a burst", 20, acks_in_a_burst);
    fb_run("100,000 acks in a burst, nonblocking", 20, acks_in_a_burst_nonblock);
    fb_run("50,000 nacks with a delay among 50,000 acks", 20, nacks_in_a_burst);
    fb_run("every part of a batch counts", 10, every_part_of_a_batch_counts);
    fb_run("every fire of a cron is answered", 10, crons_are_answered);
    return fb_summary();
}
