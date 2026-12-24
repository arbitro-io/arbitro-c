/* The connection against a broker that is slow, silent, or answers at a bad
   moment. No real broker is needed. */

#include "fake_broker.h"

static const uint8_t *B(const char *s) { return (const uint8_t *)s; }

static arbitro_opts_t opts_with(uint32_t request_ms) {
    arbitro_opts_t o;
    arbitro_opts_init(&o);
    o.request_timeout_ms = request_ms;
    return o;
}

typedef struct {
    int      hits;
    uint64_t seqs[256];
    char     data[256][16];
    int      depth, nested;
    int      failed;
} seen_t;

static void note(seen_t *s, const arbitro_msg_t *m) {
    if (s->hits >= 256) return;
    s->seqs[s->hits] = m->seq;
    snprintf(s->data[s->hits], sizeof(s->data[0]), "%.*s",
             (int)(m->data_len < 15 ? m->data_len : 15), (const char *)m->data);
    s->hits++;
}

static void on_note(arbitro_msg_t *m, void *ud) {
    note((seen_t *)ud, m);
    arbitro_msg_ack(m);
}

static int poll_until(arbitro_client_t *c, const int *hits, int want, int ms) {
    uint64_t end = fb_now() + (uint64_t)ms;
    while (*hits < want && fb_now() < end) {
        int rc = arbitro_client_poll(c, 20);
        if (rc != ARBITRO_OK && rc != ARBITRO_ERR_TIMEOUT) return rc;
    }
    return ARBITRO_OK;
}

/* ── a broker that answers everything ─────────────────────────────────── */

static void answer_all(fake_broker_t *b) {
    fb_frame_t f = {0};
    uint64_t n = 0;
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_DISCONNECT) break;
        if (f.action == FB_PUBLISH) fb_ok(fd, f.seq, ++n);
    }
    *(uint64_t *)b->arg = n;
    free(f.body);
    close(fd);
}

static int publish_burst(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    uint64_t got = 0, seq = 0;
    int i, rc = 0;
    fb_start(&b, answer_all, &got);
    c = fb_dial(&b, NULL);
    for (i = 0; i < 300000 && rc == ARBITRO_OK; i++)
        rc = arbitro_publish(c, 1, B("a.b"), 3, B("0123456789"), 10);
    CHECK(rc == ARBITRO_OK, "publish %d: %s", i, arbitro_err_str(rc));
    rc = arbitro_publish_sync(c, 1, B("a.b"), 3, B("last"), 4, &seq);
    CHECK(rc == ARBITRO_OK, "%s", arbitro_err_str(rc));
    CHECK(seq == 300001, "seq %llu", (unsigned long long)seq);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(got == 300001, "the broker got %llu", (unsigned long long)got);
    return 1;
}

/* ── requests made inside a callback ──────────────────────────────────── */

#define BATCH 20

/* Every publish that waits is answered after another whole batch. */
static void deliver_more_before_each_reply(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b), rounds = 0;
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, sub, 1, BATCH);
    while (fb_next(fd, &f) == 0) {
        if (f.action != FB_PUBLISH) continue;
        if (++rounds < 5) fb_deliver_numbered(fd, sub, 1 + (uint64_t)rounds * BATCH, BATCH);
        fb_ok(fd, f.seq, (uint64_t)rounds);
    }
    free(f.body);
    close(fd);
}

static void on_msg_publish_and_wait(arbitro_msg_t *m, void *ud) {
    seen_t *s = (seen_t *)ud;
    uint64_t seq;
    if (s->depth) s->nested = 1;
    s->depth++;
    if (arbitro_publish_sync(m->client, 1, B("out"), 3, B("x"), 1, &seq) != ARBITRO_OK)
        s->failed++;
    note(s, m);
    arbitro_msg_ack(m);
    s->depth--;
}

static int request_in_callback(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(2000);
    arbitro_client_t *c;
    static seen_t s;
    int i, rc;
    fb_start(&b, deliver_more_before_each_reply, NULL);
    c = fb_dial(&b, &o);
    CHECK(arbitro_subscribe(c, 1, 7, on_msg_publish_and_wait, &s) == 0, "subscribe");
    rc = poll_until(c, &s.hits, 5 * BATCH, 5000);
    CHECK(rc == ARBITRO_OK, "%s", arbitro_err_str(rc));
    CHECK(s.hits == 5 * BATCH, "%d of %d messages", s.hits, 5 * BATCH);
    CHECK(!s.nested, "a message was handed over while the one before was handled");
    CHECK(s.failed == 0, "%d publishes failed", s.failed);
    for (i = 0; i < s.hits; i++) {
        char want[16];
        snprintf(want, sizeof(want), "body-%d", i + 1);
        CHECK(s.seqs[i] == (uint64_t)i + 1 && strcmp(s.data[i], want) == 0,
              "message %d is seq %llu '%s'", i + 1,
              (unsigned long long)s.seqs[i], s.data[i]);
    }
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

#define HELD_STEP 65536
#define HELD_STEPS 16

static void deliver_a_backlog_before_the_reply(fake_broker_t *b) {
    fb_frame_t f = {0};
    fb_entry_t e = {7, 0, 1, "a.b", NULL, HELD_STEP};
    uint8_t *data = (uint8_t *)calloc(1, HELD_STEP);
    int fd = fb_accept(b), i;
    e.data = data;
    e.sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, e.sub, 100, 1);
    if (fb_expect(fd, &f, FB_PUBLISH) == 0) {
        for (i = 0; i < HELD_STEPS; i++, e.seq++) fb_deliver(fd, &e, 1);
        fb_ok(fd, f.seq, 1);
    }
    while (fb_next(fd, &f) == 0) {}
    free(data);
    free(f.body);
    close(fd);
}

typedef struct { int hits; int first_rc; } held_t;

static void on_first_publish_and_wait(arbitro_msg_t *m, void *ud) {
    held_t *h = (held_t *)ud;
    uint64_t seq;
    if (h->hits++ == 0)
        h->first_rc = arbitro_publish_sync(m->client, 1, B("out"), 3, B("x"), 1, &seq);
}

static int reply_behind_a_backlog(size_t limit, int want) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(500);
    arbitro_client_t *c;
    held_t h = {0, 0};
    int rc;
    o.max_buffered_bytes = limit;
    fb_start(&b, deliver_a_backlog_before_the_reply, NULL);
    c = fb_dial(&b, &o);
    CHECK(arbitro_subscribe(c, 1, 7, on_first_publish_and_wait, &h) == 0, "subscribe");
    rc = poll_until(c, &h.hits, 1 + HELD_STEPS, 5000);
    CHECK(rc == ARBITRO_OK, "poll: %s", arbitro_err_str(rc));
    CHECK(h.first_rc == want, "the publish: %s", arbitro_err_str(h.first_rc));
    CHECK(h.hits == 1 + HELD_STEPS, "%d of %d messages", h.hits, 1 + HELD_STEPS);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static int backlog_over_the_limit(void) {
    return reply_behind_a_backlog(HELD_STEP * 4, ARBITRO_ERR_TIMEOUT);
}
static int backlog_under_the_default(void) { return reply_behind_a_backlog(0, ARBITRO_OK); }

/* ── a delivery that outruns the reply to its subscribe ───────────────── */

static void deliver_then_answer(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    if (fb_expect(fd, &f, FB_SUBSCRIBE) == 0) {
        uint32_t sub = fb_json_u32(&f, "subscription_id");
        fb_deliver_numbered(fd, sub, 1, 3);
        fb_ok(fd, f.seq, 7);
    }
    if (fb_expect(fd, &f, FB_SUBSCRIBE_BATCH) == 0) {
        char yes[] = "{\"ok\":1,\"errors\":[],\"fanout_consumers\":[]}";
        uint32_t sub = fb_json_u32(&f, "subscription_id");
        fb_deliver_numbered(fd, sub, 11, 3);
        fb_answer(fd, FB_REP_SUB_BATCH, f.seq, yes, sizeof(yes) - 1);
    }
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int delivery_before_reply(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    static seen_t one, many;
    arbitro_sub_entry_t e = {0};
    fb_start(&b, deliver_then_answer, NULL);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_note, &one) == 0, "subscribe");
    poll_until(c, &one.hits, 3, 500);
    CHECK(one.hits == 3, "%d of 3 after subscribe", one.hits);
    e.cb = on_note;
    e.userdata = &many;
    CHECK(arbitro_subscribe_batch(c, 1, 7, &e, 1, NULL) == 0, "subscribe_batch");
    poll_until(c, &many.hits, 3, 500);
    CHECK(many.hits == 3, "%d of 3 after subscribe_batch", many.hits);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* A refused subscription leaves nothing behind. */
static void refuse_every_subscribe(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0)
        if (f.action == FB_SUBSCRIBE || f.action == FB_SUBSCRIBE_BATCH)
            fb_refuse(fd, f.seq, 0x0306);
    free(f.body);
    close(fd);
}

static int refused_subscribe(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    arbitro_metrics_t m;
    arbitro_sub_entry_t e = {0};
    int i, rc;
    fb_start(&b, refuse_every_subscribe, NULL);
    c = fb_dial(&b, NULL);
    e.cb = on_note;
    for (i = 0; i < 100; i++) {
        rc = arbitro_subscribe(c, 1, 7, on_note, NULL);
        CHECK(rc == ARBITRO_ERR_BROKER, "round %d: subscribe: %s", i, arbitro_err_str(rc));
        rc = arbitro_subscribe_batch(c, 1, 7, &e, 1, NULL);
        CHECK(rc == ARBITRO_ERR_BROKER, "round %d: subscribe_batch: %s", i, arbitro_err_str(rc));
    }
    arbitro_client_metrics(c, &m);
    CHECK(m.active_subs == 0, "%u subscriptions left", m.active_subs);
    CHECK(m.pending_requests == 0, "%u requests left", m.pending_requests);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* The broker may have opened it all the same, and would deliver to nobody. */
static void never_answer_a_subscribe(fake_broker_t *b) {
    uint32_t *subs = (uint32_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_SUBSCRIBE) subs[0] = fb_json_u32(&f, "subscription_id");
        if (f.action == FB_UNSUBSCRIBE) subs[1] = fb_json_u32(&f, "subscription_id");
    }
    free(f.body);
    close(fd);
}

static int unanswered_subscribe(void) {
    fake_broker_t b;
    arbitro_opts_t o;
    arbitro_client_t *c;
    uint32_t subs[2] = {0, 0};
    int rc;
    arbitro_opts_init(&o);
    o.request_timeout_ms = 100;
    fb_start(&b, never_answer_a_subscribe, subs);
    c = fb_dial(&b, &o);
    rc = arbitro_subscribe(c, 1, 7, on_note, NULL);
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "subscribe: %s", arbitro_err_str(rc));
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(subs[0] != 0 && subs[1] == subs[0], "opened %u, took back %u", subs[0], subs[1]);
    return 1;
}

/* ── one delivery, several subscriptions of the consumer ──────────────── */

static void two_subscriptions(fake_broker_t *b) {
    fb_frame_t f = {0};
    uint64_t mode = *(uint64_t *)b->arg;
    int fd = fb_accept(b);
    fb_take_subscribe(fd, &f, mode);
    fb_deliver_numbered(fd, fb_take_subscribe(fd, &f, mode), 1, 1);
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int copies_in_mode(uint64_t mode, int want_first) {
    fake_broker_t b;
    arbitro_client_t *c;
    static seen_t first, second;
    int quiet = 0;
    memset(&first, 0, sizeof(first));
    memset(&second, 0, sizeof(second));
    fb_start(&b, two_subscriptions, &mode);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_note, &first) == 0, "first");
    CHECK(arbitro_subscribe(c, 1, 7, on_note, &second) == 0, "second");
    poll_until(c, &second.hits, 1, 500);
    poll_until(c, &quiet, 1, 50);
    CHECK(second.hits == 1, "the one that was picked got %d", second.hits);
    CHECK(first.hits == want_first, "the other one got %d, not %d", first.hits, want_first);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static int queue_goes_to_one(void)  { return copies_in_mode(0, 0); }
static int fanout_goes_to_all(void) { return copies_in_mode(FB_FANOUT, 1); }

/* ── frames of every size ─────────────────────────────────────────────── */

#define BIG (3u << 20)

static void send_one_big(fake_broker_t *b) {
    fb_frame_t f = {0};
    fb_entry_t e = {7, 0, 1, "a.b", NULL, BIG};
    uint8_t *data = (uint8_t *)malloc(BIG);
    int fd = fb_accept(b);
    memset(data, 'z', BIG);
    e.data = data;
    e.sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver(fd, &e, 1);
    fb_deliver_numbered(fd, e.sub, 2, 1);
    while (fb_next(fd, &f) == 0) {}
    free(data);
    free(f.body);
    close(fd);
}

typedef struct { int hits; uint32_t len; int intact; } big_t;

static void on_big(arbitro_msg_t *m, void *ud) {
    big_t *g = (big_t *)ud;
    if (g->hits++ == 0) {
        g->len = m->data_len;
        g->intact = m->data[0] == 'z' && m->data[m->data_len - 1] == 'z';
    }
    arbitro_msg_ack(m);
}

static int frame_larger_than_the_buffer(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    big_t g = {0};
    int rc;
    fb_start(&b, send_one_big, NULL);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_big, &g) == 0, "subscribe");
    rc = poll_until(c, &g.hits, 2, 5000);
    CHECK(rc == ARBITRO_OK, "poll: %s", arbitro_err_str(rc));
    CHECK(g.hits == 2 && g.len == BIG && g.intact, "%d messages, the first of %u", g.hits, g.len);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* Half a reply, and then nothing. */
static void half_a_frame(fake_broker_t *b) {
    uint8_t half[12] = {0};
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    if (fb_expect(fd, &f, FB_PUBLISH) == 0) {
        fb_put(half, FB_REP_OK, 2);
        fb_put(half + 4, 8, 4);
        fb_send(fd, half, sizeof(half));
    }
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int half_a_frame_keeps_the_deadline(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(300);
    arbitro_client_t *c;
    uint64_t seq, t0;
    int rc;
    fb_start(&b, half_a_frame, NULL);
    c = fb_dial(&b, &o);
    t0 = fb_now();
    rc = arbitro_publish_sync(c, 1, B("a"), 1, B("x"), 1, &seq);
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "%s", arbitro_err_str(rc));
    rc = arbitro_client_poll(c, 100);
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "poll: %s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1500, "it took %d ms", (int)(fb_now() - t0));
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* A payload above 64 KB with a buffer that has room for it. */
static int large_publish_and_wait(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(3000);
    arbitro_client_t *c;
    uint64_t got = 0, seq = 0;
    uint8_t *p = (uint8_t *)calloc(1, 900000);
    arbitro_header_t h = {B("k"), 1, B("v"), 1};
    int rc;
    o.frame_buf_size = 1 << 20;
    fb_start(&b, answer_all, &got);
    c = fb_dial(&b, &o);
    rc = arbitro_publish_sync(c, 1, B("a"), 1, p, 900000, &seq);
    CHECK(rc == ARBITRO_OK && seq == 1, "publish_sync: %s", arbitro_err_str(rc));
    rc = arbitro_publish_sync_with_id(c, 1, B("a"), 1, B("id"), 2, p, 900000, &seq);
    CHECK(rc == ARBITRO_OK && seq == 2, "publish_sync_with_id: %s", arbitro_err_str(rc));
    arbitro_client_close(c);
    fb_stop(&b);

    fb_start(&b, answer_all, &got);
    c = fb_dial(&b, NULL);
    rc = arbitro_publish_with_headers(c, 1, B("a"), 1, &h, 1, p, 900000);
    CHECK(rc == ARBITRO_ERR_TOOLARGE, "with headers: %s", arbitro_err_str(rc));
    rc = arbitro_publish_sync(c, 1, B("a"), 1, p, 900000, &seq);
    CHECK(rc == ARBITRO_ERR_TOOLARGE, "publish_sync: %s", arbitro_err_str(rc));
    arbitro_client_close(c);
    fb_stop(&b);
    free(p);
    return 1;
}

/* ── a broker that does not read ──────────────────────────────────────── */

static void read_nothing(fake_broker_t *b) {
    int fd = fb_accept(b);
    fb_wait_gate(b);
    close(fd);
}

static int deaf_broker(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(300);
    arbitro_client_t *c;
    uint8_t body[1000] = {0};
    uint64_t t0 = fb_now();
    int i, rc = ARBITRO_OK;
    o.send_buf_size = 64 * 1024;
    fb_start(&b, read_nothing, NULL);
    c = fb_dial(&b, &o);
    for (i = 0; i < 100000 && rc == ARBITRO_OK; i++)
        rc = arbitro_publish(c, 1, B("a"), 1, body, sizeof(body));
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "after %d publishes: %s", i, arbitro_err_str(rc));
    t0 = fb_now() - t0;
    CHECK(t0 < 2000, "it took %d ms", (int)t0);
    t0 = fb_now();
    arbitro_client_close(c);
    CHECK(fb_now() - t0 < 2500, "close took %d ms", (int)(fb_now() - t0));
    fb_open_gate(&b);
    fb_stop(&b);
    return 1;
}

/* ── ping ─────────────────────────────────────────────────────────────── */

typedef struct { int pongs; uint64_t published; int polluted; } pings_t;

/* Ping while the client can not write, then read all of it. */
static void ping_then_listen(fake_broker_t *b) {
    pings_t *p = (pings_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    fb_wait_gate(b);
    fb_answer(fd, FB_PING, 77, NULL, 0);
    fb_wait_gate(b);
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_PONG && f.seq == 77) p->pongs++;
        else if (f.action == FB_PUBLISH) p->published++;
        else if (f.action != FB_DISCONNECT) p->polluted++;
    }
    free(f.body);
    close(fd);
}

static int pong_waits_for_room(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(1000);
    arbitro_client_t *c;
    uint8_t body[1000] = {0};
    pings_t p = {0};
    uint64_t sent = 0;
    int i, rc = ARBITRO_OK;
    o.send_buf_size = 64 * 1024;
    fb_start(&b, ping_then_listen, &p);
    c = fb_dial(&b, &o);
    CHECK(arbitro_client_set_nonblock(c, 1) == ARBITRO_OK, "nonblock");
    for (i = 0; i < 100000; i++) {
        rc = arbitro_publish(c, 1, B("a"), 1, body, sizeof(body));
        if (rc != ARBITRO_OK) break;
        sent++;
    }
    CHECK(rc == ARBITRO_ERR_WOULDBLOCK, "%s", arbitro_err_str(rc));
    fb_open_gate(&b);
    for (i = 0; i < 20; i++) {
        rc = arbitro_client_poll(c, 5);
        CHECK(rc == ARBITRO_OK || rc == ARBITRO_ERR_TIMEOUT || rc == ARBITRO_ERR_WOULDBLOCK,
              "poll: %s", arbitro_err_str(rc));
    }
    CHECK(arbitro_client_is_connected(c), "the client gave the connection up");
    fb_open_gate(&b);
    for (i = 0; i < 100; i++) arbitro_client_poll(c, 5);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(p.pongs == 1, "%d pongs", p.pongs);
    CHECK(p.published == sent, "%llu of %llu publishes", (unsigned long long)p.published,
          (unsigned long long)sent);
    CHECK(p.polluted == 0, "%d broken frames", p.polluted);
    return 1;
}

static void answer_no_ping(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int dead_peer_is_noticed(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(1000);
    arbitro_client_t *c;
    uint64_t t0;
    int rc;
    o.keepalive_interval_ms = 100;
    o.keepalive_timeout_ms = 200;
    fb_start(&b, answer_no_ping, NULL);
    c = fb_dial(&b, &o);
    t0 = fb_now();
    rc = arbitro_client_run(c);
    CHECK(rc == ARBITRO_ERR_CLOSED, "run: %s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 2000, "after %d ms", (int)(fb_now() - t0));
    CHECK(!arbitro_client_is_connected(c), "still connected");
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static void answer_pings(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, sub, 1, 1);
    while (fb_next(fd, &f) == 0)
        if (f.action == FB_PING) fb_answer(fd, FB_PONG, f.seq, NULL, 0);
    free(f.body);
    close(fd);
}

static void on_slow(arbitro_msg_t *m, void *ud) {
    fb_sleep(500);
    note((seen_t *)ud, m);
    arbitro_msg_ack(m);
}

/* The application was busy, the broker was not silent. */
static int busy_is_not_dead(void) {
    fake_broker_t b;
    arbitro_opts_t o = opts_with(1000);
    arbitro_client_t *c;
    static seen_t s;
    uint64_t end;
    int rc = ARBITRO_OK;
    o.keepalive_interval_ms = 50;
    o.keepalive_timeout_ms = 200;
    fb_start(&b, answer_pings, NULL);
    c = fb_dial(&b, &o);
    end = fb_now() + 150;
    while (fb_now() < end) arbitro_client_poll(c, 10);
    CHECK(arbitro_subscribe(c, 1, 7, on_slow, &s) == 0, "subscribe");
    poll_until(c, &s.hits, 1, 2000);
    end = fb_now() + 300;
    while (fb_now() < end && (rc == ARBITRO_OK || (rc == ARBITRO_ERR_TIMEOUT && arbitro_client_is_connected(c))))
        rc = arbitro_client_poll(c, 10);
    CHECK(arbitro_client_is_connected(c), "given up: %s", arbitro_err_str(rc));
    CHECK(s.hits == 1, "%d", s.hits);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── closing ──────────────────────────────────────────────────────────── */

typedef struct { int publishes, acks, disconnects, last, reset; } goodbye_t;

static void listen_late(fake_broker_t *b) {
    goodbye_t *g = (goodbye_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b), i;
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, sub, 1, 1);
    fb_wait_gate(b);
    for (i = 0; i < 50; i++) fb_deliver_numbered(fd, sub, 2 + (uint64_t)i, 1);
    fb_wait_gate(b);
    fb_sleep(50);
    while (fb_next(fd, &f) == 0) {
        g->last = f.action;
        if (f.action == FB_PUBLISH) g->publishes++;
        if (f.action == FB_ACK) g->acks++;
        if (f.action == FB_BATCH_ACK) g->acks += (int)fb_get(f.body + 4, 4);
        if (f.action == FB_DISCONNECT) g->disconnects++;
    }
    g->reset = errno == ECONNRESET;
    free(f.body);
    close(fd);
}

/* What was queued leaves, although the broker reads late and has written what
   nobody takes any more. */
static int close_sends_what_is_queued(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    static seen_t s;
    goodbye_t g = {0};
    int i;
    fb_start(&b, listen_late, &g);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_note, &s) == 0, "subscribe");
    poll_until(c, &s.hits, 1, 1000);
    CHECK(s.hits == 1, "no message");
    for (i = 0; i < 100; i++)
        CHECK(arbitro_publish(c, 1, B("a"), 1, B("x"), 1) == 0, "publish %d", i);
    fb_open_gate(&b);
    fb_sleep(30);
    fb_open_gate(&b);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(!g.reset, "the connection was reset");
    CHECK(g.acks == 1, "%d acks", g.acks);
    CHECK(g.publishes == 100, "%d publishes", g.publishes);
    CHECK(g.disconnects == 1 && g.last == FB_DISCONNECT, "last frame 0x%04x", g.last);
    return 1;
}

static void hang_up_at_once(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    fb_expect(fd, &f, FB_PUBLISH);
    free(f.body);
    close(fd);
}

/* Without a reconnect the end is told, by every call and at once. */
static int calls_after_the_end(void) {
    fake_broker_t b;
    arbitro_client_t *c;
    uint64_t seq, t0;
    int rc;
    fb_start(&b, hang_up_at_once, NULL);
    c = fb_dial(&b, NULL);
    t0 = fb_now();
    rc = arbitro_publish_sync(c, 1, B("a"), 1, B("x"), 1, &seq);
    CHECK(rc == ARBITRO_ERR_CLOSED, "publish_sync: %s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1000, "after %d ms", (int)(fb_now() - t0));
    CHECK(!arbitro_client_is_connected(c), "still connected");
    rc = arbitro_publish(c, 1, B("a"), 1, B("x"), 1);
    CHECK(rc == ARBITRO_ERR_CLOSED, "publish: %s", arbitro_err_str(rc));
    rc = arbitro_publish_sync(c, 1, B("a"), 1, B("x"), 1, &seq);
    CHECK(rc == ARBITRO_ERR_CLOSED, "publish_sync: %s", arbitro_err_str(rc));
    rc = arbitro_client_poll(c, 10);
    CHECK(rc == ARBITRO_ERR_CLOSED, "poll: %s", arbitro_err_str(rc));
    rc = arbitro_client_run(c);
    CHECK(rc == ARBITRO_ERR_CLOSED, "run: %s", arbitro_err_str(rc));
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── nonsense from the broker ─────────────────────────────────────────── */

static void send_garbage(fake_broker_t *b) {
    fb_frame_t f = {0};
    int kind = *(int *)b->arg;
    int fd = fb_accept(b);
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    if (kind == 0) {
        fb_answer(fd, 0x7777, 1, "what?", 5);
        fb_deliver_numbered(fd, sub, 1, 1);
    } else if (kind == 1) {
        uint8_t h[16] = {0};
        fb_put(h, FB_REP_OK, 2);
        fb_put(h + 4, 0xFFFFFFF0u, 4);
        fb_send(fd, h, sizeof(h));
    } else {
        uint8_t body[4] = {9, 0, 0, 0};
        uint8_t h[16] = {0};
        fb_put(h, FB_REP_BATCH, 2);
        fb_put(h + 8, sizeof(body), 4);
        fb_send(fd, h, sizeof(h));
        fb_send(fd, body, sizeof(body));
    }
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int garbage(int kind, int want) {
    fake_broker_t b;
    arbitro_client_t *c;
    static seen_t s;
    int rc;
    memset(&s, 0, sizeof(s));
    fb_start(&b, send_garbage, &kind);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_note, &s) == 0, "subscribe");
    rc = poll_until(c, &s.hits, 1, 500);
    CHECK(rc == want, "%s", arbitro_err_str(rc));
    CHECK(arbitro_client_is_connected(c) == (want == ARBITRO_OK), "connected: %d",
          arbitro_client_is_connected(c));
    CHECK(s.hits == (want == ARBITRO_OK), "%d messages", s.hits);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── closed by a callback ─────────────────────────────────────────────── */

static void deliver_and_listen(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    fb_deliver_numbered(fd, sub, 1, 3);
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static void on_close(arbitro_msg_t *m, void *ud) {
    (*(int *)ud)++;
    arbitro_msg_ack(m);
    arbitro_client_close(m->client);
}

/* 0: poll, 1: run, 2: a call that waits for an answer */
static int close_in_a_callback(int inside) {
    fake_broker_t b;
    arbitro_client_t *c;
    arbitro_stream_info_t info;
    int hits = 0, rc;
    fb_start(&b, deliver_and_listen, NULL);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_subscribe(c, 1, 7, on_close, &hits) == 0, "subscribe");
    switch (inside) {
    case 0:  rc = arbitro_client_poll(c, 1000); break;
    case 1:  rc = arbitro_client_run(c); break;
    default: rc = arbitro_stream_info(c, "s", &info); break;
    }
    fb_stop(&b);
    CHECK(rc == ARBITRO_ERR_CLOSED, "%s", arbitro_err_str(rc));
    CHECK(hits == 1, "%d messages after the close", hits - 1);
    return 1;
}

static int close_in_poll(void) { return close_in_a_callback(0); }
static int close_in_run(void)  { return close_in_a_callback(1); }
static int close_in_wait(void) { return close_in_a_callback(2); }

static int unknown_action(void)  { return garbage(0, ARBITRO_OK); }
static int oversized_frame(void) { return garbage(1, ARBITRO_ERR_PROTOCOL); }
static int lying_batch(void)     { return garbage(2, ARBITRO_ERR_PROTOCOL); }

int main(void) {
    printf("=== connection ===\n");
    fb_run("a burst of publishes does not wait for a broker that waits for it", 20, publish_burst);
    fb_run("a request inside a callback keeps the messages behind it", 10, request_in_callback);
    fb_run("a reply behind more than max_buffered_bytes is late", 10, backlog_over_the_limit);
    fb_run("a reply behind less than that is not", 10, backlog_under_the_default);
    fb_run("messages before the reply to their subscribe", 10, delivery_before_reply);
    fb_run("a refused subscribe leaves nothing behind", 10, refused_subscribe);
    fb_run("a subscribe without an answer is taken back", 5, unanswered_subscribe);
    fb_run("in a queue, one message goes to one subscription", 10, queue_goes_to_one);
    fb_run("in a fanout, it goes to all", 10, fanout_goes_to_all);
    fb_run("a frame larger than the buffer", 10, frame_larger_than_the_buffer);
    fb_run("half a frame does not hold the deadline", 5, half_a_frame_keeps_the_deadline);
    fb_run("a large publish that waits", 10, large_publish_and_wait);
    fb_run("a broker that does not read", 10, deaf_broker);
    fb_run("a pong waits for room and is sent", 10, pong_waits_for_room);
    fb_run("a broker that is gone is noticed", 5, dead_peer_is_noticed);
    fb_run("a busy application is not a dead broker", 5, busy_is_not_dead);
    fb_run("close sends what is queued", 10, close_sends_what_is_queued);
    fb_run("a callback closes the client, inside poll", 5, close_in_poll);
    fb_run("a callback closes the client, inside run", 5, close_in_run);
    fb_run("a callback closes the client, while a call waits", 5, close_in_wait);
    fb_run("every call tells that the connection is over", 10, calls_after_the_end);
    fb_run("an unknown frame is passed over", 5, unknown_action);
    fb_run("an oversized frame ends the connection", 5, oversized_frame);
    fb_run("a batch that lies about its size ends the connection", 5, lying_batch);
    return fb_summary();
}
