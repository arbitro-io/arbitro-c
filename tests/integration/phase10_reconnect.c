/* What a client does when the broker goes away and comes back. No real broker
   is needed. */

#include "fake_broker.h"

static const uint8_t *B(const char *s) { return (const uint8_t *)s; }

static arbitro_opts_t reconnecting(uint32_t max) {
    arbitro_opts_t o;
    arbitro_opts_init(&o);
    o.reconnect = 1;
    o.reconnect_max = max;
    o.reconnect_delay_ms = 20;
    return o;
}

typedef struct { int hits; uint64_t last; } seen_t;

static void on_msg(arbitro_msg_t *m, void *ud) {
    seen_t *s = (seen_t *)ud;
    s->hits++;
    s->last = m->seq;
    arbitro_msg_ack(m);
}

static int on_cron(const arbitro_cron_fire_t *fire, void *ud) {
    (void)fire;
    (void)ud;
    return 0;
}

static void poll_for(arbitro_client_t *c, int ms) {
    uint64_t end = fb_now() + (uint64_t)ms;
    while (fb_now() < end) arbitro_client_poll(c, 10);
}

/* The backoff is random: five waits that start at 20 ms take at most 7.3 s. */
static int reconnected(arbitro_client_t *c) {
    uint64_t end = fb_now() + 8000;
    arbitro_metrics_t m = {0};
    while (m.reconnects == 0 && fb_now() < end) {
        arbitro_client_poll(c, 10);
        arbitro_client_metrics(c, &m);
    }
    return m.reconnects == 1;
}

/* ── everything is opened again, and what was queued follows ──────────── */

#define SUBS  64
#define CRONS 32

typedef struct {
    int subs_before, subs_after, crons_after, same_ids;
    int first_was_replay, acks_after, publishes_after, acks_too_early;
    uint32_t ids[SUBS];
} replay_t;

static int known(const replay_t *r, uint32_t id) {
    int i;
    for (i = 0; i < SUBS; i++)
        if (r->ids[i] == id) return 1;
    return 0;
}

static void go_and_come_back(fake_broker_t *b) {
    replay_t *r = (replay_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b), first = 1, crons = 0;
    while (r->subs_before < SUBS || crons < CRONS) {
        if (fb_next(fd, &f) != 0) return;
        if (f.action == FB_SUBSCRIBE) r->ids[r->subs_before++] = fb_json_u32(&f, "subscription_id");
        if (f.action == FB_CREATE_CRON) crons++;
        fb_ok(fd, f.seq, 7);
    }
    fb_deliver_numbered(fd, r->ids[0], 1, 1);
    /* Everything the client writes from here on is for the next connection. */
    shutdown(fd, SHUT_RDWR);
    close(fd);
    fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        if (first) r->first_was_replay = f.action == FB_SUBSCRIBE;
        first = 0;
        if (f.action == FB_SUBSCRIBE) {
            uint32_t id = fb_json_u32(&f, "subscription_id");
            r->subs_after++;
            r->same_ids += known(r, id);
            /* A message does not wait until all are open. */
            if (r->subs_after == 1) fb_deliver_numbered(fd, id, 50, 1);
            fb_ok(fd, f.seq, 7);
        }
        if (f.action == FB_CREATE_CRON) { r->crons_after++; fb_ok(fd, f.seq, 0); }
        if (f.action == FB_PUBLISH) r->publishes_after++;
        if (f.action == FB_ACK || f.action == FB_BATCH_ACK) {
            if (r->subs_after < SUBS) r->acks_too_early++;
            r->acks_after += f.action == FB_ACK ? 1 : (int)fb_get(f.body + 4, 4);
        }
    }
    free(f.body);
    close(fd);
}

static int all_is_opened_again(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(20);
    arbitro_client_t *c;
    static replay_t r;
    seen_t s = {0};
    arbitro_metrics_t m;
    int i;
    fb_start(&b, go_and_come_back, &r);
    c = fb_dial(&b, &o);
    for (i = 0; i < SUBS; i++)
        CHECK(arbitro_subscribe(c, 1, 7 + (uint32_t)i, on_msg, &s) == 0, "subscribe %d", i);
    for (i = 0; i < CRONS; i++) {
        char name[16];
        snprintf(name, sizeof(name), "c%d", i);
        CHECK(arbitro_cron_create(c, name, "* * * * *", NULL, on_cron, NULL) == 0, "cron %d", i);
    }
    fb_sleep(50);
    for (i = 0; i < 100 && s.hits < 1; i++) arbitro_client_poll(c, 10);
    CHECK(s.hits == 1, "%d messages before", s.hits);
    CHECK(arbitro_publish(c, 1, B("a"), 1, B("x"), 1) == 0, "publish");
    for (i = 0; i < 100 && s.hits < 2; i++) arbitro_client_poll(c, 10);
    CHECK(s.hits == 2 && s.last == 50, "the message sent during the replay is lost");
    poll_for(c, 50);
    arbitro_client_metrics(c, &m);
    CHECK(m.reconnects == 1, "%llu reconnects", (unsigned long long)m.reconnects);
    CHECK(m.active_subs == SUBS, "%u subscriptions", m.active_subs);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(r.subs_after == SUBS && r.same_ids == SUBS, "%d subscriptions, %d with their id",
          r.subs_after, r.same_ids);
    CHECK(r.crons_after == CRONS, "%d crons", r.crons_after);
    CHECK(r.first_was_replay && !r.acks_too_early, "something overtook the replay");
    CHECK(r.publishes_after == 1, "%d publishes", r.publishes_after);
    CHECK(r.acks_after == 2, "%d acks, not that of the old connection too", r.acks_after);
    return 1;
}

/* ── requests in flight ───────────────────────────────────────────────── */

static void hang_up_on_a_publish(fake_broker_t *b) {
    fb_frame_t f = {0};
    int *again = (int *)b->arg;
    int fd = fb_accept(b);
    fb_expect(fd, &f, FB_PUBLISH);
    close(fd);
    fd = fb_accept(b);
    while (fb_next(fd, &f) == 0)
        if (f.action == FB_PUBLISH) (*again)++;
    free(f.body);
    close(fd);
}

static int in_flight_ends_at_once(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(20);
    arbitro_client_t *c;
    uint64_t seq, t0;
    int again = 0, rc;
    fb_start(&b, hang_up_on_a_publish, &again);
    c = fb_dial(&b, &o);
    t0 = fb_now();
    rc = arbitro_publish_sync(c, 1, B("a"), 1, B("x"), 1, &seq);
    CHECK(rc == ARBITRO_ERR_CLOSED, "%s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1500, "after %d ms", (int)(fb_now() - t0));
    CHECK(reconnected(c), "not connected again");
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(again == 0, "what the caller was told has failed was sent again");
    return 1;
}

/* ── the connection breaks while something is being opened ────────────── */

typedef struct { int breaks, subs_after; } broken_t;

/* Hangs up on the last subscribe, and then `breaks` times in the replay. */
static void hang_up_while_opening(fake_broker_t *b) {
    broken_t *n = (broken_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b), i;
    for (i = 0; i < SUBS - 1; i++) fb_take_subscribe(fd, &f, 0);
    fb_expect(fd, &f, FB_SUBSCRIBE);
    close(fd);
    for (i = 0; i < n->breaks; i++) {
        fd = fb_accept(b);
        fb_expect(fd, &f, FB_SUBSCRIBE);
        close(fd);
    }
    fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        if (f.action != FB_SUBSCRIBE) continue;
        n->subs_after++;
        fb_ok(fd, f.seq, 7);
    }
    free(f.body);
    close(fd);
}

static int broken_while_opening(int breaks) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(0);
    arbitro_client_t *c;
    arbitro_metrics_t m;
    broken_t n = {0};
    seen_t s = {0};
    int i, rc;
    n.breaks = breaks;
    fb_start(&b, hang_up_while_opening, &n);
    c = fb_dial(&b, &o);
    for (i = 0; i < SUBS - 1; i++)
        CHECK(arbitro_subscribe(c, 1, 7, on_msg, &s) == 0, "subscribe %d", i);
    rc = arbitro_subscribe(c, 1, 8, on_msg, &s);
    CHECK(rc == ARBITRO_ERR_CLOSED, "the last subscribe: %s", arbitro_err_str(rc));
    CHECK(reconnected(c), "not connected again");
    arbitro_client_metrics(c, &m);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(n.subs_after == SUBS - 1, "%d opened again", n.subs_after);
    CHECK(m.active_subs == SUBS - 1, "%u subscriptions", m.active_subs);
    CHECK(m.pending_requests == 0, "%u requests left behind", m.pending_requests);
    return 1;
}

static int unanswered_subscribe_is_not_opened_again(void) { return broken_while_opening(0); }
static int broken_replay_is_tried_again(void)             { return broken_while_opening(4); }

/* ── a subscription the broker does not open again ────────────────────── */

static void refuse_the_second_time(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    fb_take_subscribe(fd, &f, 0);
    fb_take_subscribe(fd, &f, 0);
    close(fd);
    fd = fb_accept(b);
    if (fb_expect(fd, &f, FB_SUBSCRIBE) == 0) fb_refuse(fd, f.seq, 0x0301);
    fb_take_subscribe(fd, &f, 0);
    while (fb_next(fd, &f) == 0) {}
    free(f.body);
    close(fd);
}

static int refused_replay_is_told(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(20);
    arbitro_client_t *c;
    arbitro_metrics_t m;
    seen_t s = {0};
    int i, told = 0;
    fb_start(&b, refuse_the_second_time, NULL);
    c = fb_dial(&b, &o);
    CHECK(arbitro_subscribe(c, 1, 7, on_msg, &s) == 0, "first");
    CHECK(arbitro_subscribe(c, 1, 8, on_msg, &s) == 0, "second");
    for (i = 0; i < 50; i++)
        if (arbitro_client_poll(c, 10) == ARBITRO_ERR_BROKER) told++;
    CHECK(told == 1, "told %d times", told);
    CHECK(arbitro_client_is_connected(c), "not connected");
    arbitro_client_metrics(c, &m);
    CHECK(m.active_subs == 1, "%u subscriptions", m.active_subs);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── giving up ────────────────────────────────────────────────────────── */

static void gone_for_good(fake_broker_t *b) {
    int fd = fb_accept(b);
    close(b->listener);
    close(fd);
    b->listener = -1;
}

static int gives_up_after_the_last_attempt(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(3);
    arbitro_client_t *c;
    int rc;
    fb_start(&b, gone_for_good, NULL);
    c = fb_dial(&b, &o);
    rc = arbitro_client_run(c);
    CHECK(rc == ARBITRO_ERR_CONNECT, "run: %s", arbitro_err_str(rc));
    rc = arbitro_publish(c, 1, B("a"), 1, B("x"), 1);
    CHECK(rc == ARBITRO_ERR_CLOSED, "publish: %s", arbitro_err_str(rc));
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static void *stop_soon(void *arg) {
    fb_sleep(150);
    arbitro_client_stop((arbitro_client_t *)arg);
    return NULL;
}

static int stop_ends_the_attempts(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(0);
    arbitro_client_t *c;
    pthread_t t;
    uint64_t t0;
    int rc;
    o.reconnect_delay_ms = 3000;
    fb_start(&b, gone_for_good, NULL);
    c = fb_dial(&b, &o);
    pthread_create(&t, NULL, stop_soon, c);
    t0 = fb_now();
    rc = arbitro_client_run(c);
    CHECK(fb_now() - t0 < 1500, "stopped after %d ms", (int)(fb_now() - t0));
    CHECK(rc == ARBITRO_OK, "run: %s", arbitro_err_str(rc));
    pthread_join(t, NULL);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── a wrong token ────────────────────────────────────────────────────── */

static void refuse_the_token(fake_broker_t *b) {
    int *dials = (int *)b->arg;
    struct timeval patience = {0, 300000};
    int fd;
    setsockopt(b->listener, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience));
    while ((fd = fb_accept(b)) >= 0) {
        (*dials)++;
        fb_refuse(fd, 0, 0x0102);
        close(fd);
    }
}

static int wrong_token_is_final(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(0);
    arbitro_client_t *c;
    int dials = 0, rc;
    o.auth_token = "wrong";
    fb_start(&b, refuse_the_token, &dials);
    c = fb_dial(&b, &o);
    rc = arbitro_client_run(c);
    CHECK(rc == ARBITRO_ERR_AUTH, "run: %s", arbitro_err_str(rc));
    rc = arbitro_client_poll(c, 10);
    CHECK(rc != ARBITRO_OK && rc != ARBITRO_ERR_TIMEOUT, "poll: %s", arbitro_err_str(rc));
    CHECK(!arbitro_client_is_connected(c), "still connected");
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(dials == 1, "%d dials with a token that can not work", dials);
    return 1;
}

/* ── a broker that accepts and hangs up ───────────────────────────────── */

static void accept_and_hang_up(fake_broker_t *b) {
    int *dials = (int *)b->arg;
    struct timeval patience = {1, 0};
    int fd;
    setsockopt(b->listener, SOL_SOCKET, SO_RCVTIMEO, &patience, sizeof(patience));
    while ((fd = fb_accept(b)) >= 0) {
        (*dials)++;
        close(fd);
    }
}

static int backs_off_from_a_sick_broker(void) {
    fake_broker_t b;
    arbitro_opts_t o = reconnecting(0);
    arbitro_client_t *c;
    pthread_t t;
    int dials = 0;
    o.reconnect_delay_ms = 5;
    fb_start(&b, accept_and_hang_up, &dials);
    c = fb_dial(&b, &o);
    pthread_create(&t, NULL, stop_soon, c);
    arbitro_client_run(c);
    pthread_join(t, NULL);
    pthread_create(&t, NULL, stop_soon, c);
    arbitro_client_run(c);
    pthread_join(t, NULL);
    arbitro_client_close(c);
    fb_stop(&b);
    CHECK(dials < 25, "%d dials in 300 ms", dials);
    return 1;
}

int main(void) {
    printf("=== reconnect ===\n");
    fb_run("subscriptions and crons are opened again, what was queued follows", 10, all_is_opened_again);
    fb_run("a request in flight ends at once", 10, in_flight_ends_at_once);
    fb_run("a subscribe that ends with the connection is not opened again", 10,
           unanswered_subscribe_is_not_opened_again);
    fb_run("a replay that breaks is tried again", 10, broken_replay_is_tried_again);
    fb_run("a subscription that is not opened again is told", 10, refused_replay_is_told);
    fb_run("gives up after the last attempt", 10, gives_up_after_the_last_attempt);
    fb_run("stop ends the attempts", 5, stop_ends_the_attempts);
    fb_run("a wrong token is final", 5, wrong_token_is_final);
    fb_run("a broker that hangs up at once is not hammered", 5, backs_off_from_a_sick_broker);
    return fb_summary();
}
