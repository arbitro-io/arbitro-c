/* Services: who gets a request, what happens when it can not be handled, and
   how an instance ends. Against the broker at ARBITRO_ADDR, and against a fake
   one where a real one can not be made to do it. */

#include "fake_broker.h"
#include "test_addr.h"

static const uint8_t *B(const char *s) { return (const uint8_t *)s; }

/* ── a client and a service of its own ────────────────────────────────── */

typedef struct {
    arbitro_client_t  *c;
    arbitro_service_t *svc;
    char               name[48];
} live_t;

static int join(live_t *l, const char *name) {
    int rc = arbitro_client_connect(arb_test_addr(), arb_test_port(), NULL, &l->c);
    CHECK(rc == 0, "a broker at ARBITRO_ADDR: %s", arbitro_err_str(rc));
    snprintf(l->name, sizeof(l->name), "%s", name);
    rc = arbitro_service_create(l->c, l->name, 64, &l->svc);
    CHECK(rc == 0, "service: %s", arbitro_err_str(rc));
    return 1;
}

static int start(live_t *l, const char *tag) {
    char name[48];
    snprintf(name, sizeof(name), "%s%llu", tag, (unsigned long long)fb_now());
    return join(l, name);
}

static void end(live_t *l) {
    char stream[64];
    if (l->svc) arbitro_service_destroy(l->svc);
    snprintf(stream, sizeof(stream), "_svc-%s", l->name);
    arbitro_stream_delete(l->c, stream, 0);
    arbitro_client_close(l->c);
}

typedef struct {
    const char        *says;
    int                calls;
    int                fails;
    arbitro_service_t *ends;
} handler_t;

/* Fails the first `fails` times, may end a service, and says its word. */
static int on_call(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                   uint32_t *out_len, void *ud) {
    handler_t *h = (handler_t *)ud;
    (void)req;
    (void)cap;
    h->calls++;
    if (h->calls <= h->fails) return ARBITRO_ERR_STATE;
    if (h->ends) arbitro_service_destroy(h->ends);
    *out_len = (uint32_t)strlen(h->says);
    memcpy(out, h->says, *out_len);
    return ARBITRO_OK;
}

static int hears(live_t *l, const char *method, const char *want) {
    uint8_t out[64] = {0};
    uint32_t n = 0;
    int rc = arbitro_service_request(l->svc, l->name, method, B("x"), 1, 2000, out, 63, &n);
    CHECK(rc == 0 && strcmp((const char *)out, want) == 0, "%s: %s, \"%s\" and not \"%s\"",
          method, arbitro_err_str(rc), (const char *)out, want);
    return 1;
}

static uint64_t deliveries(arbitro_client_t *c) {
    arbitro_metrics_t m;
    arbitro_client_metrics(c, &m);
    return m.deliveries_recv;
}

static void poll_for(arbitro_client_t *c, int ms) {
    uint64_t until = fb_now() + (uint64_t)ms;
    while (fb_now() < until) arbitro_client_poll(c, 10);
}

/* ── which handler ────────────────────────────────────────────────────── */

static int the_longest_name_counts(void) {
    live_t l;
    handler_t one = {"one", 0, 0, NULL}, all = {"all", 0, 0, NULL}, old = {"old", 0, 0, NULL};
    if (!start(&l, "sname")) return 0;
    arbitro_service_handle(l.svc, "get", on_call, &one);
    arbitro_service_handle(l.svc, "get_all", on_call, &all);
    arbitro_service_handle(l.svc, "get.old", on_call, &old);
    if (!hears(&l, "get", "one") || !hears(&l, "get_all", "all") || !hears(&l, "get.old", "old") ||
        !hears(&l, "get.new", "one"))
        return 0;
    end(&l);
    return 1;
}

static int the_newer_handler_counts(void) {
    live_t l;
    handler_t first = {"first", 0, 0, NULL}, second = {"second", 0, 0, NULL};
    if (!start(&l, "snew")) return 0;
    CHECK(arbitro_service_handle(l.svc, "get", on_call, &first) == 0, "first");
    if (!hears(&l, "get", "first")) return 0;
    CHECK(arbitro_service_handle(l.svc, "get", on_call, &second) == 0, "second");
    if (!hears(&l, "get", "second")) return 0;
    end(&l);
    return 1;
}

/* Its requests wait for the next one, and are not lost. */
static int a_removed_handler_is_not_called(void) {
    live_t l;
    handler_t old = {"old", 0, 0, NULL}, new = {"new", 0, 0, NULL};
    if (!start(&l, "soff")) return 0;
    arbitro_service_handle(l.svc, "get", on_call, &old);
    if (!hears(&l, "get", "old")) return 0;
    CHECK(arbitro_service_unhandle(l.svc, "get") == 0, "unhandle");
    CHECK(arbitro_service_unhandle(l.svc, "get") == ARBITRO_ERR_NOTFOUND, "twice");
    CHECK(arbitro_service_send(l.svc, l.name, "get", B("x"), 1) == 0, "send");
    poll_for(l.c, 50);
    arbitro_service_handle(l.svc, "get", on_call, &new);
    poll_for(l.c, 400);
    CHECK(old.calls == 1 && new.calls == 1, "%d and %d", old.calls, new.calls);
    end(&l);
    return 1;
}

static void close_all(arbitro_msg_t *m, void *ud) {
    arbitro_service_t **services = (arbitro_service_t **)ud;
    arbitro_service_destroy(services[0]);
    arbitro_service_destroy(services[1]);
    arbitro_client_close(m->client);
}

/* Another subscription may close the client while a service starts or asks. */
static int a_client_that_closes_meanwhile_is_not_touched(void) {
    live_t l;
    arbitro_stream_cfg_t s = {0};
    arbitro_consumer_cfg_t k = {0};
    arbitro_service_t *services[2] = {NULL, NULL};
    char stream[64];
    const char *to;
    uint8_t out[8];
    uint32_t sid = 0, cid = 0, n = 0;
    int rc;
    if (!start(&l, "sshut")) return 0;
    services[0] = l.svc;
    snprintf(stream, sizeof(stream), "x%s", l.name);
    to = arb_scoped(stream, "a");
    s.subject_filter = arb_slice(stream);
    CHECK(arbitro_stream_create(l.c, stream, &s, &sid) == 0, "stream");
    k.name = "k";
    k.filter = s.subject_filter;
    k.ack_policy = ARBITRO_ACK_EXPLICIT;
    CHECK(arbitro_consumer_create(l.c, stream, &k, &cid) == 0, "consumer");
    CHECK(arbitro_publish_sync(l.c, sid, B(to), arb_slen(to), B("x"), 1, NULL) == 0, "publish");
    CHECK(arbitro_subscribe(l.c, sid, cid, close_all, services) == 0, "subscribe");
    rc = arbitro_service_create(l.c, "sshut2", 4, &services[1]);
    CHECK(rc == 0, "a service that starts lets the message wait: %s", arbitro_err_str(rc));
    rc = arbitro_service_request(services[1], l.name, "none", B("x"), 1, 1000, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_CLOSED, "%s", arbitro_err_str(rc));
    return 1;
}

static int a_name_that_is_too_long_is_refused(void) {
    live_t l;
    arbitro_service_t *none = NULL;
    handler_t h = {"long", 0, 0, NULL};
    char name[301], method[121];
    memset(name, 'n', sizeof(name) - 1);
    name[sizeof(name) - 1] = 0;
    memset(method, 'm', sizeof(method) - 1);
    method[sizeof(method) - 1] = 0;
    if (!start(&l, "slong")) return 0;
    CHECK(arbitro_service_create(l.c, name, 1, &none) == ARBITRO_ERR_ARG, "a service of 300");
    CHECK(arbitro_service_create(l.c, "x", 65536, &none) == ARBITRO_ERR_ARG, "max_inflight");
    CHECK(arbitro_service_handle(l.svc, name, on_call, &h) == ARBITRO_ERR_ARG, "a method of 300");
    CHECK(arbitro_service_handle(l.svc, method, on_call, &h) == 0, "a method of 120");
    if (!hears(&l, method, "long")) return 0;
    end(&l);
    return 1;
}

/* ── what can not be handled ──────────────────────────────────────────── */

static int a_handler_that_fails_is_called_again_later(void) {
    live_t l;
    handler_t h = {"done", 0, 1, NULL};
    uint64_t t0 = fb_now();
    if (!start(&l, "sfail")) return 0;
    arbitro_service_handle(l.svc, "work", on_call, &h);
    if (!hears(&l, "work", "done")) return 0;
    CHECK(h.calls == 2, "%d calls", h.calls);
    CHECK(fb_now() - t0 >= 200, "again after %d ms", (int)(fb_now() - t0));
    end(&l);
    return 1;
}

static int what_nobody_can_handle_does_not_go_round(void) {
    live_t l;
    handler_t never = {"", 0, 1000000, NULL};
    if (!start(&l, "sgive")) return 0;
    arbitro_service_handle(l.svc, "fails", on_call, &never);
    CHECK(arbitro_service_send(l.svc, l.name, "fails", B("x"), 1) == 0, "send");
    CHECK(arbitro_service_send(l.svc, l.name, "unknown", B("x"), 1) == 0, "send");
    poll_for(l.c, 700);
    CHECK(never.calls >= 2, "called %d times", never.calls);
    CHECK(deliveries(l.c) < 12, "%d deliveries of two messages", (int)deliveries(l.c));
    end(&l);
    return 1;
}

/* The handler comes after the request, as it does when a process starts. */
static int a_request_without_a_handler_is_not_lost(void) {
    live_t l;
    handler_t h = {"", 0, 0, NULL};
    if (!start(&l, "slate")) return 0;
    CHECK(arbitro_service_send(l.svc, l.name, "work", B("x"), 1) == 0, "send");
    poll_for(l.c, 100);
    CHECK(deliveries(l.c) == 1, "%d deliveries", (int)deliveries(l.c));
    arbitro_service_handle(l.svc, "work", on_call, &h);
    poll_for(l.c, 400);
    CHECK(h.calls == 1, "called %d times", h.calls);
    end(&l);
    return 1;
}

static int on_liar(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                   uint32_t *out_len, void *ud) {
    (void)req;
    (void)out;
    (*(int *)ud)++;
    *out_len = cap + 100000;
    return ARBITRO_OK;
}

static int a_reply_larger_than_its_buffer_is_a_failure(void) {
    live_t l;
    int calls = 0, rc;
    uint8_t out[8];
    uint32_t n = 0;
    if (!start(&l, "slie")) return 0;
    arbitro_service_handle(l.svc, "work", on_liar, &calls);
    rc = arbitro_service_request(l.svc, l.name, "work", B("x"), 1, 400, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_TIMEOUT && calls == 2, "%s, %d calls", arbitro_err_str(rc), calls);
    end(&l);
    return 1;
}

static int a_reply_that_does_not_fit_is_told(void) {
    live_t l;
    handler_t h = {"0123456789", 0, 0, NULL};
    uint8_t out[4];
    uint32_t n = 0;
    int rc;
    if (!start(&l, "sfit")) return 0;
    arbitro_service_handle(l.svc, "work", on_call, &h);
    rc = arbitro_service_request(l.svc, l.name, "work", B("x"), 1, 2000, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_TOOLARGE, "%s, %u bytes", arbitro_err_str(rc), n);
    CHECK(n == 10 && memcmp(out, "0123", 4) == 0, "it has %u bytes", n);
    end(&l);
    return 1;
}

/* ── instances ────────────────────────────────────────────────────────── */

static int instances_leave_nothing_behind(void) {
    live_t l;
    char name[48], stream[64], worker[96], reply[96];
    int i, rc;
    snprintf(name, sizeof(name), "sgone%llu", (unsigned long long)fb_now());
    snprintf(stream, sizeof(stream), "_svc-%s", name);
    for (i = 0; i < 4; i++) {
        handler_t h = {"x", 0, 0, NULL};
        size_t n = 0;
        if (!join(&l, name)) return 0;
        arbitro_service_handle(l.svc, "echo", on_call, &h);
        if (!hears(&l, "echo", "x")) return 0;
        rc = arbitro_consumer_list(l.c, stream, NULL, 100, &n);
        CHECK(rc == 0 && n == 2, "%zu consumers after %d instances", n, i + 1);
        /* Other languages join them by these names. */
        snprintf(worker, sizeof(worker), "%s-worker_64x30000", stream);
        snprintf(reply, sizeof(reply), "%s-reply", stream);
        CHECK(arbitro_consumer_exists(l.c, stream, worker) == 1, "no %s", worker);
        CHECK(arbitro_consumer_exists(l.c, stream, reply) == 1, "no %s", reply);
        if (i == 3) break;
        arbitro_service_destroy(l.svc);
        arbitro_client_close(l.c);
    }
    end(&l);
    return 1;
}

/* Its window is part of the name, and all clients have to come to the same one. */
static int without_a_window_it_has_the_default(void) {
    live_t l;
    char stream[64], worker[96];
    int rc;
    if (!start(&l, "szero")) return 0;
    arbitro_service_destroy(l.svc);
    l.svc = NULL;
    rc = arbitro_service_create(l.c, l.name, 0, &l.svc);
    CHECK(rc == 0, "service: %s", arbitro_err_str(rc));
    snprintf(stream, sizeof(stream), "_svc-%s", l.name);
    snprintf(worker, sizeof(worker), "%s-worker_1000x30000", stream);
    CHECK(arbitro_consumer_exists(l.c, stream, worker) == 1, "no %s", worker);
    end(&l);
    return 1;
}

/* The consumer that each instance of a client up to 0.3 has for its replies. */
static int older_instance(arbitro_client_t *c, const char *name, int number) {
    arbitro_consumer_cfg_t cfg = {0};
    char stream[64], consumer[96], filter[96];
    uint32_t id;
    int rc;
    snprintf(stream, sizeof(stream), "_svc-%s", name);
    snprintf(consumer, sizeof(consumer), "%s-reply-%d", stream, number);
    snprintf(filter, sizeof(filter), "_svc.%s._r.%d.>", name, number);
    cfg.name = consumer;
    cfg.filter = filter;
    cfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    cfg.fanout = 1;
    rc = arbitro_consumer_create(c, stream, &cfg, &id);
    CHECK(rc == 0, "older instance %d: %s", number, arbitro_err_str(rc));
    return 1;
}

/* Whoever upgrades does not have to stop everything first. */
static int starts_next_to_older_ones(void) {
    live_t first, l;
    handler_t h = {"me", 0, 0, NULL};
    char stream[64], reply[96];
    if (!start(&first, "sold")) return 0;
    arbitro_service_destroy(first.svc);
    first.svc = NULL;
    snprintf(stream, sizeof(stream), "_svc-%s", first.name);
    snprintf(reply, sizeof(reply), "%s-reply", stream);
    CHECK(arbitro_consumer_delete(first.c, stream, reply) == 0, "delete");
    if (!older_instance(first.c, first.name, 1)) return 0;
    if (!join(&l, first.name)) return 0;
    if (!older_instance(first.c, first.name, 2)) return 0;
    arbitro_service_handle(l.svc, "who", on_call, &h);
    if (!hears(&l, "who", "me")) return 0;
    arbitro_client_close(first.c);
    end(&l);
    return 1;
}

static int clients_that_ask_leave_nothing_behind(void) {
    live_t l;
    size_t before = 0, after = 0;
    int i;
    if (!start(&l, "sasked")) return 0;
    for (i = 0; i < 4; i++) {
        arbitro_client_t *c;
        uint8_t out[8];
        uint32_t n = 0;
        int rc = arbitro_client_connect(arb_test_addr(), arb_test_port(), NULL, &c);
        CHECK(rc == 0, "client %d: %s", i, arbitro_err_str(rc));
        rc = arbitro_request(c, l.name, "nobody", B("x"), 1, 20, out, sizeof(out), &n);
        CHECK(rc == ARBITRO_ERR_TIMEOUT, "request %d: %s", i, arbitro_err_str(rc));
        arbitro_client_close(c);
        CHECK(arbitro_stream_list(l.c, NULL, 100000, i == 0 ? &before : &after) == 0, "list");
    }
    CHECK(after == before, "%zu streams, then %zu", before, after);
    end(&l);
    return 1;
}

/* Two on one connection share its consumers. */
static int one_ends_and_the_other_goes_on(void) {
    live_t l;
    arbitro_service_t *second = NULL;
    handler_t a = {"a", 0, 0, NULL}, b = {"b", 0, 0, NULL};
    int i;
    if (!start(&l, "stwo")) return 0;
    CHECK(arbitro_service_create(l.c, l.name, 64, &second) == 0, "second");
    arbitro_service_handle(l.svc, "who", on_call, &a);
    arbitro_service_handle(second, "who", on_call, &b);
    /* Each gets the replies to its own requests. */
    for (i = 0; i < 8; i++) {
        uint8_t out[8];
        uint32_t n = 0;
        int rc = arbitro_service_request(i % 2 ? second : l.svc, l.name, "who", B("x"), 1, 2000,
                                         out, sizeof(out), &n);
        CHECK(rc == 0 && n == 1, "request %d: %s", i, arbitro_err_str(rc));
    }
    CHECK(a.calls + b.calls == 8, "%d and %d", a.calls, b.calls);
    b.calls = 0;
    arbitro_service_destroy(second);
    for (i = 0; i < 4; i++)
        if (!hears(&l, "who", "a")) return 0;
    CHECK(b.calls == 0, "the one that ended was called %d times", b.calls);
    end(&l);
    return 1;
}

/* What it was given and did not handle goes to another one at once. */
static int another_instance_takes_over(void) {
    live_t first, second;
    handler_t a = {"a", 0, 0, NULL}, b = {"b", 0, 0, NULL};
    int i;
    if (!start(&first, "sover")) return 0;
    arbitro_service_handle(first.svc, "work", on_call, &a);
    for (i = 0; i < 20; i++)
        CHECK(arbitro_service_send(first.svc, first.name, "work", B("x"), 1) == 0, "send %d", i);
    CHECK(arbitro_client_flush(first.c) == 0, "flush");
    fb_sleep(100);
    if (!join(&second, first.name)) return 0;
    arbitro_service_handle(second.svc, "work", on_call, &b);
    arbitro_service_destroy(first.svc);
    first.svc = NULL;
    for (i = 0; i < 100 && a.calls + b.calls < 20; i++) arbitro_client_poll(second.c, 20);
    CHECK(a.calls + b.calls == 20, "%d and %d of 20", a.calls, b.calls);
    arbitro_client_close(first.c);
    end(&second);
    return 1;
}

/* ── the end ──────────────────────────────────────────────────────────── */

static int a_service_ends_inside_its_handler(void) {
    live_t caller, l;
    handler_t h = {"last", 0, 0, NULL};
    uint8_t out[8];
    uint32_t n = 0;
    int rc;
    if (!start(&caller, "sbye") || !join(&l, caller.name)) return 0;
    arbitro_service_destroy(caller.svc);
    CHECK(arbitro_service_create(l.c, "scaller", 4, &caller.svc) == 0, "caller");
    h.ends = l.svc;
    arbitro_service_handle(l.svc, "bye", on_call, &h);
    rc = arbitro_service_request(caller.svc, l.name, "bye", B("x"), 1, 2000, out, sizeof(out), &n);
    CHECK(rc == 0 && n == 4 && memcmp(out, "last", 4) == 0, "%s, %u bytes", arbitro_err_str(rc), n);
    CHECK(h.calls == 1, "%d calls", h.calls);
    arbitro_service_destroy(caller.svc);
    caller.svc = NULL;
    l.svc = NULL;
    end(&l);
    end(&caller);
    return 1;
}

static int the_end_ends_a_request_that_waits(void) {
    live_t l;
    arbitro_service_t *caller = NULL;
    handler_t h = {"", 0, 0, NULL};
    uint8_t out[8];
    uint32_t n = 0;
    uint64_t t0;
    int rc;
    if (!start(&l, "swait")) return 0;
    CHECK(arbitro_service_create(l.c, "swaiter", 4, &caller) == 0, "caller");
    /* Its handler ends the caller, and has nothing to say. */
    h.ends = caller;
    arbitro_service_handle(l.svc, "end", on_call, &h);
    t0 = fb_now();
    rc = arbitro_service_request(caller, l.name, "end", B("x"), 1, 3000, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_CLOSED, "%s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1000, "after %d ms", (int)(fb_now() - t0));
    end(&l);
    return 1;
}

/* ── against a fake broker ────────────────────────────────────────────── */

typedef struct {
    uint64_t mute_stream;
    int      streams;
    int      refuse_call;
    int      refuse_subscribe;
    int      subscribed;
    char     reply_to[256];
} script_t;

static void serve(fake_broker_t *b) {
    script_t *s = (script_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        switch (f.action) {
        case FB_GET_STREAM:
            if (s->streams++ < 1000 && !s->mute_stream) fb_ok(fd, f.seq, 5);
            break;
        case FB_CREATE_STREAM:
        case FB_CREATE_CONSUMER:
        case FB_UNSUBSCRIBE:
            fb_ok(fd, f.seq, 7);
            break;
        case FB_SUBSCRIBE:
            if (++s->subscribed == s->refuse_subscribe) fb_refuse(fd, f.seq, 0x0301);
            else fb_ok(fd, f.seq, 7);
            break;
        case FB_PUBLISH_REPLY: {
            size_t subject = fb_get(f.body + 4, 2), len = fb_get(f.body + 6, 2);
            memcpy(s->reply_to, f.body + 12 + subject + 5, len - 5);
            if (s->refuse_call) fb_refuse(fd, f.seq, 0x0103);
            else fb_ok(fd, f.seq, 1);
            break;
        }
        default: break;
        }
    }
    free(f.body);
    close(fd);
}

static void ask_in_another_process(int to) {
    fake_broker_t b;
    script_t s = {0};
    arbitro_client_t *c;
    arbitro_service_t *svc;
    uint8_t out[8];
    uint32_t n;
    fb_start(&b, serve, &s);
    c = fb_dial(&b, NULL);
    if (arbitro_service_create(c, "caller", 4, &svc) == 0) {
        arbitro_service_request(svc, "other", "m", B("x"), 1, 50, out, sizeof(out), &n);
        arbitro_service_destroy(svc);
    }
    arbitro_client_close(c);
    fb_stop(&b);
    if (write(to, s.reply_to, sizeof(s.reply_to)) < 0) exit(1);
    exit(0);
}

/* Two processes that start the same way: a reply for one must not be one for the other. */
static int reply_addresses_are_unique(void) {
    char at[2][256];
    int i;
    for (i = 0; i < 2; i++) {
        int p[2];
        pid_t child;
        CHECK(pipe(p) == 0, "pipe");
        child = fork();
        if (child == 0) ask_in_another_process(p[1]);
        CHECK(read(p[0], at[i], sizeof(at[i])) == (ssize_t)sizeof(at[i]), "child %d", i);
        waitpid(child, NULL, 0);
        CHECK(strncmp(at[i], "_svc.caller._re.", 16) == 0, "%s", at[i]);
    }
    CHECK(strcmp(at[0], at[1]) != 0, "both wait at %s", at[0]);
    return 1;
}

static int a_request_that_is_refused_ends_at_once(void) {
    fake_broker_t b;
    script_t s = {0};
    arbitro_client_t *c;
    arbitro_metrics_t m;
    arbitro_stats_t st;
    uint8_t out[8];
    uint32_t n;
    uint64_t t0;
    int rc;
    s.refuse_call = 1;
    fb_start(&b, serve, &s);
    c = fb_dial(&b, NULL);
    t0 = fb_now();
    rc = arbitro_request(c, "other", "m", B("x"), 1, 1500, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_BROKER, "%s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1000, "after %d ms", (int)(fb_now() - t0));
    arbitro_client_metrics(c, &m);
    arbitro_client_stats(c, &st);
    CHECK(m.pending_requests == 0 && st.waiters_in_use == 0, "%u and %u left behind",
          m.pending_requests, st.waiters_in_use);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static int the_deadline_counts_from_the_call(void) {
    fake_broker_t b;
    script_t s = {0};
    arbitro_client_t *c;
    arbitro_service_t *svc;
    uint8_t out[8];
    uint32_t n;
    uint64_t t0;
    int rc;
    fb_start(&b, serve, &s);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_service_create(c, "caller", 4, &svc) == 0, "service");
    s.mute_stream = 1;
    t0 = fb_now();
    rc = arbitro_service_request(svc, "other", "m", B("x"), 1, 100, out, sizeof(out), &n);
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "%s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1000, "after %d ms and not 100", (int)(fb_now() - t0));
    arbitro_service_destroy(svc);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static int a_service_that_does_not_start_leaves_nothing(void) {
    int which;
    for (which = 1; which <= 2; which++) {
        fake_broker_t b;
        script_t s = {0};
        arbitro_client_t *c;
        arbitro_service_t *svc = NULL;
        arbitro_metrics_t m;
        int rc;
        s.refuse_subscribe = which;
        fb_start(&b, serve, &s);
        c = fb_dial(&b, NULL);
        rc = arbitro_service_create(c, "caller", 4, &svc);
        CHECK(rc == ARBITRO_ERR_BROKER && !svc, "%s", arbitro_err_str(rc));
        arbitro_client_metrics(c, &m);
        CHECK(m.active_subs == 0, "%u subscriptions are left", m.active_subs);
        arbitro_client_close(c);
        fb_stop(&b);
    }
    return 1;
}

int main(void) {
    printf("=== service ===\n");
    fb_run("a handler gets its method and what is below it", 10, the_longest_name_counts);
    fb_run("the newer handler for a method counts", 10, the_newer_handler_counts);
    fb_run("a removed handler is not called", 5, a_removed_handler_is_not_called);
    fb_run("a client that closes meanwhile is not touched", 5,
           a_client_that_closes_meanwhile_is_not_touched);
    fb_run("a name that is too long is refused", 5, a_name_that_is_too_long_is_refused);
    fb_run("a handler that fails is called again, later", 5, a_handler_that_fails_is_called_again_later);
    fb_run("what nobody can handle does not go round", 5, what_nobody_can_handle_does_not_go_round);
    fb_run("a request without a handler is not lost", 5, a_request_without_a_handler_is_not_lost);
    fb_run("a reply larger than its buffer is a failure", 5, a_reply_larger_than_its_buffer_is_a_failure);
    fb_run("a reply that does not fit is told", 5, a_reply_that_does_not_fit_is_told);
    fb_run("instances that come and go leave nothing behind", 10, instances_leave_nothing_behind);
    fb_run("without a window it has the default", 5, without_a_window_it_has_the_default);
    fb_run("a new version starts next to an older one", 5, starts_next_to_older_ones);
    fb_run("clients that ask leave nothing behind", 5, clients_that_ask_leave_nothing_behind);
    fb_run("one ends and the other goes on", 10, one_ends_and_the_other_goes_on);
    fb_run("another instance takes over at once", 5, another_instance_takes_over);
    fb_run("a service ends inside its handler", 5, a_service_ends_inside_its_handler);
    fb_run("the end ends a request that waits", 5, the_end_ends_a_request_that_waits);
    fb_run("reply addresses are unique across processes", 5, reply_addresses_are_unique);
    fb_run("a request that is refused ends at once", 5, a_request_that_is_refused_ends_at_once);
    fb_run("the deadline of a request counts from the call", 8, the_deadline_counts_from_the_call);
    fb_run("a service that does not start leaves nothing", 5, a_service_that_does_not_start_leaves_nothing);
    return fb_summary();
}
