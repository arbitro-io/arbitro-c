/* Streams, consumers, lists, refusals and delayed publishes. What only a broker
   can show runs against the one at ARBITRO_ADDR, the rest against a fake one. */

#include "fake_broker.h"
#include "test_addr.h"

#define FB_LIST_STREAMS   0x0404
#define FB_LIST_CONSUMERS 0x0504

static const uint8_t *B(const char *s) { return (const uint8_t *)s; }

/* ── refusals ─────────────────────────────────────────────────────────── */

/* What a request is answered with: a code, or an id when the code is 0. */
typedef struct { uint16_t action, code; uint64_t id; } answer_t;

static void answer_as_told(fake_broker_t *b) {
    const answer_t *told = (const answer_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        const answer_t *a = told;
        while (a->action != 0 && a->action != f.action) a++;
        if (a->action == 0) continue;
        if (a->code) fb_refuse(fd, f.seq, a->code);
        else fb_ok(fd, f.seq, a->id);
    }
    free(f.body);
    close(fd);
}

static arbitro_stream_cfg_t stream_cfg(void) {
    arbitro_stream_cfg_t s = {0};
    s.subject_filter = "a.>";
    return s;
}

static arbitro_consumer_cfg_t consumer_cfg(void) {
    arbitro_consumer_cfg_t k = {0};
    k.name = "w";
    k.ack_policy = ARBITRO_ACK_EXPLICIT;
    return k;
}

/* 0x0202: another name has the same hash. The stream that is there is not ours. */
static int refused_stream_upsert_is_an_error(void) {
    static answer_t told[] = {{FB_GET_STREAM, 0, 99}, {FB_CREATE_STREAM, 0x0202, 0}, {0, 0, 0}};
    fake_broker_t b;
    arbitro_stream_cfg_t s = stream_cfg();
    arbitro_client_t *c;
    uint32_t id = 0;
    int rc;
    fb_start(&b, answer_as_told, told);
    c = fb_dial(&b, NULL);
    rc = arbitro_stream_upsert(c, "s", &s, &id);
    CHECK(rc == ARBITRO_ERR_BROKER && id == 0, "%s, id %u", arbitro_err_str(rc), id);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* 0x0302: no id or no quota is left. */
static int refused_consumer_upsert_is_an_error(void) {
    static answer_t told[] = {{FB_GET_STREAM, 0, 1}, {FB_GET_CONSUMER, 0, 99},
                              {FB_CREATE_CONSUMER, 0x0302, 0}, {0, 0, 0}};
    fake_broker_t b;
    arbitro_consumer_cfg_t k = consumer_cfg();
    arbitro_client_t *c;
    uint32_t id = 0;
    int rc;
    fb_start(&b, answer_as_told, told);
    c = fb_dial(&b, NULL);
    rc = arbitro_consumer_upsert(c, "s", &k, &id);
    CHECK(rc == ARBITRO_ERR_BROKER && id == 0, "%s, id %u", arbitro_err_str(rc), id);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static int only_not_found_means_not_there(void) {
    static answer_t denied[] = {{FB_GET_STREAM, 0x0103, 0}, {0, 0, 0}};
    static answer_t missing[] = {{FB_GET_STREAM, 0, 1}, {FB_GET_CONSUMER, 0x0301, 0}, {0, 0, 0}};
    fake_broker_t b;
    arbitro_client_t *c;
    int rc;
    fb_start(&b, answer_as_told, denied);
    c = fb_dial(&b, NULL);
    rc = arbitro_stream_exists(c, "s");
    CHECK(rc == ARBITRO_ERR_BROKER, "a stream that may not be seen: %d", rc);
    rc = arbitro_consumer_exists(c, "s", "w");
    CHECK(rc == ARBITRO_ERR_BROKER, "its consumer: %d", rc);
    arbitro_client_close(c);
    fb_stop(&b);
    fb_start(&b, answer_as_told, missing);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_stream_exists(c, "s") == 1, "the stream is there");
    CHECK(arbitro_consumer_exists(c, "s", "w") == 0, "the consumer is not");
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

static void answer_the_age(fake_broker_t *b) {
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0)
        if (f.action == FB_CREATE_STREAM) fb_ok(fd, f.seq, fb_json_u32(&f, "max_age_secs"));
    free(f.body);
    close(fd);
}

/* The wire counts an age in seconds, and 0 is for ever. */
static int an_age_is_rounded_up(void) {
    static const uint32_t ages[][2] = {{0, 0}, {500, 1}, {2000, 2}};
    fake_broker_t b;
    arbitro_client_t *c;
    int i;
    fb_start(&b, answer_the_age, NULL);
    c = fb_dial(&b, NULL);
    for (i = 0; i < 3; i++) {
        arbitro_stream_cfg_t s = stream_cfg();
        uint32_t secs = 99;
        s.max_age_ms = ages[i][0];
        CHECK(arbitro_stream_create(c, "s", &s, &secs) == 0 && secs == ages[i][1], "%u ms: %u s", ages[i][0], secs);
    }
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── lists ────────────────────────────────────────────────────────────── */

#define MANY 2500

/* Page by page, as it is asked. Ids count from 1000. */
static void list_many(fake_broker_t *b) {
    static uint8_t page[4 + MANY * 13];
    int *requests = (int *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    while (fb_next(fd, &f) == 0) {
        uint32_t from = fb_json_u32(&f, "offset"), limit = fb_json_u32(&f, "limit"), n = 0;
        uint32_t len = 4;
        if (f.action == FB_GET_STREAM) fb_ok(fd, f.seq, 1);
        if (f.action != FB_LIST_STREAMS && f.action != FB_LIST_CONSUMERS) continue;
        (*requests)++;
        for (; from + n < MANY && (limit == 0 || n < limit); n++) {
            memset(page + len, 0, 13);
            fb_put(page + len, 1000u + from + n, 4);
            if (f.action == FB_LIST_STREAMS) {
                fb_put(page + len + 4, 1, 2);
                page[len + 6] = 'x';
                len += 7;
            } else {
                fb_put(page + len + 4, 1, 4);
                len += 13;
            }
        }
        fb_put(page, n, 4);
        fb_answer(fd, f.action, f.seq, page, len);
    }
    free(f.body);
    close(fd);
}

static int lists_go_page_by_page(void) {
    static arbitro_stream_info_t s[MANY + 100];
    static arbitro_consumer_info_t k[MANY + 100];
    fake_broker_t b;
    arbitro_client_t *c;
    size_t n = 0;
    int i, rc, requests = 0;
    fb_start(&b, list_many, &requests);
    c = fb_dial(&b, NULL);
    rc = arbitro_stream_list(c, s, MANY + 100, &n);
    CHECK(rc == 0 && n == MANY, "streams: %s, %zu", arbitro_err_str(rc), n);
    for (i = 0; i < MANY; i++) CHECK(s[i].stream_id == 1000u + (uint32_t)i, "stream %d: %u", i, s[i].stream_id);
    rc = arbitro_consumer_list(c, "s", k, MANY + 100, &n);
    CHECK(rc == 0 && n == MANY, "consumers: %s, %zu", arbitro_err_str(rc), n);
    for (i = 0; i < MANY; i++) CHECK(k[i].consumer_id == 1000u + (uint32_t)i, "consumer %d: %u", i, k[i].consumer_id);
    rc = arbitro_consumer_list(c, "s", k, 7, &n);
    CHECK(rc == 0 && n == 7 && k[6].consumer_id == 1006, "no more than asked: %zu", n);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* A page that says it has more than it holds. */
static void list_a_lie(fake_broker_t *b) {
    uint8_t page[4 + 13] = {0};
    fb_frame_t f = {0};
    int fd = fb_accept(b);
    fb_put(page, 1000, 4);
    while (fb_next(fd, &f) == 0) {
        if (f.action == FB_GET_STREAM) fb_ok(fd, f.seq, 1);
        else if (f.action == FB_LIST_STREAMS || f.action == FB_LIST_CONSUMERS)
            fb_answer(fd, f.action, f.seq, page, sizeof(page));
    }
    free(f.body);
    close(fd);
}

static int a_page_that_lies_is_an_error(void) {
    static arbitro_stream_info_t s[4000];
    static arbitro_consumer_info_t k[4000];
    fake_broker_t b;
    arbitro_client_t *c;
    size_t n = 0;
    int rc;
    fb_start(&b, list_a_lie, NULL);
    c = fb_dial(&b, NULL);
    rc = arbitro_stream_list(c, s, 4000, &n);
    CHECK(rc == ARBITRO_ERR_PROTOCOL, "streams: %s, %zu", arbitro_err_str(rc), n);
    rc = arbitro_consumer_list(c, "s", k, 4000, &n);
    CHECK(rc == ARBITRO_ERR_PROTOCOL, "consumers: %s, %zu", arbitro_err_str(rc), n);
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* ── against the broker ───────────────────────────────────────────────── */

typedef struct {
    arbitro_client_t *c;
    char              name[64];
    uint32_t          stream;
} live_t;

static int live(live_t *l, const char *tag, uint64_t window_ms) {
    arbitro_stream_cfg_t s = {0};
    int rc = arbitro_client_connect(arb_test_addr(), arb_test_port(), NULL, &l->c);
    CHECK(rc == 0, "a broker at ARBITRO_ADDR: %s", arbitro_err_str(rc));
    snprintf(l->name, sizeof(l->name), "%s_%llu", tag, (unsigned long long)fb_now());
    s.subject_filter = arb_slice(l->name);
    s.idempotency_window_ms = window_ms;
    rc = arbitro_stream_create(l->c, l->name, &s, &l->stream);
    CHECK(rc == 0, "stream: %s", arbitro_err_str(rc));
    return 1;
}

static void live_end(live_t *l) {
    arbitro_stream_delete(l->c, l->name, 0);
    arbitro_client_close(l->c);
}

static int listed_consumers_are_those_created(void) {
    live_t l;
    arbitro_consumer_info_t listed[16];
    uint32_t made[5];
    size_t n = 0;
    int i, j, rc;
    if (!live(&l, "mlist", 0)) return 0;
    for (i = 0; i < 5; i++) {
        arbitro_consumer_cfg_t k = consumer_cfg();
        char name[16];
        snprintf(name, sizeof(name), "w%d", i);
        k.name = name;
        k.filter = arb_slice(l.name);
        CHECK(arbitro_consumer_create(l.c, l.name, &k, &made[i]) == 0, "consumer %d", i);
    }
    rc = arbitro_consumer_list(l.c, l.name, listed, 16, &n);
    CHECK(rc == 0 && n == 5, "%s, %zu listed", arbitro_err_str(rc), n);
    for (i = 0; i < 5; i++) {
        int found = 0;
        for (j = 0; j < 5; j++) found += listed[j].consumer_id == made[i];
        CHECK(found == 1, "consumer %u is %d times in the list", made[i], found);
    }
    live_end(&l);
    return 1;
}

static int upsert_twice_is_the_same(void) {
    live_t l;
    arbitro_stream_cfg_t s = {0};
    arbitro_consumer_cfg_t k = consumer_cfg();
    uint32_t again = 0, first = 0, second = 0;
    if (!live(&l, "mups", 0)) return 0;
    s.subject_filter = arb_slice(l.name);
    CHECK(arbitro_stream_upsert(l.c, l.name, &s, &again) == 0 && again == l.stream, "stream %u", again);
    k.filter = arb_slice(l.name);
    CHECK(arbitro_consumer_upsert(l.c, l.name, &k, &first) == 0 && first != 0, "consumer %u", first);
    CHECK(arbitro_consumer_upsert(l.c, l.name, &k, &second) == 0 && second == first, "then %u", second);
    live_end(&l);
    return 1;
}

/* The broker has no such choice: it deletes the data with the stream. */
static int data_is_kept_or_the_call_fails(void) {
    live_t l;
    arbitro_stream_cfg_t s = {0};
    uint64_t left = 0;
    const char *to;
    int i, rc;
    if (!live(&l, "mkeep", 0)) return 0;
    to = arb_scoped(l.name, "a");
    for (i = 0; i < 5; i++)
        CHECK(arbitro_publish_sync(l.c, l.stream, B(to), arb_slen(to), B("x"), 1, NULL) == 0, "%d", i);
    rc = arbitro_stream_delete(l.c, l.name, 1);
    s.subject_filter = arb_slice(l.name);
    CHECK(arbitro_stream_create(l.c, l.name, &s, NULL) == 0, "create again");
    CHECK(arbitro_stream_purge(l.c, l.name, &left) == 0, "purge");
    CHECK(left == 5, "delete: %s, and %llu of 5 messages are left", arbitro_err_str(rc),
          (unsigned long long)left);
    CHECK(rc == ARBITRO_ERR_ARG, "%s", arbitro_err_str(rc));
    live_end(&l);
    return 1;
}

typedef struct { int hits; } seen_t;

static void on_msg(arbitro_msg_t *m, void *ud) {
    ((seen_t *)ud)->hits++;
    arbitro_msg_ack(m);
}

static int a_delay_has_a_limit(void) {
    live_t l;
    const char *to;
    int rc;
    if (!live(&l, "mdel", 0)) return 0;
    to = arb_scoped(l.name, "a");
    rc = arbitro_publish_delayed(l.c, l.stream, B(to), arb_slen(to), B("x"), 1, 604800001u);
    CHECK(rc == ARBITRO_ERR_ARG, "over 7 days, nobody would hear of it: %s", arbitro_err_str(rc));
    rc = arbitro_publish_delayed_sync(l.c, l.stream, B(to), arb_slen(to), B("x"), 1, 604800001u, NULL);
    CHECK(rc == ARBITRO_ERR_ARG, "over 7 days: %s", arbitro_err_str(rc));
    rc = arbitro_publish_delayed_sync(l.c, l.stream, B(to), arb_slen(to), B("x"), 1, 604800000u, NULL);
    CHECK(rc == 0, "7 days: %s", arbitro_err_str(rc));
    live_end(&l);
    return 1;
}

static int the_client_says_why(void) {
    static answer_t told[] = {{FB_GET_STREAM, 0x0103, 0}, {FB_CREATE_CRON, 0x0601, 0},
                              {FB_PUBLISH, 0x0203, 0}, {0, 0, 0}};
    fake_broker_t b;
    arbitro_client_t *c;
    int rc;
    fb_start(&b, answer_as_told, told);
    c = fb_dial(&b, NULL);
    CHECK(arbitro_client_errcode(c) == 0, "before anything was refused");
    rc = arbitro_stream_info(c, "s", NULL);
    CHECK(rc == ARBITRO_ERR_BROKER, "%s", arbitro_err_str(rc));
    CHECK(arbitro_client_errcode(c) == ARBITRO_ERRCODE_PERMISSION_DENIED,
          "0x%04x", arbitro_client_errcode(c));
    rc = arbitro_publish_sync(c, 1, B("a"), 1, B("x"), 1, NULL);
    CHECK(rc == ARBITRO_ERR_BROKER, "%s", arbitro_err_str(rc));
    CHECK(arbitro_client_errcode(c) == ARBITRO_ERRCODE_STREAM_FULL, "0x%04x", arbitro_client_errcode(c));
    CHECK(strcmp(arbitro_errcode_str(ARBITRO_ERRCODE_STREAM_FULL), "stream full") == 0,
          "%s", arbitro_errcode_str(ARBITRO_ERRCODE_STREAM_FULL));
    arbitro_client_close(c);
    fb_stop(&b);
    return 1;
}

/* The broker drops the second one when it is due, not when it is sent. */
static int a_delayed_publish_is_sent_once(void) {
    live_t l;
    arbitro_consumer_cfg_t k = consumer_cfg();
    seen_t s = {0};
    uint32_t id;
    const char *to;
    uint64_t end;
    int i;
    if (!live(&l, "mdid", 60000)) return 0;
    k.filter = arb_slice(l.name);
    CHECK(arbitro_consumer_create(l.c, l.name, &k, &id) == 0, "consumer");
    CHECK(arbitro_subscribe(l.c, l.stream, id, on_msg, &s) == 0, "subscribe");
    to = arb_scoped(l.name, "a");
    for (i = 0; i < 2; i++)
        CHECK(arbitro_publish_delayed_with_id(l.c, l.stream, B(to), arb_slen(to), B("id-1"), 4,
                                              B("x"), 1, 50) == 0, "publish %d", i);
    CHECK(arbitro_publish_delayed_with_id(l.c, l.stream, B(to), arb_slen(to), B("id-2"), 4,
                                          B("x"), 1, 100) == 0, "the other one");
    end = fb_now() + 3000;
    while (s.hits < 2 && fb_now() < end) arbitro_client_poll(l.c, 20);
    for (i = 0; i < 5; i++) arbitro_client_poll(l.c, 20);
    CHECK(s.hits == 2, "%d messages for two ids", s.hits);
    live_end(&l);
    return 1;
}

static int on_fire(const arbitro_cron_fire_t *fire, void *ud) {
    (void)fire;
    (void)ud;
    return 0;
}

static int a_cron_delete_is_answered(void) {
    live_t l;
    uint64_t t0;
    if (!live(&l, "mcron", 0)) return 0;
    CHECK(arbitro_cron_create(l.c, l.name, "every 1h", NULL, on_fire, NULL) == ARBITRO_ERR_BROKER &&
              arbitro_client_errcode(l.c) == ARBITRO_ERRCODE_INVALID_SCHEDULE,
          "a schedule that is none: %s", arbitro_errcode_str(arbitro_client_errcode(l.c)));
    CHECK(arbitro_cron_create(l.c, l.name, "0 0 * * *", NULL, on_fire, NULL) == 0, "create: %s",
          arbitro_errcode_str(arbitro_client_errcode(l.c)));
    t0 = fb_now();
    CHECK(arbitro_cron_delete(l.c, l.name) == 0, "delete");
    CHECK(fb_now() - t0 < 1000, "answered after %d ms", (int)(fb_now() - t0));
    live_end(&l);
    return 1;
}

int main(void) {
    printf("=== management ===\n");
    fb_run("an upsert of a stream that is refused is an error", 5, refused_stream_upsert_is_an_error);
    fb_run("an upsert of a consumer that is refused is an error", 5, refused_consumer_upsert_is_an_error);
    fb_run("only 'not found' means that it is not there", 5, only_not_found_means_not_there);
    fb_run("an age under a second is not for ever", 5, an_age_is_rounded_up);
    fb_run("lists go page by page", 5, lists_go_page_by_page);
    fb_run("a page that lies is an error", 5, a_page_that_lies_is_an_error);
    fb_run("the consumers in the list are those that were created", 5, listed_consumers_are_those_created);
    fb_run("an upsert of what is there", 5, upsert_twice_is_the_same);
    fb_run("data is kept, or the call fails", 5, data_is_kept_or_the_call_fails);
    fb_run("a delay over 7 days is refused", 5, a_delay_has_a_limit);
    fb_run("a cron delete is answered", 5, a_cron_delete_is_answered);
    fb_run("the client says why the broker refused", 5, the_client_says_why);
    fb_run("a delayed publish with an id is stored once", 8, a_delayed_publish_is_sent_once);
    return fb_summary();
}
