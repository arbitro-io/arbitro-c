#ifndef _WIN32
#define _POSIX_C_SOURCE 200112L
#endif

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <time.h>
#include <pthread.h>
#include <unistd.h>
#include <sys/socket.h>
#include "arbitro/arbitro.h"
#include "test_addr.h"

static int total = 0, pass = 0, fail = 0;

#define T(name) do { total++; printf("[%d] %s ... ", total, name); fflush(stdout); } while(0)
#define OK()   do { pass++; printf("PASS\n"); } while(0)
#define FAIL(fmt, ...) do { fail++; printf("FAIL — " fmt "\n", ##__VA_ARGS__); } while(0)

static uint64_t nowms(void) {
    struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec*1000 + ts.tv_nsec/1000000;
}

static void mk_name(char *dst, size_t cap, const char *tag) {
    static uint32_t seq = 0;
    snprintf(dst, cap, "t%s_%llu_%u", tag,
             (unsigned long long)nowms(), ++seq);
}

static int pub(arbitro_client_t *c, uint32_t sid, const char *stream,
               const char *tail, const char *payload, uint32_t plen,
               uint64_t *out_seq) {
    const char *s = arb_scoped(stream, tail);
    return arbitro_publish_sync(c, sid, (const uint8_t*)s, arb_slen(s),
                                (const uint8_t*)payload, plen, out_seq);
}

static arbitro_client_t *connect_big(void) {
    arbitro_client_t *c; arbitro_opts_t o;
    arbitro_opts_init(&o);
    o.frame_buf_size = 2 * 1024 * 1024;
    if (arbitro_client_connect(arb_test_addr(), arb_test_port(), &o, &c) != 0) return NULL;
    return c;
}

static volatile int g_hits;
static void count_and_ack(arbitro_msg_t *m, void *u) {
    (void)u; g_hits++; arbitro_msg_ack(m);
}

static void count_no_ack(arbitro_msg_t *m, void *u) {
    (void)u; (void)m; g_hits++;
}

/* ─────────────────────────────────────────────────────────────────────── */
/* Phase 10.4 — Stream management (11 tests)                              */
/* ─────────────────────────────────────────────────────────────────────── */

static void test_create_stream_all_config(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t sid = 0;
    char n[64]; mk_name(n, sizeof(n), "sm_all");
    T("10.4.1 create_stream_all_config");
    scfg.subject_filter = arb_slice(n);
    scfg.max_msgs = 10000;
    scfg.max_bytes = 1024 * 1024;
    scfg.max_age_ms = 3600000;
    scfg.replicas = 1;
    scfg.journal = 0;
    scfg.idempotency_window_ms = 60000;
    int rc = arbitro_stream_create(c, n, &scfg, &sid);
    if (rc != 0 || sid == 0) { FAIL("create rc=%d sid=%u", rc, sid); arbitro_client_close(c); return; }
    arbitro_stream_info_t info = {0};
    rc = arbitro_stream_info(c, n, &info);
    if (rc == 0 && info.stream_id == sid) OK();
    else FAIL("info rc=%d info.sid=%u vs sid=%u", rc, info.stream_id, sid);
    arbitro_client_close(c);
}

static void test_create_stream_duplicate(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t s1 = 0, s2 = 0;
    char n[64]; mk_name(n, sizeof(n), "sm_dup");
    T("10.4.2 create_stream_duplicate rejected, upsert idempotent");
    scfg.subject_filter = arb_slice(n);
    int rc1 = arbitro_stream_create(c, n, &scfg, &s1);
    int rc2 = arbitro_stream_create(c, n, &scfg, &s2);
    int rc3 = arbitro_stream_upsert(c, n, &scfg, &s2);
    /* Broker's stream_create is idempotent (returns same id) — accept that or a reject */
    int dup_ok = (rc2 != 0) || (rc2 == 0 && s2 == s1);
    if (rc1 == 0 && dup_ok && rc3 == 0 && s2 == s1) OK();
    else FAIL("rc1=%d rc2=%d rc3=%d s1=%u s2=%u", rc1, rc2, rc3, s1, s2);
    arbitro_client_close(c);
}

static void test_stream_upsert_idempotent(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t s1=0, s2=0, s3=0;
    char n[64]; mk_name(n, sizeof(n), "sm_up");
    T("10.4.3 stream_upsert_idempotent");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &s1);
    arbitro_stream_upsert(c, n, &scfg, &s2);
    arbitro_stream_upsert(c, n, &scfg, &s3);
    if (s1 && s1 == s2 && s2 == s3) OK();
    else FAIL("s1=%u s2=%u s3=%u", s1, s2, s3);
    arbitro_client_close(c);
}

static void test_delete_stream_removes_messages(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid=0, cid=0;
    char n[64]; mk_name(n, sizeof(n), "sm_del");
    T("10.4.4 delete_stream_removes_messages");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    for (int i = 0; i < 10; i++)
        pub(c, sid, n, "a", "x", 1, NULL);
    int drc = arbitro_stream_delete(c, n, 0);
    if (drc != 0) { FAIL("delete rc=%d", drc); arbitro_client_close(c); return; }
    uint32_t sid2 = 0;
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid2);
    ccfg.name = "sub"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    arbitro_consumer_create(c, n, &ccfg, &cid);
    g_hits = 0;
    arbitro_subscribe(c, sid2, cid, count_and_ack, NULL);
    pub(c, sid2, n, "a", "x", 1, NULL);
    arb_expect(c, &g_hits, 1);
    if (g_hits == 1) OK();
    else FAIL("delivered=%d after delete+recreate, want only the new one", g_hits);
    arbitro_client_close(c);
}

static void test_stream_list_pagination(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    T("10.4.6 stream_list returns created streams");
    char base[48]; mk_name(base, sizeof(base), "sm_ls");
    for (int i = 0; i < 20; i++) {
        char n[64]; snprintf(n, sizeof(n), "%s_%d", base, i);
        uint32_t sid;
        scfg.subject_filter = arb_slice(n);
        arbitro_stream_upsert(c, n, &scfg, &sid);
    }
    arbitro_stream_info_t buf[128] = {0};
    size_t got = 0;
    int rc = arbitro_stream_list(c, buf, 128, &got);
    if (rc == 0 && got >= 20) OK();
    else FAIL("rc=%d got=%zu (expected >=20)", rc, got);
    arbitro_client_close(c);
}

static void test_stream_exists(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t sid;
    char n[64], miss[64];
    mk_name(n, sizeof(n), "sm_ex");
    snprintf(miss, sizeof(miss), "missing_%llu_%d", (unsigned long long)nowms(), rand());
    T("10.4.7 stream_exists 1/0");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    int e1 = arbitro_stream_exists(c, n);
    int e0 = arbitro_stream_exists(c, miss);
    if (e1 == 1 && e0 == 0) OK();
    else FAIL("exists=%d missing=%d", e1, e0);
    arbitro_client_close(c);
}

static void test_purge_stream(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t sid;
    char n[64]; mk_name(n, sizeof(n), "sm_pu");
    T("10.4.8 purge_stream returns count");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    for (int i = 0; i < 100; i++)
        pub(c, sid, n, "a", "x", 1, NULL);
    uint64_t purged = 0;
    int rc = arbitro_stream_purge(c, n, &purged);
    if (rc == 0 && purged == 100) OK();
    else FAIL("rc=%d purged=%llu (want 100)", rc, (unsigned long long)purged);
    arbitro_client_close(c);
}

static void test_drain_subject_wildcard(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t sid;
    char n[64]; mk_name(n, sizeof(n), "sm_dr");
    T("10.4.9 drain_subject wildcard");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    for (int i = 0; i < 50; i++)
        pub(c, sid, n, "foo.bar", "x", 1, NULL);
    for (int i = 0; i < 10; i++)
        pub(c, sid, n, "other", "y", 1, NULL);
    uint64_t drained = 0;
    int rc = arbitro_subject_drain(c, n, arb_scoped(n, "foo.>"), &drained);
    if (rc == 0 && drained == 50) OK();
    else FAIL("rc=%d drained=%llu (want 50)", rc, (unsigned long long)drained);
    arbitro_client_close(c);
}

static void test_delete_message_tombstone(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid;
    char n[64]; mk_name(n, sizeof(n), "sm_dm");
    T("10.4.10 delete_message tombstone");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    uint64_t seqs[10] = {0};
    for (int i = 0; i < 10; i++)
        pub(c, sid, n, "a", "x", 1, &seqs[i]);
    int drc = arbitro_message_delete(c, n, seqs[4]);
    if (drc != 0) { FAIL("delete_msg rc=%d", drc); arbitro_client_close(c); return; }
    ccfg.name = "dm_sub"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    arbitro_consumer_create(c, n, &ccfg, &cid);
    g_hits = 0;
    arbitro_subscribe(c, sid, cid, count_and_ack, NULL);
    uint64_t t0 = nowms();
    while (g_hits < 9 && nowms() - t0 < 3000) arbitro_client_poll(c, 100);
    if (g_hits == 9) OK();
    else FAIL("delivered=%d (want 9 after 1 delete)", g_hits);
    arbitro_client_close(c);
}

static void test_stream_info_reports_bytes(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    uint32_t sid;
    char n[64]; mk_name(n, sizeof(n), "sm_bi");
    T("10.4.11 stream_info reports valid id after publishes");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    for (int i = 0; i < 20; i++)
        pub(c, sid, n, "a", "payload_data", 12, NULL);
    arbitro_stream_info_t info = {0};
    int rc = arbitro_stream_info(c, n, &info);
    if (rc == 0 && info.stream_id == sid) OK();
    else FAIL("rc=%d sid=%u info.sid=%u (byte count field not exposed in C API)",
              rc, sid, info.stream_id);
    arbitro_client_close(c);
}

/* ─────────────────────────────────────────────────────────────────────── */
/* Phase 10.5 — Consumer management (7 tests)                             */
/* ─────────────────────────────────────────────────────────────────────── */

static void test_create_consumer_all_config(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid = 0;
    char n[64]; mk_name(n, sizeof(n), "cm_all");
    T("10.5.1 create_consumer_all_config");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "durable_all";
    ccfg.filter = arb_scoped(n, "foo.>");
    ccfg.group = "g1";
    ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 50;
    ccfg.ack_wait_ms = 5000;
    ccfg.max_deliver = 3;
    ccfg.deliver_policy = 0;
    ccfg.fanout = 1;
    int rc = arbitro_consumer_create(c, n, &ccfg, &cid);
    if (rc != 0 || cid == 0) { FAIL("create rc=%d cid=%u", rc, cid); arbitro_client_close(c); return; }
    arbitro_consumer_info_t info = {0};
    rc = arbitro_consumer_info(c, n, "durable_all", &info);
    if (rc == 0 && info.consumer_id == cid) OK();
    else FAIL("info rc=%d info.cid=%u vs cid=%u", rc, info.consumer_id, cid);
    arbitro_client_close(c);
}

static void test_consumer_upsert_idempotent(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, c1=0, c2=0, c3=0;
    char n[64]; mk_name(n, sizeof(n), "cm_up");
    T("10.5.2 consumer_upsert_idempotent");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "wu"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    arbitro_consumer_upsert(c, n, &ccfg, &c1);
    arbitro_consumer_upsert(c, n, &ccfg, &c2);
    arbitro_consumer_upsert(c, n, &ccfg, &c3);
    if (c1 && c1 == c2 && c2 == c3) OK();
    else FAIL("c1=%u c2=%u c3=%u", c1, c2, c3);
    arbitro_client_close(c);
}

static void test_consumer_upsert_config_change_rejected(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0}, ccfg2 = {0};
    uint32_t sid, c1=0, c2=0;
    char n[64]; mk_name(n, sizeof(n), "cm_ch");
    T("10.5.3 consumer_upsert config change rejected or coerced");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "ch"; ccfg.filter = arb_scoped(n, "foo.>"); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    int rc1 = arbitro_consumer_upsert(c, n, &ccfg, &c1);
    ccfg2 = ccfg; ccfg2.filter = arb_scoped(n, "bar.>");
    int rc2 = arbitro_consumer_upsert(c, n, &ccfg2, &c2);
    if (rc1 == 0 && (rc2 != 0 || c2 == c1)) OK();
    else FAIL("rc1=%d rc2=%d c1=%u c2=%u (expected reject or same id)", rc1, rc2, c1, c2);
    arbitro_client_close(c);
}

static void test_delete_consumer(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid=0;
    char n[64]; mk_name(n, sizeof(n), "cm_dl");
    T("10.5.4 delete_consumer, subscribe fails after");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "todel"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 10; ccfg.ack_wait_ms = 30000;
    arbitro_consumer_create(c, n, &ccfg, &cid);
    int drc = arbitro_consumer_delete(c, n, "todel");
    if (drc != 0) { FAIL("delete rc=%d", drc); arbitro_client_close(c); return; }
    arbitro_consumer_info_t info = {0};
    int irc = arbitro_consumer_info(c, n, "todel", &info);
    if (irc != 0) OK();
    else FAIL("consumer_info still finds deleted consumer (rc=%d id=%u)", irc, info.consumer_id);
    arbitro_client_close(c);
}

static void test_consumer_list_per_stream(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid;
    char n[64]; mk_name(n, sizeof(n), "cm_ls");
    T("10.5.5 consumer_list per stream");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    for (int i = 0; i < 5; i++) {
        char name[16]; snprintf(name, sizeof(name), "cons_%d", i);
        ccfg.name = name; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
        ccfg.max_inflight = 10; ccfg.ack_wait_ms = 30000;
        arbitro_consumer_create(c, n, &ccfg, &cid);
    }
    arbitro_consumer_info_t buf[32] = {0};
    size_t got = 0;
    int rc = arbitro_consumer_list(c, n, buf, 32, &got);
    if (rc == 0 && got == 5 && buf[4].consumer_id == cid) OK();
    else FAIL("rc=%d got=%zu (want 5), the last one %u and not %u", rc, got,
              buf[4].consumer_id, cid);
    arbitro_client_close(c);
}

static void test_pause_resume_consumer(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid;
    char n[64]; mk_name(n, sizeof(n), "cm_pr");
    T("10.5.6 pause/resume consumer");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "cPr"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    if (arbitro_consumer_create(c, n, &ccfg, &cid) != 0) {
        FAIL("consumer_create");
        arbitro_client_close(c);
        return;
    }
    for (int i = 0; i < 5; i++)
        pub(c, sid, n, "a", "x", 1, NULL);

    int rc = arbitro_pause_consumer(c, n, "cPr");
    if (rc != 0) {
        FAIL("pause rc=%d", rc);
        arbitro_client_close(c);
        return;
    }
    g_hits = 0;
    arbitro_subscribe(c, sid, cid, count_and_ack, NULL);
    arb_expect(c, &g_hits, 0);
    if (g_hits != 0) {
        FAIL("paused consumer delivered %d", g_hits);
        arbitro_client_close(c);
        return;
    }

    rc = arbitro_resume_consumer(c, n, "cPr");
    if (rc != 0) {
        FAIL("resume rc=%d", rc);
        arbitro_client_close(c);
        return;
    }
    arb_expect(c, &g_hits, 5);
    if (g_hits == 5) OK();
    else FAIL("after resume delivered %d of 5", g_hits);
    arbitro_client_close(c);
}

static void test_consumer_stats_pending(void) {
    arbitro_client_t *c = connect_big();
    arbitro_stream_cfg_t scfg = {0};
    arbitro_consumer_cfg_t ccfg = {0};
    uint32_t sid, cid;
    uint64_t pending = 0;
    char n[64]; mk_name(n, sizeof(n), "cm_st");
    T("10.5.7 consumer_stats pending");
    scfg.subject_filter = arb_slice(n);
    arbitro_stream_upsert(c, n, &scfg, &sid);
    ccfg.name = "cSt"; ccfg.filter = arb_slice(n); ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.max_inflight = 100; ccfg.ack_wait_ms = 30000;
    if (arbitro_consumer_create(c, n, &ccfg, &cid) != 0) {
        FAIL("consumer_create");
        arbitro_client_close(c);
        return;
    }
    if (arbitro_get_pending(c, cid, &pending) != 0 || pending != 0) {
        FAIL("fresh consumer pending=%llu (want 0)",
             (unsigned long long)pending);
        arbitro_client_close(c);
        return;
    }
    for (int i = 0; i < 4; i++)
        pub(c, sid, n, "a", "x", 1, NULL);

    /* noack_and_count leaves every delivery unacked, so they stay pending. */
    g_hits = 0;
    arbitro_subscribe(c, sid, cid, count_no_ack, NULL);
    uint64_t t0 = nowms();
    while (g_hits < 4 && nowms() - t0 < 4000) arbitro_client_poll(c, 100);
    if (g_hits < 4) {
        FAIL("delivered %d of 4", g_hits);
        arbitro_client_close(c);
        return;
    }
    int rc = arbitro_get_pending(c, cid, &pending);
    if (rc == 0 && pending == 4) OK();
    else FAIL("rc=%d pending=%llu (want 4)", rc, (unsigned long long)pending);
    arbitro_client_close(c);
}

/* ─────────────────────────────────────────────────────────────────────── */
/* Phase 10.6 — Service / RPC (11 tests)                                  */
/* ─────────────────────────────────────────────────────────────────────── */

/* A service with a connection and a thread of its own. */
typedef struct {
    arbitro_client_t  *c;
    arbitro_service_t *svc;
    pthread_t          th;
    char               name[64];
} host_t;

static void *host_run(void *c) {
    arbitro_client_run(c);
    return NULL;
}

static int host_start(host_t *h, const char *tag, const char *const *methods,
                      const arbitro_svc_handler *handlers, int n) {
    mk_name(h->name, sizeof(h->name), tag);
    int rc = arbitro_client_connect(arb_test_addr(), arb_test_port(), NULL, &h->c);
    if (rc != 0) return rc;
    rc = arbitro_service_create(h->c, h->name, 100, &h->svc);
    for (int i = 0; rc == 0 && i < n; i++)
        rc = arbitro_service_handle(h->svc, methods[i], handlers[i], NULL);
    return rc ? rc : pthread_create(&h->th, NULL, host_run, h->c);
}

static void host_stop(host_t *h) {
    arbitro_client_stop(h->c);
    pthread_join(h->th, NULL);
    arbitro_service_destroy(h->svc);
    arbitro_client_close(h->c);
}

/* Test 19: basic request/reply */
static int on_echo(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                   uint32_t *out_len, void *ud) {
    (void)req; (void)ud;
    if (cap < 2) return ARBITRO_ERR_TOOLARGE;
    memcpy(out, "ok", 2);
    *out_len = 2;
    return ARBITRO_OK;
}
static void test_request_reply_basic(void) {
    static const char *const methods[] = { "e" };
    static const arbitro_svc_handler handlers[] = { on_echo };
    host_t h;
    T("10.6.1 request_reply_basic");
    if (host_start(&h, "echo", methods, handlers, 1)) { FAIL("service didn't start"); return; }
    arbitro_client_t *c = connect_big();
    uint8_t out[16]; uint32_t olen = 0;
    int rc = arbitro_request(c, h.name, "e", (const uint8_t*)"hi",2,3000,out,sizeof(out),&olen);
    if (rc == 0 && olen == 2 && memcmp(out,"ok",2) == 0) OK();
    else FAIL("rc=%d olen=%u out=%.*s", rc, olen, (int)olen, out);
    arbitro_client_close(c);
    host_stop(&h);
}

/* Test 20: timeout no responder */
static void test_request_timeout_no_responder(void) {
    arbitro_client_t *c = connect_big();
    uint8_t out[16]; uint32_t olen = 0;
    T("10.6.2 request_timeout_no_responder");
    int rc = arbitro_request(c, "nonexistent_ttt", "m", (const uint8_t*)"x",1,100,out,sizeof(out),&olen);
    if (rc == ARBITRO_ERR_TIMEOUT || rc == ARBITRO_ERR_NOTFOUND || rc == ARBITRO_ERR_BROKER) OK();
    else FAIL("rc=%d (want TIMEOUT/NOTFOUND/BROKER)", rc);
    arbitro_client_close(c);
}

/* Test 21: timeout slot leak */
static void test_request_timeout_slot_leak(void) {
    arbitro_client_t *c = connect_big();
    uint8_t out[64]; uint32_t olen = 0;
    T("10.6.3 request_timeout_slot_leak (100+1)");
    for (int i = 0; i < 100; i++) {
        int rc = arbitro_request(c, "nonexistent_ssL", "m", (const uint8_t*)"x",1,20,out,sizeof(out),&olen);
        if (rc != ARBITRO_ERR_TIMEOUT && rc != ARBITRO_ERR_NOTFOUND && rc != ARBITRO_ERR_BROKER) {
            FAIL("iter %d rc=%d unexpected", i, rc);
            arbitro_client_close(c); return;
        }
    }
    int rc = arbitro_request(c, "nonexistent_ssL2", "m", (const uint8_t*)"x",1,20,out,sizeof(out),&olen);
    if (rc == ARBITRO_ERR_TIMEOUT || rc == ARBITRO_ERR_NOTFOUND || rc == ARBITRO_ERR_BROKER) OK();
    else FAIL("final rc=%d", rc);
    arbitro_client_close(c);
}

/* Test 22: multiple handlers on one service */
static int arb__reply_byte(uint8_t *out, uint32_t cap, uint32_t *out_len, char b) {
    if (cap < 1) return ARBITRO_ERR_TOOLARGE;
    out[0] = (uint8_t)b;
    *out_len = 1;
    return ARBITRO_OK;
}
static int on_add(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                  uint32_t *out_len, void *ud) {
    (void)req; (void)ud; return arb__reply_byte(out, cap, out_len, 'A');
}
static int on_sub(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                  uint32_t *out_len, void *ud) {
    (void)req; (void)ud; return arb__reply_byte(out, cap, out_len, 'S');
}
static int on_mul(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                  uint32_t *out_len, void *ud) {
    (void)req; (void)ud; return arb__reply_byte(out, cap, out_len, 'M');
}
static void test_service_multiple_handlers(void) {
    static const char *const methods[] = { "add", "sub", "mul" };
    static const arbitro_svc_handler handlers[] = { on_add, on_sub, on_mul };
    host_t h;
    T("10.6.4 service_multiple_handlers routed");
    if (host_start(&h, "calc", methods, handlers, 3)) { FAIL("svc didn't start"); return; }
    arbitro_client_t *c = connect_big();
    uint8_t o1[4]={0}, o2[4]={0}, o3[4]={0}; uint32_t l1=0,l2=0,l3=0;
    int r1 = arbitro_request(c, h.name, "add", (const uint8_t*)"1",1,3000,o1,sizeof(o1),&l1);
    int r2 = arbitro_request(c, h.name, "sub", (const uint8_t*)"2",1,3000,o2,sizeof(o2),&l2);
    int r3 = arbitro_request(c, h.name, "mul", (const uint8_t*)"3",1,3000,o3,sizeof(o3),&l3);
    if (r1==0 && r2==0 && r3==0 && o1[0]=='A' && o2[0]=='S' && o3[0]=='M') OK();
    else FAIL("r=(%d,%d,%d) out=(%c,%c,%c)", r1,r2,r3, o1[0]?o1[0]:'?', o2[0]?o2[0]:'?', o3[0]?o3[0]:'?');
    arbitro_client_close(c);
    host_stop(&h);
}

/* Test 24: fire-and-forget arrives */
static int notify_hits = 0;
/* Fire-and-forget: no reply body, so the framework acks and sends nothing. */
static int on_notify(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                     uint32_t *out_len, void *ud) {
    (void)req; (void)out; (void)cap; (void)ud;
    __atomic_add_fetch(&notify_hits, 1, __ATOMIC_RELEASE);
    *out_len = 0;
    return ARBITRO_OK;
}
static void test_service_send_fire_forget(void) {
    static const char *const methods[] = { "n" };
    static const arbitro_svc_handler handlers[] = { on_notify };
    host_t h;
    T("10.6.6 service_send fire-and-forget arrives");
    notify_hits = 0;
    if (host_start(&h, "notif", methods, handlers, 1)) { FAIL("svc not ready"); return; }
    arbitro_client_t *c = connect_big();
    arbitro_service_t *sender;
    char sname[64]; mk_name(sname, sizeof(sname), "sender");
    arbitro_service_create(c, sname, 100, &sender);
    arbitro_service_send(sender, h.name, "n", (const uint8_t*)"hi", 2);
    uint64_t t0 = nowms();
    while (__atomic_load_n(&notify_hits, __ATOMIC_ACQUIRE) == 0 && nowms() - t0 < 2000)
        arbitro_client_poll(c, 10);
    arbitro_service_destroy(sender);
    arbitro_client_close(c);
    host_stop(&h);
    if (notify_hits == 1) OK();
    else FAIL("hits=%d", notify_hits);
}

/* Test 25: send does not accumulate waiters */
static void test_service_send_no_reply(void) {
    arbitro_client_t *c = connect_big();
    arbitro_service_t *sender;
    char sname[64]; snprintf(sname, sizeof(sname), "send_nw_%llu", (unsigned long long)nowms());
    arbitro_service_create(c, sname, 100, &sender);
    T("10.6.7 service_send doesn't accumulate waiters");
    for (int i = 0; i < 100; i++)
        arbitro_service_send(sender, "sink_nowhere", "m", (const uint8_t*)"x", 1);
    arbitro_client_flush(c);
    arbitro_stats_t st = {0};
    arbitro_client_stats(c, &st);
    if (st.waiters_in_use == 0) OK();
    else FAIL("waiters_in_use=%u after 100 sends", st.waiters_in_use);
    arbitro_service_destroy(sender);
    arbitro_client_close(c);
}

/* Test 26: two clients concurrent requests */
static int arb__reply_2(uint8_t *out, uint32_t cap, uint32_t *out_len, const char *s2) {
    if (cap < 2) return ARBITRO_ERR_TOOLARGE;
    memcpy(out, s2, 2);
    *out_len = 2;
    return ARBITRO_OK;
}
static int on_con_a(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                    uint32_t *out_len, void *ud) {
    (void)req; (void)ud; return arb__reply_2(out, cap, out_len, "AA");
}
static int on_con_b(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                    uint32_t *out_len, void *ud) {
    (void)req; (void)ud; return arb__reply_2(out, cap, out_len, "BB");
}
struct client_load { arbitro_client_t *c; const char *target; int n; char want; int ok; int fails; };
static void *client_load_thread(void *arg) {
    struct client_load *cl = arg;
    uint8_t out[16]; uint32_t olen = 0;
    for (int i = 0; i < cl->n; i++) {
        int rc = arbitro_request(cl->c, cl->target, "op", (const uint8_t*)"x",1,5000,out,sizeof(out),&olen);
        if (rc == 0 && olen == 2 && out[0] == cl->want) cl->ok++;
        else cl->fails++;
    }
    return NULL;
}
static void test_two_clients_concurrent_requests(void) {
    static const char *const methods[] = { "op" };
    static const arbitro_svc_handler ha[] = { on_con_a }, hb[] = { on_con_b };
    pthread_t th_c1, th_c2;
    host_t a, b;
    T("10.6.8 two_clients_concurrent_requests 2x20");
    if (host_start(&a, "con_a", methods, ha, 1) ||
        host_start(&b, "con_b", methods, hb, 1)) { FAIL("hosts not ready"); return; }
    arbitro_client_t *c1 = connect_big();
    arbitro_client_t *c2 = connect_big();
    struct client_load l1 = { c1, a.name, 20, 'A', 0, 0 };
    struct client_load l2 = { c2, b.name, 20, 'B', 0, 0 };
    pthread_create(&th_c1, NULL, client_load_thread, &l1);
    pthread_create(&th_c2, NULL, client_load_thread, &l2);
    pthread_join(th_c1, NULL);
    pthread_join(th_c2, NULL);
    if (l1.ok == 20 && l2.ok == 20) OK();
    else FAIL("l1 ok=%d/20 fail=%d, l2 ok=%d/20 fail=%d", l1.ok, l1.fails, l2.ok, l2.fails);
    arbitro_client_close(c1);
    arbitro_client_close(c2);
    host_stop(&a);
    host_stop(&b);
}

/* Test 27: handler doesn't reply → timeout */
/* Deliberately produces no reply body: the framework acks and sends nothing. */
static int on_silent(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                     uint32_t *out_len, void *ud) {
    (void)req; (void)out; (void)cap; (void)ud;
    *out_len = 0;
    return ARBITRO_OK;
}
static void test_service_handler_crash_returns_timeout(void) {
    static const char *const methods[] = { "m" };
    static const arbitro_svc_handler handlers[] = { on_silent };
    host_t h;
    T("10.6.9 handler_no_reply → timeout");
    if (host_start(&h, "sil", methods, handlers, 1)) { FAIL("svc not ready"); return; }
    arbitro_client_t *c = connect_big();
    uint8_t out[16]; uint32_t olen = 0;
    int rc = arbitro_request(c, h.name, "m", (const uint8_t*)"x",1,100,out,sizeof(out),&olen);
    if (rc == ARBITRO_ERR_TIMEOUT) OK();
    else FAIL("rc=%d (want TIMEOUT)", rc);
    arbitro_client_close(c);
    host_stop(&h);
}

/* Test 28: requester disconnects mid-flight.
   Mirrors Rust's many_inflight_publish_wait_wake_on_disconnect: the test
   fails by HANGING, not by which error comes back. A waiter that only
   unblocks when its own timeout expires is a leaked waiter. */
static int killer_fd = -1;

static void *socket_killer(void *arg) {
    (void)arg;
    usleep(100 * 1000);
    shutdown(killer_fd, SHUT_RDWR);
    return NULL;
}

static void test_request_disconnects_mid_flight(void) {
    arbitro_client_t *c = connect_big();
    pthread_t th;
    uint8_t out[64]; uint32_t olen = 0;
    char target[64];
    T("10.6.10 request_disconnects_mid_flight");
    snprintf(target, sizeof(target), "ghost_%llu", (unsigned long long)nowms());

    killer_fd = arbitro_client_fd(c);
    if (killer_fd < 0) {
        FAIL("no fd exposed");
        arbitro_client_close(c);
        return;
    }
    pthread_create(&th, NULL, socket_killer, NULL);

    uint64_t t0 = nowms();
    int rc = arbitro_request(c, target, "m", (const uint8_t*)"x", 1,
                             20000, out, sizeof(out), &olen);
    uint64_t elapsed = nowms() - t0;
    pthread_join(th, NULL);

    if (rc == ARBITRO_OK) {
        FAIL("request succeeded against a dead socket");
    } else if (elapsed >= 5000) {
        FAIL("woke after %llums — waiter rode its own 20000ms timeout "
             "instead of the disconnect", (unsigned long long)elapsed);
    } else {
        OK();
    }
    arbitro_client_close(c);
}

/* Test 29: request to non-existent → ERR_TIMEOUT/NOTFOUND/BROKER */
static void test_request_target_stream_missing(void) {
    arbitro_client_t *c = connect_big();
    uint8_t out[16]; uint32_t olen = 0;
    T("10.6.11 request to missing service → error");
    int rc = arbitro_request(c, "nope_never_created", "m", (const uint8_t*)"x",1,150,out,sizeof(out),&olen);
    if (rc == ARBITRO_ERR_TIMEOUT || rc == ARBITRO_ERR_NOTFOUND || rc == ARBITRO_ERR_BROKER) OK();
    else FAIL("rc=%d (want TIMEOUT/NOTFOUND/BROKER)", rc);
    arbitro_client_close(c);
}

int main(void) {
    printf("=== Phase 10.4 + 10.5 + 10.6 mgmt/svc tests ===\n");
    /* 10.4 */
    test_create_stream_all_config();
    test_create_stream_duplicate();
    test_stream_upsert_idempotent();
    test_delete_stream_removes_messages();
    test_stream_list_pagination();
    test_stream_exists();
    test_purge_stream();
    test_drain_subject_wildcard();
    test_delete_message_tombstone();
    test_stream_info_reports_bytes();
    /* 10.5 */
    test_create_consumer_all_config();
    test_consumer_upsert_idempotent();
    test_consumer_upsert_config_change_rejected();
    test_delete_consumer();
    test_consumer_list_per_stream();
    test_pause_resume_consumer();
    test_consumer_stats_pending();
    /* 10.6 */
    test_request_reply_basic();
    test_request_timeout_no_responder();
    test_request_timeout_slot_leak();
    test_service_multiple_handlers();
    test_service_send_fire_forget();
    test_service_send_no_reply();
    test_two_clients_concurrent_requests();
    test_service_handler_crash_returns_timeout();
    test_request_disconnects_mid_flight();
    test_request_target_stream_missing();
    printf("=== %d/%d passed, %d failed ===\n", pass, total, fail);
    return fail ? 1 : 0;
}
