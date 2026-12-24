#ifndef _WIN32
#  ifndef _POSIX_C_SOURCE
#    define _POSIX_C_SOURCE 200112L
#  endif
#endif

#include "test_harness.h"
#include "arbitro/arbitro.h"
#include <stdint.h>

/* Pull internal helpers for testing — include the .c directly */
#define ARB__TESTING
#include "../src/arbitro.c"

/* ═══════════════════════════════════════════════════════════════════════════ */
/* LE codec tests                                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_put_get_u16) {
    uint8_t buf[2];
    arb__put_u16(buf, 0x1234);
    ARB_ASSERT_EQ(buf[0], 0x34);
    ARB_ASSERT_EQ(buf[1], 0x12);
    ARB_ASSERT_EQ(arb__get_u16(buf), 0x1234);
    ARB_PASS();
}

ARB_TEST(test_put_get_u32) {
    uint8_t buf[4];
    arb__put_u32(buf, 0xDEADBEEF);
    ARB_ASSERT_EQ(buf[0], 0xEF);
    ARB_ASSERT_EQ(buf[1], 0xBE);
    ARB_ASSERT_EQ(buf[2], 0xAD);
    ARB_ASSERT_EQ(buf[3], 0xDE);
    ARB_ASSERT_EQ(arb__get_u32(buf), 0xDEADBEEF);
    ARB_PASS();
}

ARB_TEST(test_put_get_u64) {
    uint8_t buf[8];
    arb__put_u64(buf, 0x0102030405060708ULL);
    ARB_ASSERT_EQ(buf[0], 0x08);
    ARB_ASSERT_EQ(buf[7], 0x01);
    ARB_ASSERT_EQ(arb__get_u64(buf), 0x0102030405060708ULL);
    ARB_PASS();
}

ARB_TEST(test_le_unaligned) {
    uint8_t buf[12];
    memset(buf, 0xAA, sizeof(buf));
    arb__put_u32(buf + 1, 0x12345678);
    ARB_ASSERT_EQ(arb__get_u32(buf + 1), 0x12345678);
    arb__put_u64(buf + 3, 0xFEDCBA9876543210ULL);
    ARB_ASSERT_EQ(arb__get_u64(buf + 3), 0xFEDCBA9876543210ULL);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Frame header tests                                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_hdr_standard_roundtrip) {
    uint8_t hdr[16];
    arb_frame_t fr;

    arb__hdr_write(hdr, 0x0101, 0x01, 0x10, 1024, 42);
    arb__hdr_parse(hdr, &fr);

    ARB_ASSERT_EQ(fr.action, 0x0101);
    ARB_ASSERT_EQ(fr.flags, 0x01);
    ARB_ASSERT_EQ(fr.entry_flags, 0x10);
    ARB_ASSERT_EQ(fr.msg_len, 1024u);
    ARB_ASSERT_EQ(fr.seq, 42u);
    ARB_ASSERT_EQ(fr.is_envelope, 0);
    ARB_PASS();
}

ARB_TEST(test_hdr_envelope_repbatch) {
    uint8_t hdr[16];
    arb_frame_t fr;

    arb__put_u16(hdr + 0, 0x0205);
    hdr[2] = 0;
    hdr[3] = 0;
    arb__put_u32(hdr + 4, 7);       /* stream_id */
    arb__put_u32(hdr + 8, 2048);    /* msg_len at offset 8! */
    arb__put_u32(hdr + 12, 99);     /* env_seq */

    arb__hdr_parse(hdr, &fr);

    ARB_ASSERT_EQ(fr.action, 0x0205);
    ARB_ASSERT_EQ(fr.is_envelope, 1);
    ARB_ASSERT_EQ(fr.stream_id, 7u);
    ARB_ASSERT_EQ(fr.msg_len, 2048u);
    ARB_ASSERT_EQ(fr.env_seq, 99u);
    ARB_PASS();
}

ARB_TEST(test_hdr_envelope_fanoutbatch) {
    uint8_t hdr[16];
    arb_frame_t fr;

    arb__put_u16(hdr + 0, 0x0207);
    hdr[2] = 0;
    hdr[3] = 0;
    arb__put_u32(hdr + 4, 3);
    arb__put_u32(hdr + 8, 512);
    arb__put_u32(hdr + 12, 1);

    arb__hdr_parse(hdr, &fr);

    ARB_ASSERT_EQ(fr.action, 0x0207);
    ARB_ASSERT_EQ(fr.is_envelope, 1);
    ARB_ASSERT_EQ(fr.msg_len, 512u);
    ARB_PASS();
}

ARB_TEST(test_hdr_standard_misparse_proof) {
    uint8_t hdr[16];
    arb_frame_t fr_envelope, fr_standard;

    arb__put_u16(hdr + 0, 0x0205);
    hdr[2] = 0; hdr[3] = 0;
    arb__put_u32(hdr + 4, 100);   /* stream_id=100 in envelope, msg_len=100 if standard */
    arb__put_u32(hdr + 8, 5000);  /* msg_len=5000 in envelope, seq low bits if standard */
    arb__put_u32(hdr + 12, 0);

    arb__hdr_parse(hdr, &fr_envelope);
    ARB_ASSERT_EQ(fr_envelope.msg_len, 5000u);

    /* Force standard parse would read msg_len from offset 4 = 100 — WRONG */
    fr_standard.msg_len = arb__get_u32(hdr + 4);
    ARB_ASSERT(fr_standard.msg_len != fr_envelope.msg_len);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Publish body tests                                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_publish_body_layout) {
    uint8_t buf[128];
    uint8_t subject[] = "orders.new";
    uint8_t msgid[] = "dedup1";
    uint8_t payload[] = "hello";
    uint32_t len;

    len = arb__publish_body(buf, 42,
                            subject, 10, msgid, 6, payload, 5);

    ARB_ASSERT_EQ(arb__get_u32(buf + 0), 42u);
    ARB_ASSERT_EQ(arb__get_u16(buf + 4), 10u);
    ARB_ASSERT_EQ(arb__get_u16(buf + 6), 6u);
    ARB_ASSERT_MEM(buf + 8, subject, 10);
    ARB_ASSERT_MEM(buf + 18, msgid, 6);
    ARB_ASSERT_MEM(buf + 24, payload, 5);
    ARB_ASSERT_EQ(len, 8u + 10 + 6 + 5);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Ack body tests                                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_ack_body_layout) {
    uint8_t frame[ARB_HDR_LEN + 16];
    arb__hdr_write(frame, ARB_ACT_NACK, 0, 0, 16, 1);
    arb__put_u32(frame + ARB_HDR_LEN + 0, 5);      /* consumer_id */
    arb__put_u32(frame + ARB_HDR_LEN + 4, 0xABCD); /* sub_id */
    arb__put_u64(frame + ARB_HDR_LEN + 8, 100);    /* seq */

    ARB_ASSERT_EQ(arb__get_u32(frame + ARB_HDR_LEN + 0), 5u);
    ARB_ASSERT_EQ(arb__get_u32(frame + ARB_HDR_LEN + 4), 0xABCDu);
    ARB_ASSERT_EQ(arb__get_u64(frame + ARB_HDR_LEN + 8), 100u);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Reply-to codec tests                                                       */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_replyto_roundtrip) {
    uint8_t buf[64];
    uint8_t subject[] = "_svc.calc._r.42";
    uint32_t encoded_len;
    uint32_t out_stream_id;
    const uint8_t *out_subject;
    uint16_t out_subject_len;
    int rc;

    ARB_ASSERT_EQ(arb__replyto_encode(buf, sizeof(buf), 7, subject, 15, &encoded_len), ARBITRO_OK);
    ARB_ASSERT_EQ(encoded_len, 20u);
    ARB_ASSERT_EQ(buf[0], 0xFF);

    rc = arb__replyto_decode(buf, (uint16_t)encoded_len,
                             &out_stream_id, &out_subject, &out_subject_len);
    ARB_ASSERT_EQ(rc, ARBITRO_OK);
    ARB_ASSERT_EQ(out_stream_id, 7u);
    ARB_ASSERT_EQ(out_subject_len, 15u);
    ARB_ASSERT_MEM(out_subject, subject, 15);
    ARB_PASS();
}

ARB_TEST(test_replyto_bad_magic) {
    uint8_t buf[8] = {0x00, 1, 2, 3, 4, 5, 6, 7};
    uint32_t sid;
    const uint8_t *subj;
    uint16_t slen;

    int rc = arb__replyto_decode(buf, 8, &sid, &subj, &slen);
    ARB_ASSERT_EQ(rc, ARBITRO_ERR_PROTOCOL);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* JSON emitter tests                                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_json_bytes_format) {
    uint8_t buf[256];
    arb_json_t j;
    const char *expected = "{\"name\":[111,114,100,101,114,115],\"filter\":[111,114,100,101,114,115,46,62]}";

    arb__json_begin(&j, buf, sizeof(buf));
    arb__json_key(&j, "name");
    arb__json_bytes(&j, (const uint8_t *)"orders", 6);
    arb__json_key(&j, "filter");
    arb__json_bytes(&j, (const uint8_t *)"orders.>", 8);
    size_t len = arb__json_end(&j);

    ARB_ASSERT(len > 0);
    ARB_ASSERT_EQ(len, strlen(expected));
    ARB_ASSERT_MEM(buf, expected, len);
    ARB_PASS();
}

ARB_TEST(test_json_overflow) {
    uint8_t buf[10];
    arb_json_t j;

    arb__json_begin(&j, buf, sizeof(buf));
    arb__json_key(&j, "very_long_key_that_overflows");
    size_t len = arb__json_end(&j);
    ARB_ASSERT_EQ(len, 0u);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Error string test                                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_err_str) {
    ARB_ASSERT(strcmp(arbitro_err_str(ARBITRO_OK), "ok") == 0);
    ARB_ASSERT(strcmp(arbitro_err_str(ARBITRO_ERR_TIMEOUT), "timeout") == 0);
    ARB_ASSERT(strcmp(arbitro_err_str(-99), "unknown error") == 0);
    ARB_ASSERT(strcmp(arbitro_errcode_str(ARBITRO_ERRCODE_INVALID_SCHEDULE), "invalid schedule") == 0);
    ARB_ASSERT(strcmp(arbitro_errcode_str(0x0204), "unknown error code") == 0);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Opts init test                                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_opts_defaults) {
    arbitro_opts_t opts;
    arbitro_opts_init(&opts);
    ARB_ASSERT_EQ(opts.connect_timeout_ms, 5000u);
    ARB_ASSERT_EQ(opts.request_timeout_ms, 5000u);
    ARB_ASSERT_EQ(opts.frame_buf_size, (uint32_t)ARBITRO_DEFAULT_FRAME_BUF);
    ARB_ASSERT_EQ(opts.reconnect, 0);
    /* 0 = retry forever, matching arbitro-client-tokio's ReconnectPolicy
       default (max_attempts: None). A finite default silently abandons a
       client after a long outage, which is the failure mode reconnect exists
       to prevent. */
    ARB_ASSERT_EQ(opts.reconnect_max, 0u);
    ARB_ASSERT_EQ(opts.reconnect_delay_ms, 500u);
    ARB_PASS();
}

/* A client that was never connected: what it sends stays in its queue. */
static arbitro_client_t *arb__test_make_client(void) {
    return arb__new(ARBITRO_DEFAULT_FRAME_BUF);
}

static void arb__test_free_client(arbitro_client_t *c) {
    if (c) arb__free(c);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Acks: one queue, in the order of the calls                                 */
/* ═══════════════════════════════════════════════════════════════════════════ */

static arbitro_msg_t arb__test_msg(arbitro_client_t *c, uint32_t consumer_id, uint64_t seq) {
    arbitro_msg_t m;
    memset(&m, 0, sizeof(m));
    m.client = c;
    m.consumer_id = consumer_id;
    m.sub_id = 9;
    m.seq = seq;
    return m;
}

ARB_TEST(test_acks_in_a_row_share_a_frame) {
    arbitro_client_t *c = arb__test_make_client();
    arb_frame_t fr;
    uint64_t seq;
    for (seq = 100; seq < 103; seq++) {
        arbitro_msg_t m = arb__test_msg(c, 7, seq);
        ARB_ASSERT_EQ(arbitro_msg_ack(&m), ARBITRO_OK);
    }
    arb__hdr_parse(c->wr_buf, &fr);
    ARB_ASSERT_EQ(fr.action, ARB_ACT_BATCH_ACK);
    ARB_ASSERT_EQ(fr.msg_len, 8u + 3u * 16u);
    ARB_ASSERT_EQ(c->wr_len, (size_t)ARB_HDR_LEN + 8 + 3 * 16);
    ARB_ASSERT_EQ(arb__get_u32(c->wr_buf + 16), 7u);
    ARB_ASSERT_EQ(arb__get_u32(c->wr_buf + 20), 3u);
    ARB_ASSERT_EQ(arb__get_u64(c->wr_buf + 24 + 32), 102u);
    ARB_ASSERT_EQ(arb__get_u32(c->wr_buf + 24 + 40), 9u);
    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_a_nack_between_acks_keeps_its_place_and_delay) {
    arbitro_client_t *c = arb__test_make_client();
    arbitro_msg_t a = arb__test_msg(c, 7, 1), b = arb__test_msg(c, 7, 2);
    const uint8_t *second = NULL, *third;
    ARB_ASSERT_EQ(arbitro_msg_ack(&a), ARBITRO_OK);
    ARB_ASSERT_EQ(arbitro_msg_nack_delay(&b, 1500), ARBITRO_OK);
    ARB_ASSERT_EQ(arbitro_msg_ack(&a), ARBITRO_OK);
    second = c->wr_buf + ARB_HDR_LEN + 24;
    third = second + ARB_HDR_LEN + 24;
    ARB_ASSERT_EQ(arb__get_u16(c->wr_buf), ARB_ACT_BATCH_ACK);
    ARB_ASSERT_EQ(arb__get_u16(second), ARB_ACT_BATCH_NACK);
    ARB_ASSERT_EQ(arb__get_u64(second + 24), 2u);
    ARB_ASSERT_EQ(arb__get_u32(second + 36), 1500u);
    ARB_ASSERT_EQ(arb__get_u16(third), ARB_ACT_BATCH_ACK);
    arb__test_free_client(c);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Cron — CreateCron JSON body, CronFire decode, CronAck encode              */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB_TEST(test_cron_body_with_tz) {
    uint8_t body[512];
    size_t n = arb__cron_body(body, sizeof(body), "job-1", "0 * * * *", "UTC");
    const char *want =
        "{\"name\":\"job-1\",\"every\":\"0 * * * *\",\"tz\":\"UTC\","
        "\"timeout_ms\":0,\"overlap\":false}";
    ARB_ASSERT_EQ(n, strlen(want));
    ARB_ASSERT_MEM(body, want, n);
    ARB_PASS();
}

ARB_TEST(test_cron_body_no_tz) {
    uint8_t body[512];
    size_t n = arb__cron_body(body, sizeof(body), "job-2", "*/5 * * * *", NULL);
    const char *want =
        "{\"name\":\"job-2\",\"every\":\"*/5 * * * *\","
        "\"timeout_ms\":0,\"overlap\":false}";
    ARB_ASSERT_EQ(n, strlen(want));
    ARB_ASSERT_MEM(body, want, n);
    ARB_PASS();
}

ARB_TEST(test_cron_ack_body) {
    uint8_t body[8];
    arb__cron_ack_body(body, (const uint8_t *)"job-a", 5, 1);
    ARB_ASSERT_EQ(arb__get_u16(body), 5u);
    ARB_ASSERT_EQ(body[2], 0u);
    ARB_ASSERT_MEM(body + 3, "job-a", 5);
    arb__cron_ack_body(body, (const uint8_t *)"j", 1, 0);
    ARB_ASSERT_EQ(body[2], 1u);
    ARB_PASS();
}

static arbitro_cron_fire_t g_cron_last_fire;
static int g_cron_fire_hits;
static int arb__test_cron_cb(const arbitro_cron_fire_t *fire, void *user) {
    g_cron_last_fire = *fire;
    g_cron_fire_hits++;
    return user ? *(int *)user : 0;
}

ARB_TEST(test_cron_fire_dispatch_decodes_and_invokes) {
    arbitro_client_t *c = arb__test_make_client();
    uint8_t fbody[ARB_CRON_FIRE_FIXED + 8];
    const char *name = "nightly";
    uint16_t nlen = (uint16_t)strlen(name);

    arb_cron_t *slot = arb__cron_alloc(c);
    ARB_ASSERT(slot != NULL);
    memcpy(slot->name, name, nlen);
    slot->name_len = nlen;
    slot->cb = arb__test_cron_cb;
    slot->ud = NULL;
    slot->active = 1;

    arb__put_u16(fbody, nlen);
    arb__put_u64(fbody + 2, 1752000000000ULL);
    arb__put_u64(fbody + 10, 42);
    memcpy(fbody + ARB_CRON_FIRE_FIXED, name, nlen);

    g_cron_fire_hits = 0;
    arb__dispatch_cron_fire(c, fbody, ARB_CRON_FIRE_FIXED + nlen);

    ARB_ASSERT_EQ(g_cron_fire_hits, 1);
    ARB_ASSERT_EQ(g_cron_last_fire.name_len, nlen);
    ARB_ASSERT_EQ(g_cron_last_fire.fire_time_ms, 1752000000000ULL);
    ARB_ASSERT_EQ(g_cron_last_fire.fire_count, 42u);
    ARB_ASSERT_MEM(g_cron_last_fire.name, name, nlen);
    ARB_ASSERT_EQ(arb__get_u16(c->wr_buf), ARB_ACT_CRON_ACK);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_cron_fire_dispatch_unknown_name_ignored) {
    arbitro_client_t *c = arb__test_make_client();
    uint8_t fbody[ARB_CRON_FIRE_FIXED + 4];
    const char *name = "gone";

    arb__put_u16(fbody, 4);
    arb__put_u64(fbody + 2, 1);
    arb__put_u64(fbody + 10, 1);
    memcpy(fbody + ARB_CRON_FIRE_FIXED, name, 4);

    g_cron_fire_hits = 0;
    ARB_ASSERT_EQ(arb__dispatch_cron_fire(c, fbody, ARB_CRON_FIRE_FIXED + 4),
                  ARBITRO_OK);
    ARB_ASSERT_EQ(g_cron_fire_hits, 0);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_cron_fire_dispatch_truncated) {
    arbitro_client_t *c = arb__test_make_client();
    uint8_t fbody[4] = {1, 2, 3, 4};
    ARB_ASSERT_EQ(arb__dispatch_cron_fire(c, fbody, 4), ARBITRO_ERR_PROTOCOL);
    arb__test_free_client(c);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Consumer group defaulting (group -> name -> stream)                        */
/* ═══════════════════════════════════════════════════════════════════════════ */

static void arb__test_group_json(const char *s, char *out, size_t cap) {
    size_t i, len = strlen(s);
    int n = snprintf(out, cap, "\"group\":[");
    for (i = 0; i < len; i++)
        n += snprintf(out + n, cap - (size_t)n, i ? ",%u" : "%u",
                      (unsigned)(unsigned char)s[i]);
    snprintf(out + n, cap - (size_t)n, "]");
}

static int arb__test_body_has_group(const arbitro_consumer_cfg_t *cfg,
                                    const char *stream, const char *expect) {
    uint8_t body[4096];
    char text[4097];
    char want[512];
    size_t blen = arb__consumer_body(body, sizeof(body), 7, stream, cfg);
    if (blen == 0) return 0;
    memcpy(text, body, blen);
    text[blen] = '\0';
    arb__test_group_json(expect, want, sizeof(want));
    return strstr(text, want) != NULL;
}

ARB_TEST(test_group_default_helper) {
    ARB_ASSERT(strcmp(arb__group_or_default("g", "n", "s"), "g") == 0);
    ARB_ASSERT(strcmp(arb__group_or_default("", "n", "s"), "n") == 0);
    ARB_ASSERT(strcmp(arb__group_or_default(NULL, "n", "s"), "n") == 0);
    ARB_ASSERT(strcmp(arb__group_or_default(NULL, "", "s"), "s") == 0);
    ARB_ASSERT(strcmp(arb__group_or_default(NULL, NULL, "s"), "s") == 0);
    ARB_PASS();
}

ARB_TEST(test_consumer_body_group_explicit_wins) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "worker-1";
    cfg.group = "workers";
    ARB_ASSERT(arb__test_body_has_group(&cfg, "orders", "workers"));
    ARB_PASS();
}

ARB_TEST(test_consumer_body_group_falls_back_to_name) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "worker-1";
    ARB_ASSERT(arb__test_body_has_group(&cfg, "orders", "worker-1"));
    cfg.group = "";
    ARB_ASSERT(arb__test_body_has_group(&cfg, "orders", "worker-1"));
    ARB_PASS();
}

ARB_TEST(test_consumer_body_group_falls_back_to_stream) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "";
    ARB_ASSERT(arb__test_body_has_group(&cfg, "orders", "orders"));
    ARB_PASS();
}

ARB_TEST(test_consumer_body_group_never_empty) {
    arbitro_consumer_cfg_t cfg;
    uint8_t body[4096];
    char text[4097];
    size_t blen;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "";
    cfg.group = "";
    blen = arb__consumer_body(body, sizeof(body), 7, "orders", &cfg);
    ARB_ASSERT(blen > 0);
    memcpy(text, body, blen);
    text[blen] = '\0';
    ARB_ASSERT(strstr(text, "\"group\":[]") == NULL);
    ARB_PASS();
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* deliver_mode defaulting (zero-init means Queue, fanout is opt-in)           */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int arb__test_body_number(const arbitro_consumer_cfg_t *cfg,
                                 const char *stream, const char *key) {
    uint8_t body[4096];
    char text[4097];
    const char *p;
    size_t blen = arb__consumer_body(body, sizeof(body), 7, stream, cfg);
    if (blen == 0) return -1;
    memcpy(text, body, blen);
    text[blen] = '\0';
    p = strstr(text, key);
    if (!p) return -1;
    p += strlen(key);
    if (*p < '0' || *p > '9') return -1;
    return atoi(p);
}

static int arb__test_deliver_mode(const arbitro_consumer_cfg_t *cfg,
                                  const char *stream) {
    return arb__test_body_number(cfg, stream, "\"deliver_mode\":");
}

static int arb__test_window(int ack_policy, uint32_t max_inflight) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "worker-1";
    cfg.ack_policy = ack_policy;
    cfg.max_inflight = max_inflight;
    return arb__test_body_number(&cfg, "orders", "\"max_inflight\":");
}

/* 0 was no limit up to broker 0.8.0, so a broker may never see one with acks. */
ARB_TEST(test_consumer_body_always_has_a_window) {
    ARB_ASSERT_EQ(arb__test_window(ARBITRO_ACK_EXPLICIT, 0), 1000);
    ARB_ASSERT_EQ(arb__test_window(ARBITRO_ACK_EXPLICIT, 1), 1);
    ARB_ASSERT_EQ(arb__test_window(ARBITRO_ACK_EXPLICIT, 70000), 65535);
    ARB_ASSERT_EQ(arb__test_window(ARBITRO_ACK_NONE, 0), 0);
    ARB_PASS();
}

ARB_TEST(test_consumer_body_defaults_to_queue) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "worker-1";
    ARB_ASSERT_EQ(arb__test_deliver_mode(&cfg, "orders"), 1);
    ARB_PASS();
}

ARB_TEST(test_consumer_body_fanout_is_opt_in) {
    arbitro_consumer_cfg_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.name = "watcher-1";
    cfg.fanout = 1;
    ARB_ASSERT_EQ(arb__test_deliver_mode(&cfg, "orders"), 0);
    cfg.fanout = 42;
    ARB_ASSERT_EQ(arb__test_deliver_mode(&cfg, "orders"), 0);
    ARB_PASS();
}

ARB_TEST(test_service_worker_is_queue_reply_is_fanout) {
    arbitro_consumer_cfg_t worker;
    arbitro_consumer_cfg_t reply;

    arb__svc_worker_cfg(&worker, "_svc-a-worker_64x30000", "_svc-a-worker",
                        "_svc.a.m.>", 64);
    arb__svc_reply_cfg(&reply, "_svc-a-reply", "_svc.a._r.>");

    ARB_ASSERT_EQ(worker.fanout, 0);
    ARB_ASSERT_EQ(arb__test_deliver_mode(&worker, "_svc-a"), 1);
    ARB_ASSERT_EQ(worker.max_inflight, 64);

    /* In a queue a sibling would take the reply that this instance waits for. */
    ARB_ASSERT_EQ(reply.fanout, 1);
    ARB_ASSERT_EQ(arb__test_deliver_mode(&reply, "_svc-a"), 0);
    ARB_ASSERT_EQ(reply.max_inflight, 0);
    ARB_PASS();
}

static void arb__test_handler(arbitro_service_t *svc, int at, const char *method) {
    svc->handlers[at].method_len = strlen(method);
    memcpy(svc->handlers[at].method, method, svc->handlers[at].method_len + 1);
    svc->handlers[at].handler = (arbitro_svc_handler)1;
}

static const char *arb__test_who(const arbitro_service_t *svc, const char *method) {
    const arb_handler_t *h = arb__handler_of(svc, (const uint8_t *)method, strlen(method));
    return h ? h->method : "";
}

static uint64_t arb__test_number(const char *subject) {
    return arb__reply_number((const uint8_t *)subject, strlen(subject));
}

ARB_TEST(test_number_of_a_reply) {
    ARB_ASSERT_EQ(arb__test_number("_svc.a._r.00ff.12"), 12);
    ARB_ASSERT_EQ(arb__test_number("_svc.a._r.00ff.x12"), 0);
    ARB_ASSERT_EQ(arb__test_number("_svc.a._r.00ff.12x"), 0);
    ARB_ASSERT_EQ(arb__test_number("_svc.a._r.00ff."), 0);
    ARB_ASSERT_EQ(arb__test_number("12"), 0);
    ARB_ASSERT_EQ(arb__test_number(""), 0);
    ARB_PASS();
}

ARB_TEST(test_handler_of_a_method) {
    arbitro_service_t svc;
    memset(&svc, 0, sizeof(svc));
    arb__test_handler(&svc, 1, "get");
    arb__test_handler(&svc, 2, "get.old.first");
    arb__test_handler(&svc, 3, "get.old");
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get"), "get"), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get.new"), "get"), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get.old"), "get.old"), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get.old.last"), "get.old"), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get.old.first.x"), "get.old.first"), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "get_all"), ""), 0);
    ARB_ASSERT_EQ(strcmp(arb__test_who(&svc, "ge"), ""), 0);
    ARB_PASS();
}

/* A RepBatch entry declares subject_len, reply_len and data_len separately,
   and data_len spans all three sections. Nothing stops a peer from sending
   lengths that do not agree. These feed the dispatcher bodies that a hostile
   or buggy broker could send and require it to reject rather than compute a
   view outside the buffer — the failure that showed up as a SEGV in
   arb__replyto_decode once the integration tests were finally built. */

static void arb__test_never_called(arbitro_msg_t *msg, void *ud) {
    (void)msg;
    *(int *)ud = 1;
}

static void arb__test_add_sub(arbitro_client_t *c, uint32_t consumer_id,
                              arbitro_msg_cb cb, void *ud) {
    c->subs[0].active      = 1;
    c->subs[0].consumer_id = consumer_id;
    c->subs[0].cb          = cb;
    c->subs[0].ud          = ud;
}

static void arb__batch_entry(uint8_t *e, uint32_t consumer_id,
                             uint16_t subject_len, uint16_t reply_len,
                             uint32_t data_len) {
    arb__put_u32(e + 0, consumer_id);
    arb__put_u64(e + 4, 1);
    arb__put_u16(e + 12, subject_len);
    arb__put_u16(e + 14, reply_len);
    arb__put_u32(e + 16, data_len);
    arb__put_u32(e + 20, 0);
}

ARB_TEST(test_batch_rejects_lengths_exceeding_data_len) {
    uint8_t body[128];
    int called = 0;
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 7, arb__test_never_called, &called);

    memset(body, 0, sizeof(body));
    arb__put_u16(body, 1);
    /* subject 40 + reply 40 = 80 against data_len 16: the old code computed
       16 - 80 as unsigned and handed the callback a ~4 GB payload. */
    arb__batch_entry(body + 4, 7, 40, 40, 16);

    ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, 4 + 24 + 16),
                  ARBITRO_ERR_PROTOCOL);
    ARB_ASSERT_EQ(called, 0);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_batch_rejects_data_len_overflowing_u32) {
    uint8_t body[128];
    int called = 0;
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 7, arb__test_never_called, &called);

    memset(body, 0, sizeof(body));
    arb__put_u16(body, 1);
    /* 24 + 0xFFFFFFF8 wraps to 16 in 32-bit arithmetic, so the bounds check
       used to pass and `off` advanced into the middle of nothing. */
    arb__batch_entry(body + 4, 7, 0, 0, 0xFFFFFFF8u);

    ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, sizeof(body)),
                  ARBITRO_ERR_PROTOCOL);
    ARB_ASSERT_EQ(called, 0);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_batch_without_entries_is_no_error) {
    uint8_t body[4] = {0};
    int called = 0;
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 0, arb__test_never_called, &called);

    ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, sizeof(body)), ARBITRO_OK);
    ARB_ASSERT_EQ(called, 0);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_batch_accepts_well_formed_entry) {
    uint8_t body[128];
    int called = 0;
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 7, arb__test_never_called, &called);

    memset(body, 0, sizeof(body));
    arb__put_u16(body, 1);
    /* subject 4 + reply 0 + payload 8 = data_len 12 — the guard must not
       reject the shape it exists to protect. */
    arb__batch_entry(body + 4, 7, 4, 0, 12);

    ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, 4 + 24 + 12), ARBITRO_OK);
    ARB_ASSERT_EQ(called, 1);

    arb__test_free_client(c);
    ARB_PASS();
}

typedef struct {
    int count;
    char text[2][32];
} arb__seen_t;

static void arb__test_note(arbitro_msg_t *m, void *ud) {
    arb__seen_t *seen = (arb__seen_t *)ud;
    if (seen->count < 2)
        snprintf(seen->text[seen->count], sizeof(seen->text[0]), "%.*s|%.*s|%.*s",
                 (int)m->subject_len, (const char *)m->subject,
                 (int)m->reply_len, (const char *)m->reply_to,
                 (int)m->data_len, (const char *)m->data);
    seen->count++;
}

ARB_TEST(test_batch_hands_over_each_entry) {
    uint8_t body[4 + 26 + 29] = {0};
    arb__seen_t seen = {0};
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 7, arb__test_note, &seen);

    arb__put_u16(body, 2);
    arb__batch_entry(body + 4, 7, 1, 0, 2);
    memcpy(body + 28, "aX", 2);
    arb__batch_entry(body + 30, 7, 2, 1, 5);
    memcpy(body + 54, "bbrYY", 5);

    ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, sizeof(body)), ARBITRO_OK);
    ARB_ASSERT_EQ(seen.count, 2);
    ARB_ASSERT(strcmp(seen.text[0], "a||X") == 0);
    ARB_ASSERT(strcmp(seen.text[1], "bb|r|YY") == 0);

    arb__test_free_client(c);
    ARB_PASS();
}

ARB_TEST(test_batch_that_ends_too_early) {
    uint8_t body[4 + 24] = {0};
    int called = 0;
    uint32_t len;
    arbitro_client_t *c = arb__test_make_client();
    if (!c) { ARB_ASSERT(0); }
    arb__test_add_sub(c, 0, arb__test_never_called, &called);

    arb__put_u16(body, 1);
    for (len = 0; len < sizeof(body); len++)
        ARB_ASSERT_EQ(arb__dispatch_batch_body(c, body, len), ARBITRO_ERR_PROTOCOL);
    ARB_ASSERT_EQ(called, 0);

    arb__test_free_client(c);
    ARB_PASS();
}

int main(void) {
    fprintf(stdout, "arbitro-c unit tests\n");
    ARB_RUN_TESTS();
}
