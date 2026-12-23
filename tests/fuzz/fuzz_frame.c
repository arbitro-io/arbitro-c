/* libFuzzer: whatever a broker sends, the client may refuse it, but never reads
   or writes outside of its buffers.

     clang -std=c99 -O1 -g -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=all \
           -Iinclude -include src/arbitro.c tests/fuzz/fuzz_frame.c -o /tmp/fuzz_frame
     setarch -R /tmp/fuzz_frame -max_total_time=60 -max_len=4096 -malloc_limit_mb=600

   The input is `[how u8][piece u8]` and then records `[kind u8][seq u8][len u16][body]`:
   a frame of one of the kinds below, or the bytes as they are. */

#define FUZZ_HOLDS 1
#define FUZZ_ACKS  2
#define FUZZ_NACKS 4
#define FUZZ_FAILS 8

static const uint16_t fuzz_actions[] = {
    ARB_ACT_REP_BATCH, ARB_ACT_FANOUT_BATCH, ARB_ACT_DELIVER, ARB_ACT_REP_OK,
    ARB_ACT_REP_ERROR, ARB_ACT_REP_SUBSCRIBE_BATCH, ARB_ACT_LIST_STREAMS,
    ARB_ACT_LIST_CONSUMERS, ARB_ACT_CRON_FIRE, ARB_ACT_PING, ARB_ACT_PONG
};
#define FUZZ_ACTIONS (sizeof(fuzz_actions) / sizeof(fuzz_actions[0]))

typedef struct {
    arbitro_client_t        *c;
    int                      how;
    arbitro_service_t        svc;
    arb_list_t               streams, consumers;
    arb_sub_batch_t          batch;
    arbitro_stream_info_t    stream_room[8];
    arbitro_consumer_info_t  consumer_room[8];
    arbitro_sub_result_t     results[4];
    uint8_t                  reply[16];
} fuzz_t;

static volatile uint32_t fuzz_sink;

static void fuzz_look(const uint8_t *p, size_t n) {
    uint32_t sum = 0;
    size_t i;
    for (i = 0; i < n; i++) sum += p[i];
    fuzz_sink += sum;
}

static void fuzz_msg(arbitro_msg_t *m, void *ud) {
    int how = ((const fuzz_t *)ud)->how;
    fuzz_look(m->subject, m->subject_len);
    fuzz_look(m->reply_to, m->reply_len);
    fuzz_look(m->data, m->data_len);
    if (m->reply_len > 0) (void)arbitro_msg_reply(m, m->data, m->data_len);
    if (how & FUZZ_ACKS) (void)arbitro_msg_ack(m);
    if (how & FUZZ_NACKS) (void)arbitro_msg_nack(m);
}

static int fuzz_call(const arbitro_request_t *req, uint8_t *out, uint32_t cap,
                     uint32_t *out_len, void *ud) {
    fuzz_look(req->payload, req->payload_len);
    if (((const fuzz_t *)ud)->how & FUZZ_FAILS) return ARBITRO_ERR_STATE;
    memset(out, 1, cap);
    *out_len = cap;
    return ARBITRO_OK;
}

static int fuzz_cron(const arbitro_cron_fire_t *fire, void *ud) {
    (void)ud;
    fuzz_look(fire->name, fire->name_len);
    return 0;
}

static void fuzz_sub(fuzz_t *f, int i, arbitro_msg_cb cb, void *ud) {
    arb_sub_t *s = &f->c->subs[i];
    s->active = 1;
    s->consumer_id = (uint32_t)i;
    s->sub_id = (uint32_t)i;
    s->fanout = i & 1;
    s->cb = cb;
    s->ud = ud;
}

static void fuzz_wait(fuzz_t *f, void (*take)(void *, const uint8_t *, uint32_t), void *ctx) {
    arb_pending_t *p = arb__pending_alloc(f->c);
    p->take = take;
    p->ctx = ctx;
}

static void fuzz_open(fuzz_t *f) {
    arbitro_client_t *c = f->c;
    f->svc.client = c;
    memcpy(f->svc.name, "s", 2);
    memcpy(f->svc.handlers[0].method, "get", 4);
    f->svc.handlers[0].method_len = 3;
    f->svc.handlers[0].handler = fuzz_call;
    f->svc.handlers[0].userdata = f;
    fuzz_sub(f, 0, fuzz_msg, f);
    fuzz_sub(f, 1, fuzz_msg, f);
    fuzz_sub(f, 2, arb__svc_on_call, &f->svc);
    fuzz_sub(f, 3, arb__svc_on_reply, &f->svc);
    c->crons[0].active = 1;
    memcpy(c->crons[0].name, "tick", 5);
    c->crons[0].name_len = 4;
    c->crons[0].cb = fuzz_cron;
    c->waiters[0].svc = &f->svc;
    c->waiters[0].corr_id = 1;
    c->waiters[0].out = f->reply;
    c->waiters[0].cap = sizeof(f->reply);
    c->waiters[0].in_use = 1;
    f->streams.streams = f->stream_room;
    f->consumers.consumers = f->consumer_room;
    f->streams.limit = f->consumers.limit = 8;
    f->batch.results = f->results;
    f->batch.count = 4;
    fuzz_wait(f, NULL, NULL);
    fuzz_wait(f, arb__take_streams, &f->streams);
    fuzz_wait(f, arb__take_consumers, &f->consumers);
    fuzz_wait(f, arb__take_sub_batch, &f->batch);
}

/* Hands `n` bytes over in pieces, as a socket does. Below 0: the client has given up. */
static int fuzz_receive(fuzz_t *f, const uint8_t *data, size_t n, size_t piece) {
    arbitro_client_t *c = f->c;
    int rc = 0;
    while (n > 0) {
        size_t now = n < piece ? n : piece;
        if (arb__rd_room(c) != ARBITRO_OK) return -1;
        if (now > c->rd_cap - c->rd_len) now = c->rd_cap - c->rd_len;
        memcpy(c->rd_buf + c->rd_len, data, now);
        c->rd_len += now;
        data += now;
        n -= now;
        while ((rc = arb__step(c, !(f->how & FUZZ_HOLDS))) > 0) {}
        if (rc < 0) return rc;
        /* A page is asked for once: the next one starts at the front. */
        f->streams.count = f->consumers.count = 0;
    }
    return 0;
}

static size_t fuzz_header(uint8_t *h, uint8_t kind, uint8_t seq, size_t len) {
    uint16_t action;
    if (kind >= FUZZ_ACTIONS) return 0;
    action = fuzz_actions[kind];
    memset(h, 0, ARB_HDR_LEN);
    arb__put_u16(h, action);
    if (action == ARB_ACT_REP_BATCH || action == ARB_ACT_FANOUT_BATCH) {
        arb__put_u32(h + 8, (uint32_t)len);
    } else {
        arb__put_u32(h + 4, (uint32_t)len);
        arb__put_u64(h + 8, seq);
    }
    return ARB_HDR_LEN;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    static fuzz_t f;
    size_t piece;
    int rc = 0;
    if (size < 2) return 0;
    memset(&f, 0, sizeof(f));
    f.how = data[0];
    piece = 1 + (size_t)data[1] * 8;
    data += 2;
    size -= 2;
    f.c = arb__new(ARB_MIN_BUF);
    if (!f.c) return 0;
    fuzz_open(&f);
    while (size >= 4 && rc >= 0) {
        uint8_t h[ARB_HDR_LEN];
        size_t len = arb__get_u16(data + 2), hlen;
        if (len > size - 4) len = size - 4;
        hlen = fuzz_header(h, data[0], data[1], len);
        rc = fuzz_receive(&f, h, hlen, piece);
        if (rc >= 0) rc = fuzz_receive(&f, data + 4, len, piece);
        data += 4 + len;
        size -= 4 + len;
    }
    while (rc >= 0 && (rc = arb__step(f.c, 1)) > 0) {}
    arb__free(f.c);
    return 0;
}
