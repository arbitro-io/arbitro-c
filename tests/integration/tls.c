/* The connection under TLS. Only in a build with ARBITRO_TLS; no real broker is needed. */

#include "fake_broker.h"

#ifndef ARBITRO_TLS

int main(void) {
    printf("tls: not built with ARBITRO_TLS, nothing to test\n");
    return 77;
}

#else

#include <fcntl.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>

/* ── a relay that ends the TLS in front of the fake broker ────────────── */

typedef struct {
    fake_broker_t  front;
    fake_broker_t *broker;
} relay_t;

typedef struct { uint8_t data[4096]; int off, len; } pipe_t;

static SSL_CTX *self_signed(void) {
    SSL_CTX *ctx = SSL_CTX_new(TLS_server_method());
    EVP_PKEY *key = NULL;
    EVP_PKEY_CTX *gen = EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, NULL);
    X509 *cert = X509_new();
    EVP_PKEY_keygen_init(gen);
    EVP_PKEY_CTX_set_rsa_keygen_bits(gen, 2048);
    if (EVP_PKEY_keygen(gen, &key) != 1) exit(1);
    ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
    X509_gmtime_adj(X509_getm_notBefore(cert), 0);
    X509_gmtime_adj(X509_getm_notAfter(cert), 3600);
    X509_set_pubkey(cert, key);
    X509_NAME_add_entry_by_txt(X509_get_subject_name(cert), "CN", MBSTRING_ASC,
                               (const unsigned char *)"localhost", -1, -1, 0);
    X509_set_issuer_name(cert, X509_get_subject_name(cert));
    if (!X509_sign(cert, key, EVP_sha256()) || SSL_CTX_use_certificate(ctx, cert) != 1 ||
        SSL_CTX_use_PrivateKey(ctx, key) != 1)
        exit(1);
    SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    X509_free(cert);
    EVP_PKEY_free(key);
    EVP_PKEY_CTX_free(gen);
    return ctx;
}

/* 1: go on. 0: that side is done. */
static int to_broker(SSL *ssl, int fd, pipe_t *p) {
    if (p->len == 0) {
        int n = SSL_read(ssl, p->data, sizeof(p->data));
        if (n <= 0) return SSL_get_error(ssl, n) == SSL_ERROR_WANT_READ;
        p->off = 0;
        p->len = n;
    }
    {
        ssize_t n = send(fd, p->data + p->off, (size_t)p->len, MSG_NOSIGNAL);
        if (n < 0) return errno == EAGAIN;
        p->off += (int)n;
        p->len -= (int)n;
    }
    return 1;
}

static int to_client(SSL *ssl, int fd, pipe_t *p) {
    int n;
    if (p->len == 0) {
        ssize_t got = recv(fd, p->data, sizeof(p->data), 0);
        if (got == 0) return 0;
        if (got < 0) return errno == EAGAIN;
        p->off = 0;
        p->len = (int)got;
    }
    n = SSL_write(ssl, p->data + p->off, p->len);
    if (n <= 0) return SSL_get_error(ssl, n) == SSL_ERROR_WANT_WRITE;
    p->off += n;
    p->len -= n;
    return 1;
}

static void relay(SSL *ssl, int client, int broker) {
    pipe_t up = {{0}, 0, 0}, down = {{0}, 0, 0};
    int open = 1;
    fcntl(client, F_SETFL, O_NONBLOCK);
    fcntl(broker, F_SETFL, O_NONBLOCK);
    for (;;) {
        struct pollfd p[2];
        p[0].fd = client;
        p[0].events = (short)((up.len == 0 && open ? POLLIN : 0) | (down.len ? POLLOUT : 0));
        p[1].fd = broker;
        p[1].events = (short)((down.len == 0 ? POLLIN : 0) | (up.len ? POLLOUT : 0));
        if (!SSL_pending(ssl)) poll(p, 2, 1000);
        if (open && !to_broker(ssl, broker, &up)) {
            shutdown(broker, SHUT_WR);
            open = 0;
        }
        if (!to_client(ssl, broker, &down)) return;
    }
}

static void relay_script(fake_broker_t *front) {
    relay_t *r = (relay_t *)front->arg;
    SSL_CTX *ctx = self_signed();
    SSL *ssl = SSL_new(ctx);
    struct sockaddr_in a;
    int client = accept(front->listener, NULL, NULL), small = 4096;
    int broker = socket(AF_INET, SOCK_STREAM, 0);
    /* Little room on the way: the client has to wait in the middle of a record. */
    setsockopt(client, SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
    setsockopt(broker, SOL_SOCKET, SO_SNDBUF, &small, sizeof(small));
    SSL_set_fd(ssl, client);
    if (SSL_accept(ssl) == 1) {
        memset(&a, 0, sizeof(a));
        a.sin_family = AF_INET;
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        a.sin_port = htons(r->broker->port);
        if (connect(broker, (struct sockaddr *)&a, sizeof(a)) == 0) relay(ssl, client, broker);
    }
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    close(client);
    close(broker);
}

static arbitro_opts_t with_tls(void) {
    arbitro_opts_t o;
    arbitro_opts_init(&o);
    o.tls_enabled = 1;
    o.tls_verify = 0;
    o.tls_server_name = "localhost";
    return o;
}

/* ── tests ────────────────────────────────────────────────────────────── */

static void nothing(fake_broker_t *b) { fb_wait_gate(b); }

static int silent_peer(void) {
    fake_broker_t b;
    arbitro_opts_t o = with_tls();
    arbitro_client_t *c = NULL;
    uint64_t t0 = fb_now();
    int rc;
    o.connect_timeout_ms = 300;
    fb_start(&b, nothing, NULL);
    rc = arbitro_client_connect("127.0.0.1", b.port, &o, &c);
    CHECK(rc == ARBITRO_ERR_TIMEOUT, "connect: %s", arbitro_err_str(rc));
    CHECK(fb_now() - t0 < 1500, "after %d ms", (int)(fb_now() - t0));
    fb_open_gate(&b);
    fb_stop(&b);
    return 1;
}

static int unknown_certificate(void) {
    relay_t r;
    arbitro_opts_t o = with_tls();
    arbitro_client_t *c = NULL;
    int rc;
    o.tls_verify = 1;
    fb_start(&r.front, relay_script, &r);
    rc = arbitro_client_connect("127.0.0.1", r.front.port, &o, &c);
    fb_stop(&r.front);
    CHECK(rc == ARBITRO_ERR_HANDSHAKE, "connect: %s", arbitro_err_str(rc));
    return 1;
}

#define MANY 100000

typedef struct { uint64_t acks, sum, publishes; } got_t;

/* Sends all messages, and only then begins to read. */
static void deliver_many(fake_broker_t *b) {
    got_t *g = (got_t *)b->arg;
    fb_frame_t f = {0};
    int fd = fb_accept(b), i, small = 4096;
    uint32_t sub = fb_take_subscribe(fd, &f, 0);
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
    /* Few at a time: the acks of the next ones find the record that waits. */
    for (i = 0; i < MANY; i += 10) fb_deliver_numbered(fd, sub, 1 + (uint64_t)i, 10);
    fb_sleep(200);
    while (fb_next(fd, &f) == 0) {
        uint32_t k, n;
        if (f.action == FB_PUBLISH) g->publishes++;
        if (f.action != FB_BATCH_ACK) continue;
        n = (uint32_t)fb_get(f.body + 4, 4);
        g->acks += n;
        for (k = 0; k < n; k++) g->sum += fb_get(f.body + 8 + k * 16, 8);
    }
    free(f.body);
    close(fd);
}

static void on_msg(arbitro_msg_t *m, void *ud) {
    int *failed = (int *)ud;
    if (arbitro_msg_ack(m) != ARBITRO_OK) failed[1]++;
    if (m->seq % 100 == 0 &&
        arbitro_publish(m->client, 1, (const uint8_t *)"a", 1, m->data, m->data_len) != 0)
        failed[1]++;
    failed[0]++;
}

static int burst(void) {
    fake_broker_t b;
    relay_t r;
    arbitro_opts_t o = with_tls();
    arbitro_client_t *c = NULL;
    uint64_t end = fb_now() + 15000;
    int n[2] = {0, 0}, rc;
    got_t g = {0, 0, 0};
    o.send_buf_size = 4096;
    fb_start(&b, deliver_many, &g);
    r.broker = &b;
    fb_start(&r.front, relay_script, &r);
    rc = arbitro_client_connect("127.0.0.1", r.front.port, &o, &c);
    CHECK(rc == ARBITRO_OK, "connect: %s", arbitro_err_str(rc));
    CHECK(arbitro_subscribe(c, 1, 7, on_msg, n) == 0, "subscribe");
    while (n[0] < MANY && fb_now() < end) {
        rc = arbitro_client_poll(c, 20);
        CHECK(rc == ARBITRO_OK || rc == ARBITRO_ERR_TIMEOUT, "poll after %d: %s", n[0],
              arbitro_err_str(rc));
    }
    CHECK(n[0] == MANY && n[1] == 0, "%d messages, %d calls failed", n[0], n[1]);
    rc = arbitro_client_flush(c);
    CHECK(rc == ARBITRO_OK, "flush: %s", arbitro_err_str(rc));
    rc = arbitro_client_close(c);
    CHECK(rc == ARBITRO_OK, "close: %s", arbitro_err_str(rc));
    fb_stop(&b);
    fb_stop(&r.front);
    CHECK(g.acks == MANY && g.publishes == MANY / 100, "%llu acks, %llu publishes",
          (unsigned long long)g.acks, (unsigned long long)g.publishes);
    CHECK(g.sum == (uint64_t)MANY * (MANY + 1) / 2, "not each one once");
    return 1;
}

int main(void) {
    printf("=== tls ===\n");
    fb_run("connect ends when the peer accepts and says nothing", 5, silent_peer);
    fb_run("a certificate nobody vouches for is refused", 10, unknown_certificate);
    fb_run("100,000 messages, acks and publishes among them", 20, burst);
    return fb_summary();
}

#endif
