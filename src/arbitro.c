#ifndef _WIN32
#  ifndef _POSIX_C_SOURCE
#    define _POSIX_C_SOURCE 200112L
#  endif
#endif

#include "arbitro/arbitro.h"

#include <limits.h>
#include <string.h>
#include <stdlib.h>
#include <stdio.h>
#include <time.h>

#ifdef _WIN32
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #ifdef _MSC_VER
    #pragma comment(lib, "ws2_32.lib")
  #endif
  typedef SOCKET arb_sock_t;
  typedef WSAPOLLFD arb_pollfd_t;
  #define ARB_SOCK_INVALID INVALID_SOCKET
  #define ARB__POLL(p, ms) WSAPoll((p), 1, (ms))
  #define ARB__WOULDBLOCK() (WSAGetLastError() == WSAEWOULDBLOCK)
  #define ARB__CONNECTING() (WSAGetLastError() == WSAEWOULDBLOCK)
  #define ARB__INTR()       (WSAGetLastError() == WSAEINTR)
#else
  #include <sys/types.h>
  #include <sys/socket.h>
  #include <netinet/in.h>
  #include <netinet/tcp.h>
  #include <netdb.h>
  #include <unistd.h>
  #include <fcntl.h>
  #include <errno.h>
  #include <poll.h>
  typedef int arb_sock_t;
  typedef struct pollfd arb_pollfd_t;
  #define ARB_SOCK_INVALID -1
  #define ARB__POLL(p, ms) poll((p), 1, (ms))
  #define ARB__WOULDBLOCK() (errno == EAGAIN || errno == EWOULDBLOCK)
  #define ARB__CONNECTING() (errno == EINPROGRESS || errno == EINTR)
  #define ARB__INTR()       (errno == EINTR)
  /* A write to a closed peer must not raise SIGPIPE; where this flag is missing, SO_NOSIGPIPE does it. */
  #ifndef MSG_NOSIGNAL
    #define MSG_NOSIGNAL 0
  #endif
#endif

#if defined(__GNUC__) || defined(__clang__)
  #define ARB__UNUSED __attribute__((unused))
  #define ARB__LOAD(p)     __atomic_load_n((p), __ATOMIC_ACQUIRE)
  #define ARB__STORE(p, v) __atomic_store_n((p), (v), __ATOMIC_RELEASE)
#else
  #define ARB__UNUSED
  #define ARB__LOAD(p)     (*(volatile const int *)(p))
  #define ARB__STORE(p, v) (*(volatile int *)(p) = (v))
#endif

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Wire constants                                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define ARB_MAGIC           0x32425241u
#define ARB_PROTO_VERSION   2
#define ARB_HDR_LEN         16
#define ARB_MAX_BODY        (256u << 20)
/* The broker refuses a longer one with a disconnect that does not say why. */
#define ARB_MAX_AUTH_TOKEN  4096

#define ARB_ACT_HELLO           0x0001
#define ARB_ACT_AUTH            0x0002
#define ARB_ACT_PING            0x0601
#define ARB_ACT_PONG            0x0602
#define ARB_ACT_DISCONNECT      0x0605
#define ARB_ACT_PUBLISH             0x0101
#define ARB_ACT_PUBLISH_BATCH       0x0103
#define ARB_ACT_PUBLISH_WITH_REPLY  0x0104
#define ARB_ACT_PUBLISH_DELAYED     0x0801
#define ARB_ACT_DELIVER         0x0200
#define ARB_ACT_ACK             0x0201
#define ARB_ACT_NACK            0x0202
#define ARB_ACT_REP_OK          0x0203
#define ARB_ACT_REP_ERROR       0x0204
#define ARB_ACT_REP_BATCH       0x0205
#define ARB_ACT_BATCH_ACK       0x0206
#define ARB_ACT_FANOUT_BATCH    0x0207
#define ARB_ACT_BATCH_NACK      0x020A

#define ARB_ACT_SUBSCRIBE       0x0301
#define ARB_ACT_UNSUBSCRIBE     0x0302
#define ARB_ACT_SUBSCRIBE_BATCH     0x0303
#define ARB_ACT_REP_SUBSCRIBE_BATCH 0x0304
#define ARB_ACT_CREATE_STREAM   0x0401
#define ARB_ACT_DELETE_STREAM   0x0402
#define ARB_ACT_STREAM_INFO     0x0403
#define ARB_ACT_LIST_STREAMS    0x0404
#define ARB_ACT_PURGE_STREAM    0x0405
#define ARB_ACT_DRAIN_SUBJECT   0x0406
#define ARB_ACT_DELETE_MESSAGE   0x0407
#define ARB_ACT_CREATE_CONSUMER 0x0501
#define ARB_ACT_DELETE_CONSUMER 0x0502
#define ARB_ACT_CONSUMER_INFO   0x0503
#define ARB_ACT_LIST_CONSUMERS  0x0504
#define ARB_ACT_CONSUMER_STATS  0x0505
#define ARB_ACT_PAUSE_CONSUMER  0x0506
#define ARB_ACT_RESUME_CONSUMER 0x0507

#define ARB_ACT_CREATE_CRON     0x0701
#define ARB_ACT_DELETE_CRON     0x0702
#define ARB_ACT_LIST_CRONS      0x0703
#define ARB_ACT_CRON_FIRE       0x0704
#define ARB_ACT_CRON_ACK        0x0705

#define ARB_FLAG_ACK_REQ        0x01
#define ARB_ENTRY_HAS_HEADERS   0x10
/* In the reply to a subscribe: every subscription of the consumer gets its copy. */
#define ARB_REP_FANOUT          (1ULL << 63)

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Little-endian codec helpers                                                */
/* ═══════════════════════════════════════════════════════════════════════════ */

ARB__UNUSED static inline void arb__put_u16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v);
    p[1] = (uint8_t)(v >> 8);
}

ARB__UNUSED static inline void arb__put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v);
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

ARB__UNUSED static inline void arb__put_u64(uint8_t *p, uint64_t v) {
    p[0] = (uint8_t)(v);
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
    p[4] = (uint8_t)(v >> 32);
    p[5] = (uint8_t)(v >> 40);
    p[6] = (uint8_t)(v >> 48);
    p[7] = (uint8_t)(v >> 56);
}

ARB__UNUSED static inline uint16_t arb__get_u16(const uint8_t *p) {
    return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}

ARB__UNUSED static inline uint32_t arb__get_u32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

ARB__UNUSED static inline uint64_t arb__get_u64(const uint8_t *p) {
    return (uint64_t)p[0] | ((uint64_t)p[1] << 8) |
           ((uint64_t)p[2] << 16) | ((uint64_t)p[3] << 24) |
           ((uint64_t)p[4] << 32) | ((uint64_t)p[5] << 40) |
           ((uint64_t)p[6] << 48) | ((uint64_t)p[7] << 56);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Time and chance                                                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint64_t arb__now_ns(void) {
#ifdef _WIN32
    return (uint64_t)GetTickCount64() * 1000000ULL;
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
#endif
}

static uint64_t arb__now_ms(void) {
    return arb__now_ns() / 1000000ULL;
}

static uint64_t arb__left(uint64_t until) {
    uint64_t now = arb__now_ms();
    return now < until ? until - now : 0;
}

static void arb__sleep(uint64_t ms) {
#ifdef _WIN32
    Sleep((DWORD)ms);
#else
    struct timespec ts;
    ts.tv_sec = (time_t)(ms / 1000);
    ts.tv_nsec = (long)(ms % 1000) * 1000000L;
    nanosleep(&ts, NULL);
#endif
}

static uint64_t arb__mix(uint64_t x) {
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

/* Different in every process and for every client. */
static uint64_t arb__seed(const void *salt) {
    uint64_t seed = 0;
#ifdef _WIN32
    LARGE_INTEGER ticks;
    FILETIME ft;
    QueryPerformanceCounter(&ticks);
    GetSystemTimeAsFileTime(&ft);
    seed = arb__mix((uint64_t)ticks.QuadPart)
         ^ arb__mix(((uint64_t)ft.dwHighDateTime << 32) | ft.dwLowDateTime)
         ^ arb__mix((uint64_t)GetCurrentProcessId());
#else
    struct timespec ts;
    int fd = open("/dev/urandom", O_RDONLY);
    if (fd >= 0) {
        if (read(fd, &seed, sizeof(seed)) != (ssize_t)sizeof(seed)) seed = 0;
        close(fd);
    }
    clock_gettime(CLOCK_REALTIME, &ts);
    seed ^= arb__mix((uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec)
          ^ arb__mix((uint64_t)getpid());
#endif
    return seed ^ arb__mix((uint64_t)(uintptr_t)salt);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Error strings                                                              */
/* ═══════════════════════════════════════════════════════════════════════════ */

const char *arbitro_err_str(int code) {
    switch (code) {
    case ARBITRO_OK:            return "ok";
    case ARBITRO_ERR_SOCKET:    return "socket error";
    case ARBITRO_ERR_CONNECT:   return "connection failed";
    case ARBITRO_ERR_HANDSHAKE: return "handshake failed";
    case ARBITRO_ERR_CLOSED:    return "connection closed";
    case ARBITRO_ERR_TIMEOUT:   return "timeout";
    case ARBITRO_ERR_PROTOCOL:  return "protocol error";
    case ARBITRO_ERR_TOOLARGE:  return "frame too large";
    case ARBITRO_ERR_NOMEM:     return "out of memory";
    case ARBITRO_ERR_BROKER:    return "broker error";
    case ARBITRO_ERR_ARG:       return "invalid argument";
    case ARBITRO_ERR_NOTFOUND:  return "not found";
    case ARBITRO_ERR_STATE:     return "invalid state";
    case ARBITRO_ERR_POOL:      return "too many requests at once";
    case ARBITRO_ERR_AUTH:      return "authentication rejected by broker";
    case ARBITRO_ERR_WOULDBLOCK: return "send buffer full, retry";
    default:                    return "unknown error";
    }
}

const char *arbitro_errcode_str(uint16_t errcode) {
    switch (errcode) {
    case ARBITRO_ERRCODE_UNKNOWN_ACTION:          return "unknown action";
    case ARBITRO_ERRCODE_BUFFER_TOO_SHORT:        return "frame too short";
    case ARBITRO_ERRCODE_INVALID_LENGTH:          return "invalid length";
    case ARBITRO_ERRCODE_INVALID_ENTRY_COUNT:     return "invalid entry count";
    case ARBITRO_ERRCODE_AUTH_REQUIRED:           return "authentication required";
    case ARBITRO_ERRCODE_AUTH_FAILED:             return "authentication failed";
    case ARBITRO_ERRCODE_PERMISSION_DENIED:       return "permission denied";
    case ARBITRO_ERRCODE_STREAM_NOT_FOUND:        return "stream not found";
    case ARBITRO_ERRCODE_STREAM_ALREADY_EXISTS:   return "another stream has this id";
    case ARBITRO_ERRCODE_STREAM_FULL:             return "stream full";
    case ARBITRO_ERRCODE_IDEMPOTENCY_DUPLICATE:   return "message id seen before";
    case ARBITRO_ERRCODE_INVALID_STREAM_FILTER:   return "invalid stream filter";
    case ARBITRO_ERRCODE_STREAM_FILTER_CONFLICT:  return "stream filter overlaps with another stream";
    case ARBITRO_ERRCODE_CONSUMER_NOT_FOUND:      return "consumer not found";
    case ARBITRO_ERRCODE_CONSUMER_ALREADY_EXISTS: return "no room for another consumer";
    case ARBITRO_ERRCODE_INVALID_CONSUMER_CONFIG: return "invalid consumer configuration";
    case ARBITRO_ERRCODE_INVALID_CONSUMER_FILTER: return "invalid consumer filter";
    case ARBITRO_ERRCODE_INVALID_SUBSCRIPTION_FILTER: return "invalid subscription filter";
    case ARBITRO_ERRCODE_SERVER_SHUTTING_DOWN:    return "server shutting down";
    case ARBITRO_ERRCODE_INTERNAL_ERROR:          return "internal error";
    case ARBITRO_ERRCODE_UNIMPLEMENTED:           return "not implemented";
    case ARBITRO_ERRCODE_INVALID_SCHEDULE:        return "invalid schedule";
    default:                                      return "unknown error code";
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Options                                                                    */
/* ═══════════════════════════════════════════════════════════════════════════ */

void arbitro_opts_init(arbitro_opts_t *opts) {
    if (!opts) return;
    memset(opts, 0, sizeof(*opts));
    opts->connect_timeout_ms    = 5000;
    opts->request_timeout_ms    = 5000;
    opts->frame_buf_size        = ARBITRO_DEFAULT_FRAME_BUF;
    opts->reconnect_delay_ms    = 500;
    opts->keepalive_interval_ms = 30000;
    opts->keepalive_timeout_ms  = 60000;
    opts->tls_verify            = 1;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Sockets: never blocking, every wait has an end                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define ARB_READ  1
#define ARB_WRITE 2

/* Until the socket is ready, `ms` are over, or for a signal. Returns 0 when the connection is gone. */
static int arb__net_wait(arb_sock_t s, int what, uint64_t ms) {
    arb_pollfd_t p;
    p.fd = s;
    p.events = (short)(((what & ARB_READ) ? POLLIN : 0) | ((what & ARB_WRITE) ? POLLOUT : 0));
    p.revents = 0;
    return ARB__POLL(&p, ms > INT_MAX ? INT_MAX : (int)ms) <= 0 ||
           !(p.revents & (POLLERR | POLLHUP));
}

static void arb__net_close(arb_sock_t s) {
    if (s == ARB_SOCK_INVALID) return;
#ifdef _WIN32
    closesocket(s);
#else
    close(s);
#endif
}

static int arb__net_nonblock(arb_sock_t s) {
#ifdef _WIN32
    unsigned long on = 1;
    return ioctlsocket(s, FIONBIO, &on) == 0 ? ARBITRO_OK : ARBITRO_ERR_SOCKET;
#else
    int flags = fcntl(s, F_GETFL, 0);
    return flags >= 0 && fcntl(s, F_SETFL, flags | O_NONBLOCK) == 0
         ? ARBITRO_OK : ARBITRO_ERR_SOCKET;
#endif
}

/* How a connect that is under way ends. */
static int arb__net_connected(arb_sock_t s, uint64_t until) {
    int err = 0;
    socklen_t len = sizeof(err);
#ifdef _WIN32
    /* Older WSAPoll never tells that a connect failed. */
    fd_set done, failed;
    struct timeval tv;
    uint64_t ms = arb__left(until);
    FD_ZERO(&done);
    FD_ZERO(&failed);
    FD_SET(s, &done);
    FD_SET(s, &failed);
    tv.tv_sec  = (long)(ms / 1000);
    tv.tv_usec = (long)(ms % 1000) * 1000;
    if (select(0, NULL, &done, &failed, &tv) <= 0 || FD_ISSET(s, &failed))
        return ARBITRO_ERR_CONNECT;
#else
    int rc;
    do {
        arb_pollfd_t p;
        uint64_t ms = arb__left(until);
        p.fd = s;
        p.events = POLLOUT;
        p.revents = 0;
        rc = ARB__POLL(&p, ms > INT_MAX ? INT_MAX : (int)ms);
    } while (rc < 0 && ARB__INTR());
    if (rc <= 0) return ARBITRO_ERR_CONNECT;
#endif
    if (getsockopt(s, SOL_SOCKET, SO_ERROR, (char *)&err, &len) != 0 || err != 0)
        return ARBITRO_ERR_CONNECT;
    return ARBITRO_OK;
}

static int arb__net_dial(const struct addrinfo *a, uint64_t until, arb_sock_t *out) {
    arb_sock_t s = socket(a->ai_family, a->ai_socktype, a->ai_protocol);
    int rc;
    if (s == ARB_SOCK_INVALID) return ARBITRO_ERR_CONNECT;
    rc = arb__net_nonblock(s);
    if (rc == ARBITRO_OK && connect(s, a->ai_addr, (socklen_t)a->ai_addrlen) != 0)
        rc = ARB__CONNECTING() ? arb__net_connected(s, until) : ARBITRO_ERR_CONNECT;
    if (rc != ARBITRO_OK) {
        arb__net_close(s);
        return ARBITRO_ERR_CONNECT;
    }
    *out = s;
    return ARBITRO_OK;
}

static int arb__net_connect(const char *host, uint16_t port, uint64_t until,
                            uint32_t send_buf_size, arb_sock_t *out) {
    struct addrinfo hints, *all, *a;
    char port_str[8];
    int one = 1, sbuf = (int)send_buf_size, rc = ARBITRO_ERR_CONNECT;

    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)port);
    if (getaddrinfo(host, port_str, &hints, &all) != 0) return ARBITRO_ERR_CONNECT;
    for (a = all; a && rc != ARBITRO_OK; a = a->ai_next)
        rc = arb__net_dial(a, until, out);
    freeaddrinfo(all);
    if (rc != ARBITRO_OK) return rc;

    setsockopt(*out, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof(one));
#ifdef SO_NOSIGPIPE
    setsockopt(*out, SOL_SOCKET, SO_NOSIGPIPE, (const char *)&one, sizeof(one));
#endif
    if (send_buf_size > 0)
        setsockopt(*out, SOL_SOCKET, SO_SNDBUF, (const char *)&sbuf, sizeof(sbuf));
    return ARBITRO_OK;
}

static int arb__io_len(size_t len) {
    return len > INT_MAX ? INT_MAX : (int)len;
}

/* What fits now; `*n` is 0 when nothing does. */
static int arb__net_send(arb_sock_t s, const uint8_t *buf, size_t len, size_t *n) {
    *n = 0;
    for (;;) {
#ifdef _WIN32
        int sent = send(s, (const char *)buf, arb__io_len(len), 0);
#else
        ssize_t sent = send(s, buf, (size_t)arb__io_len(len), MSG_NOSIGNAL);
#endif
        if (sent >= 0) { *n = (size_t)sent; return ARBITRO_OK; }
        if (ARB__INTR()) continue;
        return ARB__WOULDBLOCK() ? ARBITRO_OK : ARBITRO_ERR_SOCKET;
    }
}

/* What is there now; `*n` is 0 when nothing is. */
static int arb__net_recv(arb_sock_t s, uint8_t *buf, size_t cap, size_t *n) {
    *n = 0;
    for (;;) {
#ifdef _WIN32
        int got = recv(s, (char *)buf, arb__io_len(cap), 0);
#else
        ssize_t got = recv(s, buf, (size_t)arb__io_len(cap), 0);
#endif
        if (got > 0) { *n = (size_t)got; return ARBITRO_OK; }
        if (got == 0) return ARBITRO_ERR_CLOSED;
        if (ARB__INTR()) continue;
        return ARB__WOULDBLOCK() ? ARBITRO_OK : ARBITRO_ERR_SOCKET;
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Client struct + subscription table                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define ARB_MAX_SUBS      64
#define ARB_MAX_PENDING   128
#define ARB_MAX_STREAMS   16
#define ARB_MAX_WAITERS   32
#define ARB_MAX_CRONS     32

#define ARB_MIN_BUF       4096
/* A buffer that grew over this is given back once it is empty. */
#define ARB_KEEP_BUF      ((size_t)4 << 20)
/* What waits to be sent: a publish waits for room below frame_buf_size, an ack only here. */
#define ARB_MAX_OUT       ((size_t)16 << 20)
/* The default of max_buffered_bytes. */
#define ARB_MAX_HELD      ((size_t)64 << 20)
/* The largest publish that waits for its reply, whatever frame_buf_size is. */
#define ARB_SYNC_FRAME    (ARB_HDR_LEN + 8 + ARBITRO_MAX_SUBJECT_LEN + 65536u)
/* How late a stop from another thread may be noticed. */
#define ARB_STOP_CHECK_MS 200
/* Each half of a close: sending what is queued, and waiting for the broker to hang up. */
#define ARB_CLOSE_MS      1000
/* A session shorter than this does not count as a success. */
#define ARB_STABLE_MS     1000
#define ARB_RECONNECT_DELAY_CAP_MS 30000u

#define ARB_NO_BATCH ((size_t)-1)
/* The client was closed inside a callback: it is freed, nobody may touch it. */
#define ARB_GONE -100

/* Filter shapes, cheapest test first. */
#define ARB_MATCH_ALL     0
#define ARB_MATCH_EXACT   1
#define ARB_MATCH_PATTERN 2

typedef struct {
    uint32_t consumer_id;
    uint32_t sub_id;
    uint32_t stream_id;
    arbitro_msg_cb cb;
    void *ud;
    int active;
    int fanout;
    uint64_t opened_by;
    uint8_t  kind;
    uint8_t  filter[ARBITRO_MAX_SUBJECT_LEN];
    uint16_t filter_len;
} arb_sub_t;

/* Reads a reply out of the read buffer, before the next frame goes over it. */
typedef void (*arb_take_fn)(void *ctx, const uint8_t *body, uint32_t len);

typedef struct {
    uint64_t    seq;
    int         in_use;
    int         replay;
    int         done;
    int         err;
    uint64_t    value;
    arb_take_fn take;
    void       *ctx;
} arb_pending_t;

typedef struct {
    char     name[64];
    uint32_t id;
} arb_stream_cache_t;

typedef struct {
    const arbitro_service_t *svc;
    uint64_t corr_id;
    uint8_t *out;
    uint32_t cap;
    uint32_t len;
    int      done;
    int      err;
    int      in_use;
} arb_waiter_t;

#define ARB_CRON_NAME_MAX   128
#define ARB_CRON_EXPR_MAX   128
#define ARB_CRON_TZ_MAX     64
#define ARB_CRON_FIRE_FIXED 18

typedef struct {
    int             active;
    char            name[ARB_CRON_NAME_MAX];
    uint16_t        name_len;
    char            expr[ARB_CRON_EXPR_MAX];
    char            tz[ARB_CRON_TZ_MAX];
    arbitro_cron_cb cb;
    void           *ud;
    uint64_t        opened_by;
} arb_cron_t;

struct arbitro_client {
    arb_sock_t   sock;
    uint64_t     next_seq;
    int          connected;
    /* 0, or what every call returns from now on. */
    int          ended;
    int          stop_flag;
    int          nonblock;
    int          in_callback;
    int          closed_in_callback;
    int          replay_refused;
    uint16_t     errcode;

    char         host[256];
    uint16_t     port;
    uint32_t     connect_timeout_ms;
    uint32_t     request_timeout_ms;
    uint32_t     frame_buf_size;
    size_t       max_buffered_bytes;
    int          reconnect;
    uint32_t     reconnect_max;
    uint32_t     reconnect_delay_ms;
    uint32_t     keepalive_interval_ms;
    uint32_t     keepalive_timeout_ms;
    uint32_t     send_buf_size;

    char         auth_token[ARB_MAX_AUTH_TOKEN];
    size_t       auth_token_len;

    uint64_t     random;
    uint64_t     connected_at_ms;
    uint64_t     redial_at_ms;
    uint32_t     redial_delay_ms;
    uint32_t     redials;

    uint64_t     heard_at_ms;
    /* When the ping went out that nothing has answered yet, or 0. */
    uint64_t     ping_at_ms;
    uint64_t     ping_at_ns;

    /* rd_buf: [rd_off, rd_held) whole messages for later, [rd_scan, rd_len) not looked at. */
    uint8_t     *rd_buf;
    size_t       rd_cap;
    size_t       rd_off;
    size_t       rd_held;
    size_t       rd_scan;
    size_t       rd_len;
    uint8_t     *rd_other;
    size_t       rd_other_cap;
    /* The buffer with the message that a callback looks at: it must not move. */
    const uint8_t *rd_pin;
    uint8_t     *rd_inline;

    /* wr_buf: whole frames in the order of the calls, sent up to wr_off. */
    uint8_t     *wr_buf;
    size_t       wr_cap;
    size_t       wr_off;
    size_t       wr_len;
    /* How much behind wr_off may not change: TLS may have encrypted what it was offered. */
    size_t       wr_fixed;
    /* Where the last frame begins, if it is an ack or nack batch that may take more. */
    size_t       wr_batch;
    uint32_t     wr_acks;
    uint8_t     *wr_inline;

    /* Never reused: the broker keys what waits for an ack by it. 0 means "unset" there. */
    uint32_t     next_sub_id;
    arb_sub_t    subs[ARB_MAX_SUBS];
    arb_cron_t   crons[ARB_MAX_CRONS];
    arb_pending_t pending[ARB_MAX_PENDING];
    uint32_t     pending_count;
    arb_stream_cache_t stream_cache[ARB_MAX_STREAMS];
    arb_waiter_t waiters[ARB_MAX_WAITERS];

    uint64_t     m_publishes_sent;
    uint64_t     m_batch_entries_sent;
    uint64_t     m_deliveries_recv;
    uint64_t     m_acks_sent;
    uint64_t     m_nacks_sent;
    uint64_t     m_reconnects;
    uint64_t     m_batch_frames_recv;
    uint64_t     m_requests_sent;
    uint64_t     m_replies_recv;
    uint64_t     m_publish_errors;
    uint64_t     m_last_pong_rtt_ns;
    uint64_t     m_unknown_frames;

    int          tls_enabled;
    int          tls_verify;
    char         tls_server_name[256];
    char         tls_ca_file[256];
    void        *tls_ctx;
    void        *tls_ssl;

    arbitro_service_t *default_svc;
    /* Not 0 while a call makes several requests: when it has to be done. */
    uint64_t     steps_until;
};

/* ═══════════════════════════════════════════════════════════════════════════ */
/* I/O shim: TLS when tls_ssl is set, otherwise the socket itself             */
/* ═══════════════════════════════════════════════════════════════════════════ */

#ifdef ARBITRO_TLS
static int arb__tls_connect(arbitro_client_t *c, uint64_t until);
static int arb__tls_send(arbitro_client_t *c, const uint8_t *buf, size_t len, size_t *n);
static int arb__tls_recv(arbitro_client_t *c, uint8_t *buf, size_t cap, size_t *n);
static void arb__tls_hang_up(arbitro_client_t *c, int politely);
static void arb__tls_free(arbitro_client_t *c);
#endif

static int arb__io_send(arbitro_client_t *c, const uint8_t *buf, size_t len, size_t *n) {
#ifdef ARBITRO_TLS
    if (c->tls_ssl) return arb__tls_send(c, buf, len, n);
#endif
    return arb__net_send(c->sock, buf, len, n);
}

static int arb__io_recv(arbitro_client_t *c, uint8_t *buf, size_t cap, size_t *n) {
#ifdef ARBITRO_TLS
    if (c->tls_ssl) return arb__tls_recv(c, buf, cap, n);
#endif
    return arb__net_recv(c->sock, buf, cap, n);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Frame header                                                               */
/* ═══════════════════════════════════════════════════════════════════════════ */

typedef struct {
    uint16_t action;
    uint8_t  flags;
    uint8_t  entry_flags;
    uint32_t msg_len;
    uint64_t seq;
    uint32_t stream_id;
    uint32_t env_seq;
    int      is_envelope;
} arb_frame_t;

static void arb__hdr_write(uint8_t hdr[16], uint16_t action, uint8_t flags,
                           uint8_t entry_flags, uint32_t msg_len, uint64_t seq) {
    arb__put_u16(hdr + 0, action);
    hdr[2] = flags;
    hdr[3] = entry_flags;
    arb__put_u32(hdr + 4, msg_len);
    arb__put_u64(hdr + 8, seq);
}

static void arb__hdr_parse(const uint8_t hdr[16], arb_frame_t *out) {
    out->action = arb__get_u16(hdr + 0);
    out->flags  = hdr[2];

    /* These two have the stream id where the others have the length. */
    if (out->action == ARB_ACT_REP_BATCH || out->action == ARB_ACT_FANOUT_BATCH) {
        out->is_envelope  = 1;
        out->entry_flags  = 0;
        out->stream_id    = arb__get_u32(hdr + 4);
        out->msg_len      = arb__get_u32(hdr + 8);
        out->env_seq      = arb__get_u32(hdr + 12);
        out->seq          = 0;
    } else {
        out->is_envelope  = 0;
        out->entry_flags  = hdr[3];
        out->msg_len      = arb__get_u32(hdr + 4);
        out->seq          = arb__get_u64(hdr + 8);
        out->stream_id    = 0;
        out->env_seq      = 0;
    }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Requests that wait for a reply                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

static arb_pending_t *arb__pending_alloc(arbitro_client_t *c) {
    int i;
    for (i = 0; i < ARB_MAX_PENDING; i++) {
        if (!c->pending[i].in_use) {
            memset(&c->pending[i], 0, sizeof(arb_pending_t));
            c->pending[i].in_use = 1;
            c->pending[i].seq    = c->next_seq++;
            c->pending_count++;
            return &c->pending[i];
        }
    }
    return NULL;
}

static arb_pending_t *arb__pending_find(arbitro_client_t *c, uint64_t seq) {
    /* Every publish is answered, and nearly none is waited for: not all slots each time. */
    uint32_t left = c->pending_count;
    int i;
    for (i = 0; left > 0 && i < ARB_MAX_PENDING; i++) {
        if (!c->pending[i].in_use) continue;
        if (c->pending[i].seq == seq) return &c->pending[i];
        left--;
    }
    return NULL;
}

static void arb__pending_release(arbitro_client_t *c, arb_pending_t *p) {
    p->in_use = 0;
    c->pending_count--;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* What waits to be sent: one queue, in the order of the calls                */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int arb__flush_until(arbitro_client_t *c, uint64_t until);

/* The beginning of the first frame that is not sent whole. */
static size_t arb__out_boundary(const arbitro_client_t *c) {
    size_t at = 0;
    while (at < c->wr_off) {
        size_t next = at + ARB_HDR_LEN + arb__get_u32(c->wr_buf + at + 4);
        if (next > c->wr_off) break;
        at = next;
    }
    return at;
}

static void arb__out_compact(arbitro_client_t *c) {
    size_t from = arb__out_boundary(c);
    if (from == 0) return;
    memmove(c->wr_buf, c->wr_buf + from, c->wr_len - from);
    c->wr_len -= from;
    c->wr_off -= from;
    if (c->wr_batch != ARB_NO_BATCH)
        c->wr_batch = c->wr_batch >= from ? c->wr_batch - from : ARB_NO_BATCH;
}

static void arb__out_empty(arbitro_client_t *c) {
    c->wr_off = 0;
    c->wr_len = 0;
    c->wr_fixed = 0;
    c->wr_acks = 0;
    c->wr_batch = ARB_NO_BATCH;
    if (c->wr_cap > ARB_KEEP_BUF && c->wr_buf != c->wr_inline) {
        free(c->wr_buf);
        c->wr_buf = c->wr_inline;
        c->wr_cap = c->frame_buf_size;
    }
}

/* Hands over what the socket takes now. */
static int arb__send_some(arbitro_client_t *c) {
    while (c->wr_off < c->wr_len) {
        size_t n, len = c->wr_len - c->wr_off;
        int rc = arb__io_send(c, c->wr_buf + c->wr_off, len, &n);
        if (rc != ARBITRO_OK) return rc;
        c->wr_off += n;
        c->wr_fixed = 0;
        if (n > 0) continue;
        if (c->tls_ssl) c->wr_fixed = len;
        return ARBITRO_OK;
    }
    if (c->wr_len > 0) arb__out_empty(c);
    return ARBITRO_OK;
}

static int arb__out_grow(arbitro_client_t *c, size_t len) {
    size_t cap = c->wr_cap, need = c->wr_len + len;
    uint8_t *p;
    if (need <= cap) return ARBITRO_OK;
    while (cap < need) cap *= 2;
    p = (uint8_t *)malloc(cap);
    if (!p) return ARBITRO_ERR_NOMEM;
    memcpy(p, c->wr_buf, c->wr_len);
    if (c->wr_buf != c->wr_inline) free(c->wr_buf);
    c->wr_buf = p;
    c->wr_cap = cap;
    return ARBITRO_OK;
}

/* A publish waits for room, unless the application asked never to wait. The rest finds it at once. */
static int arb__out_room(arbitro_client_t *c, size_t len, int may_wait) {
    if (c->wr_len + len <= c->frame_buf_size) return ARBITRO_OK;
    if (c->connected) {
        /* An error here is met again, and dealt with, by the next turn. */
        (void)arb__send_some(c);
        arb__out_compact(c);
        if (c->wr_len + len <= c->frame_buf_size) return ARBITRO_OK;
    }
    if (c->wr_len > 0 && may_wait) {
        int rc;
        if (c->nonblock) return ARBITRO_ERR_WOULDBLOCK;
        rc = arb__flush_until(c, arb__now_ms() + c->request_timeout_ms);
        if (rc != ARBITRO_OK) return rc;
    }
    if (c->wr_len + len > ARB_MAX_OUT && c->wr_len > 0) return ARBITRO_ERR_WOULDBLOCK;
    return arb__out_grow(c, len);
}

/* Queues a frame. The caller fills in `*body` before it does anything else. */
static int arb__out(arbitro_client_t *c, uint16_t action, uint8_t flags, uint8_t entry_flags,
                    uint32_t body_len, uint64_t seq, int may_wait, uint8_t **body) {
    size_t len = ARB_HDR_LEN + (size_t)body_len;
    uint8_t *at;
    int rc;
    if (c->ended) return c->ended;
    rc = arb__out_room(c, len, may_wait);
    if (rc != ARBITRO_OK) return rc;
    at = c->wr_buf + c->wr_len;
    arb__hdr_write(at, action, flags, entry_flags, body_len, seq);
    c->wr_len += len;
    c->wr_batch = ARB_NO_BATCH;
    *body = at + ARB_HDR_LEN;
    return ARBITRO_OK;
}

/* Takes a request back that did not begin to leave: its caller is told that it failed. */
static void arb__out_cancel(arbitro_client_t *c, uint64_t seq) {
    size_t at = arb__out_boundary(c);
    while (at < c->wr_len) {
        uint8_t *f = c->wr_buf + at;
        size_t len = ARB_HDR_LEN + arb__get_u32(f + 4);
        if (at >= c->wr_off + c->wr_fixed && (f[2] & ARB_FLAG_ACK_REQ) &&
            arb__get_u64(f + 8) == seq) {
            memmove(f, f + len, c->wr_len - at - len);
            c->wr_len -= len;
            c->wr_batch = ARB_NO_BATCH;
            return;
        }
        at += len;
    }
}

/* What the next connection gets: all that did not leave whole, but for what belongs to the old one. */
static void arb__out_rewind(arbitro_client_t *c) {
    size_t at = arb__out_boundary(c), keep = 0;
    while (at < c->wr_len) {
        uint8_t *f = c->wr_buf + at;
        size_t len = ARB_HDR_LEN + arb__get_u32(f + 4);
        uint16_t action = arb__get_u16(f);
        if (!(f[2] & ARB_FLAG_ACK_REQ) && action != ARB_ACT_PING && action != ARB_ACT_PONG) {
            memmove(c->wr_buf + keep, f, len);
            keep += len;
        }
        at += len;
    }
    c->wr_off = 0;
    c->wr_len = keep;
    c->wr_fixed = 0;
    c->wr_batch = ARB_NO_BATCH;
}

static void arb__reverse(uint8_t *p, size_t n) {
    size_t i;
    for (i = 0; i < n / 2; i++) {
        uint8_t x = p[i];
        p[i] = p[n - 1 - i];
        p[n - 1 - i] = x;
    }
}

/* Everything behind `at` goes to the front. */
static void arb__out_rotate(arbitro_client_t *c, size_t at) {
    arb__reverse(c->wr_buf, at);
    arb__reverse(c->wr_buf + at, c->wr_len - at);
    arb__reverse(c->wr_buf, c->wr_len);
    c->wr_batch = ARB_NO_BATCH;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* What was received                                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

static void arb__rd_free(arbitro_client_t *c, uint8_t *p) {
    if (p != c->rd_inline) free(p);
}

static void arb__rd_empty(arbitro_client_t *c) {
    c->rd_off = c->rd_held = c->rd_scan = c->rd_len = 0;
    if (c->rd_cap <= ARB_KEEP_BUF && c->rd_other_cap <= ARB_KEEP_BUF) return;
    arb__rd_free(c, c->rd_buf);
    if (c->rd_other) arb__rd_free(c, c->rd_other);
    c->rd_other = NULL;
    c->rd_other_cap = 0;
    c->rd_buf = c->rd_inline;
    c->rd_cap = c->frame_buf_size;
}

/* Moves all that is still needed to the front of `to`, without what is done in between. */
static void arb__rd_slide(arbitro_client_t *c, uint8_t *to) {
    size_t held = c->rd_held - c->rd_off, rest = c->rd_len - c->rd_scan;
    memmove(to, c->rd_buf + c->rd_off, held);
    memmove(to + held, c->rd_buf + c->rd_scan, rest);
    c->rd_off = 0;
    c->rd_held = c->rd_scan = held;
    c->rd_len = held + rest;
}

/* Goes on in another buffer; the one that a callback looks at stays as it is. */
static int arb__rd_move(arbitro_client_t *c, size_t cap) {
    int spare = c->rd_other && c->rd_pin != c->rd_other;
    uint8_t *from = c->rd_buf, *to = c->rd_other;
    size_t from_cap = c->rd_cap;
    if (spare && c->rd_other_cap >= cap) {
        cap = c->rd_other_cap;
    } else {
        to = (uint8_t *)malloc(cap);
        if (!to) return ARBITRO_ERR_NOMEM;
    }
    arb__rd_slide(c, to);
    c->rd_buf = to;
    c->rd_cap = cap;
    if (c->rd_other && !spare) {
        arb__rd_free(c, from);
        return ARBITRO_OK;
    }
    if (spare && to != c->rd_other) arb__rd_free(c, c->rd_other);
    c->rd_other = from;
    c->rd_other_cap = from_cap;
    return ARBITRO_OK;
}

/* Makes room for the rest of the frame at rd_scan. */
static int arb__rd_room(arbitro_client_t *c) {
    size_t held = c->rd_held - c->rd_off, rest = c->rd_len - c->rd_scan;
    size_t want = ARB_HDR_LEN, cap = c->rd_cap;
    int pinned = c->rd_pin == c->rd_buf;
    if (held + rest == 0 && !pinned) arb__rd_empty(c);
    if (rest >= ARB_HDR_LEN) {
        arb_frame_t fr;
        arb__hdr_parse(c->rd_buf + c->rd_scan, &fr);
        want += fr.msg_len;
    }
    if (held == 0 && !pinned && c->rd_scan > 0) arb__rd_slide(c, c->rd_buf);
    if (c->rd_scan + want <= c->rd_cap && c->rd_len < c->rd_cap) return ARBITRO_OK;
    if (!pinned && held + want <= c->rd_cap) {
        arb__rd_slide(c, c->rd_buf);
        return ARBITRO_OK;
    }
    while (cap < held + want) cap *= 2;
    return arb__rd_move(c, cap);
}

/* Takes what the socket has; `*n` is 0 when it has nothing. */
static int arb__fill(arbitro_client_t *c, size_t *n) {
    int rc = arb__rd_room(c);
    *n = 0;
    if (rc != ARBITRO_OK) return rc;
    rc = arb__io_recv(c, c->rd_buf + c->rd_len, c->rd_cap - c->rd_len, n);
    if (*n > 0) {
        c->rd_len += *n;
        c->heard_at_ms = arb__now_ms();
        c->ping_at_ms = 0;
    }
    return rc;
}

/* 1: a whole frame is at rd_scan. 0: not yet. */
static int arb__peek(const arbitro_client_t *c, arb_frame_t *fr) {
    size_t have = c->rd_len - c->rd_scan;
    if (have < ARB_HDR_LEN) return 0;
    arb__hdr_parse(c->rd_buf + c->rd_scan, fr);
    if (fr->msg_len > ARB_MAX_BODY) return ARBITRO_ERR_PROTOCOL;
    return have - ARB_HDR_LEN >= fr->msg_len;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Dispatch                                                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int arb__dispatch_batch_body(arbitro_client_t *c,
                                    const uint8_t *body, uint32_t body_len);
static int arb__dispatch_deliver_single(arbitro_client_t *c, uint64_t deliver_seq,
                                        const uint8_t *body, uint32_t body_len);
static int arb__dispatch_cron_fire(arbitro_client_t *c,
                                   const uint8_t *body, uint32_t body_len);
static int arb__take_replies(arbitro_client_t *c, uint8_t *frame, size_t *len);
static void arb__free(arbitro_client_t *c);

static void arb__on_pong(arbitro_client_t *c) {
    uint64_t now = arb__now_ns();
    if (c->ping_at_ns > 0 && now > c->ping_at_ns)
        c->m_last_pong_rtt_ns = now - c->ping_at_ns;
}

static int arb__on_ping(arbitro_client_t *c, uint64_t seq) {
    uint8_t *none;
    return arb__out(c, ARB_ACT_PONG, 0, 0, 0, seq, 0, &none);
}

/* Also for the publishes that nobody waits for: the broker answers those too. */
static void arb__on_ok(arbitro_client_t *c, uint64_t seq,
                       const uint8_t *body, uint32_t len) {
    arb_pending_t *p = arb__pending_find(c, seq);
    if (!p) return;
    if (len >= 8) p->value = arb__get_u64(body);
    if (p->take) p->take(p->ctx, body, len);
    p->err = ARBITRO_OK;
    p->done = 1;
}

static int arb__on_refused(arbitro_client_t *c, uint64_t seq,
                           const uint8_t *body, uint32_t len) {
    uint16_t code = len >= 10 ? arb__get_u16(body + 8) : 0;
    arb_pending_t *p;
    c->errcode = code;
    /* By code, not by seq: the broker refuses a token before there is a request. */
    if (code == ARBITRO_ERRCODE_AUTH_FAILED || code == ARBITRO_ERRCODE_AUTH_REQUIRED)
        return ARBITRO_ERR_AUTH;
    p = arb__pending_find(c, seq);
    if (!p) {
        /* 0 is the broker's own: it says why it hangs up. */
        if (seq != 0) c->m_publish_errors++;
        return ARBITRO_OK;
    }
    p->err = ARBITRO_ERR_BROKER;
    p->done = 1;
    return ARBITRO_OK;
}

static int arb__dispatch_frame(arbitro_client_t *c, const arb_frame_t *fr,
                               const uint8_t *body) {
    switch (fr->action) {
    case ARB_ACT_REP_BATCH:
    case ARB_ACT_FANOUT_BATCH:
        c->m_batch_frames_recv++;
        return arb__dispatch_batch_body(c, body, fr->msg_len);
    case ARB_ACT_DELIVER:
        return arb__dispatch_deliver_single(c, fr->seq, body, fr->msg_len);
    case ARB_ACT_REP_OK:
    case ARB_ACT_REP_SUBSCRIBE_BATCH:
    case ARB_ACT_LIST_STREAMS:
    case ARB_ACT_LIST_CONSUMERS:
        arb__on_ok(c, fr->seq, body, fr->msg_len);
        return ARBITRO_OK;
    case ARB_ACT_REP_ERROR:
        return arb__on_refused(c, fr->seq, body, fr->msg_len);
    case ARB_ACT_PING:
        return arb__on_ping(c, fr->seq);
    case ARB_ACT_PONG:
        arb__on_pong(c);
        return ARBITRO_OK;
    case ARB_ACT_CRON_FIRE:
        return arb__dispatch_cron_fire(c, body, fr->msg_len);
    default:
        c->m_unknown_frames++;
        return ARBITRO_OK;
    }
}

static int arb__is_for_a_callback(uint16_t action) {
    switch (action) {
    case ARB_ACT_REP_BATCH:
    case ARB_ACT_FANOUT_BATCH:
    case ARB_ACT_DELIVER:
    case ARB_ACT_CRON_FIRE: return 1;
    default:                return 0;
    }
}

/* The frame at `at` goes to the application. Nothing of it moves until that is done. */
static int arb__hand_over(arbitro_client_t *c, size_t at) {
    arb_frame_t fr;
    const uint8_t *frame = c->rd_buf + at;
    int rc;
    arb__hdr_parse(frame, &fr);
    c->rd_off = at + ARB_HDR_LEN + fr.msg_len;
    if (c->rd_held < c->rd_off) c->rd_held = c->rd_off;
    if (c->rd_scan < c->rd_held) c->rd_scan = c->rd_held;
    c->rd_pin = c->rd_buf;
    c->in_callback = 1;
    rc = arb__dispatch_frame(c, &fr, frame + ARB_HDR_LEN);
    c->in_callback = 0;
    c->rd_pin = NULL;
    if (c->closed_in_callback) {
        arb__free(c);
        return ARB_GONE;
    }
    return rc;
}

/* Puts the frame at rd_scan aside, but for the replies that a call waits for. */
static int arb__hold(arbitro_client_t *c, const arb_frame_t *fr) {
    uint8_t *frame = c->rd_buf + c->rd_scan;
    size_t len = ARB_HDR_LEN + (size_t)fr->msg_len, keep = len;
    if (fr->is_envelope) {
        int rc = arb__take_replies(c, frame, &keep);
        if (rc != ARBITRO_OK) return rc;
    }
    if (keep > 0 && c->rd_held != c->rd_scan)
        memmove(c->rd_buf + c->rd_held, frame, keep);
    c->rd_held += keep;
    c->rd_scan += len;
    return ARBITRO_OK;
}

static int arb__has_frame(const arbitro_client_t *c, int may_call) {
    arb_frame_t fr;
    return (may_call && c->rd_off < c->rd_held) || arb__peek(c, &fr) != 0;
}

/* One frame, if there is a whole one: 1 for yes, 0 for no. */
static int arb__step(arbitro_client_t *c, int may_call) {
    arb_frame_t fr;
    const uint8_t *body;
    int rc;
    if (may_call && c->rd_off < c->rd_held) rc = arb__hand_over(c, c->rd_off);
    else {
        rc = arb__peek(c, &fr);
        if (rc <= 0) return rc;
        if (!arb__is_for_a_callback(fr.action)) {
            body = c->rd_buf + c->rd_scan + ARB_HDR_LEN;
            c->rd_scan += ARB_HDR_LEN + (size_t)fr.msg_len;
            if (c->rd_off == c->rd_held) c->rd_off = c->rd_held = c->rd_scan;
            rc = arb__dispatch_frame(c, &fr, body);
        } else {
            rc = may_call ? arb__hand_over(c, c->rd_scan) : arb__hold(c, &fr);
        }
    }
    return rc == ARBITRO_OK ? 1 : rc;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* The turn: send, receive, wait                                              */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* May run callbacks (never one inside another) */
#define ARB_CALLS   0
/* Messages wait until the application polls */
#define ARB_HOLDS   1
/* The same, and done as soon as all is sent */
#define ARB_FLUSHES 2

static int arb__redial(arbitro_client_t *c, uint64_t until);
static int arb__lost(arbitro_client_t *c, int why);

int arbitro_client_ping(arbitro_client_t *c) {
    uint8_t *none;
    int rc;
    if (!c) return ARBITRO_ERR_ARG;
    if (!c->connected) return c->ended ? c->ended : ARBITRO_ERR_STATE;
    rc = arb__out(c, ARB_ACT_PING, 0, 0, 0, c->next_seq++, 0, &none);
    if (rc != ARBITRO_OK) return rc;
    c->ping_at_ms = arb__now_ms();
    c->ping_at_ns = arb__now_ns();
    /* An error is met again by the next turn, which knows what to do about it. */
    (void)arb__send_some(c);
    return ARBITRO_OK;
}

/* Only after reading: what the broker said while the application was busy counts. */
static int arb__keepalive(arbitro_client_t *c, uint64_t now) {
    if (c->ping_at_ms == 0) {
        if (c->keepalive_interval_ms > 0 && now - c->heard_at_ms >= c->keepalive_interval_ms)
            return arbitro_client_ping(c);
        return ARBITRO_OK;
    }
    if (c->keepalive_timeout_ms > 0 && now - c->ping_at_ms >= c->keepalive_timeout_ms)
        return ARBITRO_ERR_CLOSED;
    return ARBITRO_OK;
}

static uint64_t arb__keepalive_at(const arbitro_client_t *c) {
    if (c->ping_at_ms != 0)
        return c->keepalive_timeout_ms ? c->ping_at_ms + c->keepalive_timeout_ms : UINT64_MAX;
    return c->keepalive_interval_ms ? c->heard_at_ms + c->keepalive_interval_ms : UINT64_MAX;
}

/* Sends and receives until one frame was dealt with or the time is up. */
static int arb__exchange(arbitro_client_t *c, int mode, uint64_t until) {
    int may_call = mode == ARB_CALLS && !c->in_callback;
    for (;;) {
        int full = !may_call && c->rd_held - c->rd_off >= c->max_buffered_bytes, rc;
        uint64_t now, next;
        /* First: what is written to a broker that has hung up is lost. */
        if (!full && !arb__has_frame(c, may_call)) {
            size_t n;
            rc = arb__fill(c, &n);
            if (rc != ARBITRO_OK) return rc;
            if (n > 0) continue;
        }
        rc = arb__send_some(c);
        /* What has arrived still counts; the next turn finds out again. */
        if (rc != ARBITRO_OK && !arb__has_frame(c, may_call)) return rc;
        if (mode == ARB_FLUSHES && c->wr_len == 0) return ARBITRO_OK;
        rc = arb__step(c, may_call);
        if (rc != 0) return rc > 0 ? ARBITRO_OK : rc;
        now = arb__now_ms();
        if (full) c->heard_at_ms = now;
        rc = arb__keepalive(c, now);
        if (rc != ARBITRO_OK) return rc;
        if (now >= until) return ARBITRO_ERR_TIMEOUT;
        next = arb__keepalive_at(c);
        if (next > until) next = until;
        if (!arb__net_wait(c->sock, (full ? 0 : ARB_READ) | (c->wr_len ? ARB_WRITE : 0),
                           next - now) && full)
            return ARBITRO_ERR_CLOSED;
    }
}

/* What everything that waits is made of: one frame, or one attempt to get the connection back. */
static int arb__turn(arbitro_client_t *c, int mode, uint64_t until) {
    int rc;
    if (!c->connected && mode == ARB_CALLS && !c->in_callback && c->rd_off < c->rd_held) {
        rc = arb__hand_over(c, c->rd_off);
        return rc == ARBITRO_ERR_PROTOCOL ? ARBITRO_OK : rc;
    }
    if (c->ended) return c->ended;
    if (!c->connected) return arb__redial(c, until);
    rc = arb__exchange(c, mode, until);
    switch (rc) {
    case ARBITRO_ERR_SOCKET:
    case ARBITRO_ERR_CLOSED:
    case ARBITRO_ERR_PROTOCOL:
    case ARBITRO_ERR_AUTH: return arb__lost(c, rc);
    default:               return rc;
    }
}

static int arb__flush_until(arbitro_client_t *c, uint64_t until) {
    while (c->wr_len > 0) {
        int rc = arb__turn(c, ARB_FLUSHES, until);
        if (rc != ARBITRO_OK) return rc;
    }
    return ARBITRO_OK;
}

static uint64_t arb__deadline(int timeout_ms) {
    return timeout_ms < 0 ? UINT64_MAX : arb__now_ms() + (uint64_t)timeout_ms;
}

int arbitro_client_poll(arbitro_client_t *c, int timeout_ms) {
    int rc;
    if (!c) return ARBITRO_ERR_ARG;
    if (c->replay_refused) {
        c->replay_refused = 0;
        return ARBITRO_ERR_BROKER;
    }
    rc = arb__turn(c, ARB_CALLS, arb__deadline(timeout_ms));
    return rc == ARB_GONE ? ARBITRO_ERR_CLOSED : rc;
}

void arbitro_client_stop(arbitro_client_t *c) {
    if (c) ARB__STORE(&c->stop_flag, 1);
}

int arbitro_client_run(arbitro_client_t *c) {
    if (!c) return ARBITRO_ERR_ARG;
    while (!ARB__LOAD(&c->stop_flag)) {
        int rc = arb__turn(c, ARB_CALLS, arb__now_ms() + ARB_STOP_CHECK_MS);
        if (rc == ARB_GONE) return ARBITRO_ERR_CLOSED;
        if (c->replay_refused) {
            c->replay_refused = 0;
            rc = ARBITRO_ERR_BROKER;
        }
        if (rc != ARBITRO_OK && rc != ARBITRO_ERR_TIMEOUT) return rc;
    }
    /* Not at the start: a stop out of a callback may come before the loop does. */
    ARB__STORE(&c->stop_flag, 0);
    return ARBITRO_OK;
}

int arbitro_client_flush(arbitro_client_t *c) {
    if (!c) return ARBITRO_ERR_ARG;
    if (c->ended) return c->ended;
    if (!c->nonblock) return arb__flush_until(c, arb__now_ms() + c->request_timeout_ms);
    if (c->connected) (void)arb__send_some(c);
    return c->wr_len == 0 ? ARBITRO_OK : ARBITRO_ERR_WOULDBLOCK;
}

int arbitro_client_flush_acks(arbitro_client_t *c) {
    return arbitro_client_flush(c);
}

int arbitro_client_flush_nacks(arbitro_client_t *c) {
    return arbitro_client_flush(c);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Requests                                                                   */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* Queues a request; the caller fills in `*body` and then waits with arb__answer. */
static int arb__ask(arbitro_client_t *c, uint16_t action, uint8_t entry_flags,
                    uint64_t body_len, arb_pending_t **out, uint8_t **body) {
    arb_pending_t *p;
    int rc;
    if (c->ended) return c->ended;
    if (body_len > ARB_MAX_BODY) return ARBITRO_ERR_TOOLARGE;
    p = arb__pending_alloc(c);
    if (!p) return ARBITRO_ERR_POOL;
    rc = arb__out(c, action, ARB_FLAG_ACK_REQ, entry_flags, (uint32_t)body_len, p->seq, 0, body);
    if (rc != ARBITRO_OK) {
        arb__pending_release(c, p);
        return rc;
    }
    *out = p;
    return ARBITRO_OK;
}

static int arb__await(arbitro_client_t *c, arb_pending_t *p, int mode, uint64_t until) {
    while (!p->done) {
        int rc = arb__turn(c, mode, until);
        if (rc == ARB_GONE) return rc;
        if (!p->done && rc != ARBITRO_OK) return rc;
    }
    return p->err;
}

static int arb__told(int rc) {
    return rc == ARB_GONE ? ARBITRO_ERR_CLOSED : rc;
}

/* No callback runs between the requests that follow: it might close the client under them. */
static uint64_t arb__steps_begin(arbitro_client_t *c, uint64_t until) {
    uint64_t outer = c->steps_until;
    if (outer == 0 || until < outer) c->steps_until = until;
    return outer;
}

static void arb__steps_end(arbitro_client_t *c, uint64_t outer) {
    c->steps_until = outer;
}

/* On ARB_GONE the caller may not touch the client any more. */
static int arb__answer(arbitro_client_t *c, arb_pending_t *p, uint64_t *out_value) {
    uint64_t until = arb__now_ms() + c->request_timeout_ms;
    int rc;
    if (c->steps_until != 0 && c->steps_until < until) until = c->steps_until;
    rc = arb__await(c, p, c->steps_until != 0 ? ARB_HOLDS : ARB_CALLS, until);
    if (rc == ARB_GONE) return rc;
    if (!p->done) arb__out_cancel(c, p->seq);
    if (rc == ARBITRO_OK && out_value) *out_value = p->value;
    arb__pending_release(c, p);
    return rc;
}

/* May return ARB_GONE. */
static int arb__request_take(arbitro_client_t *c, uint16_t action,
                             const uint8_t *body, size_t body_len,
                             arb_take_fn take, void *ctx, uint64_t *out_value) {
    arb_pending_t *p;
    uint8_t *dst;
    int rc;
    if (body_len == 0) return ARBITRO_ERR_ARG;
    rc = arb__ask(c, action, 0, body_len, &p, &dst);
    if (rc != ARBITRO_OK) return rc;
    memcpy(dst, body, body_len);
    p->take = take;
    p->ctx = ctx;
    return arb__answer(c, p, out_value);
}

static int arb__request(arbitro_client_t *c, uint16_t action,
                        const uint8_t *body, size_t body_len, uint64_t *out_value) {
    return arb__told(arb__request_take(c, action, body, body_len, NULL, NULL, out_value));
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* JSON emitter (cold path, byte-array format)                                */
/* ═══════════════════════════════════════════════════════════════════════════ */

typedef struct {
    uint8_t *buf;
    size_t   cap;
    size_t   len;
    int      err;
    int      needs_comma;
} arb_json_t;

static void arb__json_begin(arb_json_t *j, uint8_t *buf, size_t cap) {
    j->buf = buf;
    j->cap = cap;
    j->len = 0;
    j->err = 0;
    j->needs_comma = 0;
    if (cap > 0) { buf[0] = '{'; j->len = 1; }
    else j->err = 1;
}

static void arb__json_raw(arb_json_t *j, const char *s, size_t n) {
    if (j->err) return;
    if (j->len + n > j->cap) { j->err = 1; return; }
    memcpy(j->buf + j->len, s, n);
    j->len += n;
}

static void arb__json_key(arb_json_t *j, const char *key) {
    size_t klen = strlen(key);
    if (j->needs_comma) arb__json_raw(j, ",", 1);
    arb__json_raw(j, "\"", 1);
    arb__json_raw(j, key, klen);
    arb__json_raw(j, "\":", 2);
    j->needs_comma = 0;
}

static void arb__json_bytes(arb_json_t *j, const uint8_t *data, size_t len) {
    size_t i;
    char num[4];
    arb__json_raw(j, "[", 1);
    for (i = 0; i < len; i++) {
        int n = snprintf(num, sizeof(num), "%u", (unsigned)data[i]);
        if (i > 0) arb__json_raw(j, ",", 1);
        arb__json_raw(j, num, (size_t)n);
    }
    arb__json_raw(j, "]", 1);
    j->needs_comma = 1;
}

static void arb__json_str(arb_json_t *j, const char *s) {
    arb__json_raw(j, "\"", 1);
    for (; *s; s++) {
        unsigned char ch = (unsigned char)*s;
        if (ch == '"' || ch == '\\') {
            char e[2]; e[0] = '\\'; e[1] = (char)ch;
            arb__json_raw(j, e, 2);
        } else if (ch == '\n') {
            arb__json_raw(j, "\\n", 2);
        } else if (ch == '\r') {
            arb__json_raw(j, "\\r", 2);
        } else if (ch == '\t') {
            arb__json_raw(j, "\\t", 2);
        } else if (ch < 0x20) {
            char u[8];
            int n = snprintf(u, sizeof(u), "\\u%04x", ch);
            arb__json_raw(j, u, (size_t)n);
        } else {
            char cc = (char)ch;
            arb__json_raw(j, &cc, 1);
        }
    }
    arb__json_raw(j, "\"", 1);
    j->needs_comma = 1;
}

static void arb__json_u64(arb_json_t *j, uint64_t v) {
    char num[24];
    int n = snprintf(num, sizeof(num), "%llu", (unsigned long long)v);
    arb__json_raw(j, num, (size_t)n);
    j->needs_comma = 1;
}

static void arb__json_u32(arb_json_t *j, uint32_t v) {
    arb__json_u64(j, v);
}

static void arb__json_bool(arb_json_t *j, int v) {
    if (v) arb__json_raw(j, "true", 4);
    else   arb__json_raw(j, "false", 5);
    j->needs_comma = 1;
}

/* 0 when it did not fit. */
static size_t arb__json_end(arb_json_t *j) {
    arb__json_raw(j, "}", 1);
    if (j->err) return 0;
    return j->len;
}

static void arb__json_array_begin(arb_json_t *j) {
    arb__json_raw(j, "[", 1);
    j->needs_comma = 0;
}

static void arb__json_array_end(arb_json_t *j) {
    arb__json_raw(j, "]", 1);
    j->needs_comma = 1;
}

static void arb__json_obj_begin(arb_json_t *j) {
    if (j->needs_comma) arb__json_raw(j, ",", 1);
    arb__json_raw(j, "{", 1);
    j->needs_comma = 0;
}

static void arb__json_obj_end(arb_json_t *j) {
    arb__json_raw(j, "}", 1);
    j->needs_comma = 1;
}

static void arb__json_field_u32(arb_json_t *j, const char *key, uint32_t v) {
    arb__json_key(j, key);
    arb__json_u32(j, v);
}

static void arb__json_field_u64(arb_json_t *j, const char *key, uint64_t v) {
    arb__json_key(j, key);
    arb__json_u64(j, v);
}

/* The broker reads names and subjects as arrays of bytes. */
static void arb__json_field_text(arb_json_t *j, const char *key, const char *s) {
    arb__json_key(j, key);
    arb__json_bytes(j, (const uint8_t *)s, s ? strlen(s) : 0);
}

/* `{"name":[...]}`, which half of the requests are. */
static size_t arb__name_body(uint8_t *buf, size_t cap, const char *name) {
    arb_json_t j;
    arb__json_begin(&j, buf, cap);
    arb__json_field_text(&j, "name", name);
    return arb__json_end(&j);
}

static size_t arb__consumer_id_body(uint8_t *buf, size_t cap, uint32_t consumer_id) {
    arb_json_t j;
    arb__json_begin(&j, buf, cap);
    arb__json_field_u32(&j, "consumer_id", consumer_id);
    return arb__json_end(&j);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Publish (hot path, zero alloc)                                             */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint32_t arb__publish_body(uint8_t *dst, uint32_t stream_id,
                                  const uint8_t *subject, uint16_t subject_len,
                                  const uint8_t *msg_id, uint16_t msg_id_len,
                                  const uint8_t *payload, uint32_t payload_len) {
    arb__put_u32(dst + 0, stream_id);
    arb__put_u16(dst + 4, subject_len);
    arb__put_u16(dst + 6, msg_id_len);
    memcpy(dst + 8, subject, subject_len);
    if (msg_id_len > 0)
        memcpy(dst + 8 + subject_len, msg_id, msg_id_len);
    if (payload_len > 0)
        memcpy(dst + 8 + subject_len + msg_id_len, payload, payload_len);
    return 8 + subject_len + msg_id_len + payload_len;
}

/* A publish that nobody waits for. */
static int arb__send_publish(arbitro_client_t *c, uint16_t action, uint8_t entry_flags,
                             uint64_t body_len, uint8_t **body) {
    int rc;
    if (ARB_HDR_LEN + body_len > c->frame_buf_size) return ARBITRO_ERR_TOOLARGE;
    rc = arb__out(c, action, 0, entry_flags, (uint32_t)body_len, c->next_seq++, 1, body);
    if (rc == ARBITRO_OK) c->m_publishes_sent++;
    return rc;
}

static int arb__ask_publish(arbitro_client_t *c, uint16_t action, uint8_t entry_flags,
                            uint64_t body_len, arb_pending_t **p, uint8_t **body) {
    uint64_t len = ARB_HDR_LEN + body_len;
    if (len > c->frame_buf_size && len > ARB_SYNC_FRAME) return ARBITRO_ERR_TOOLARGE;
    return arb__ask(c, action, entry_flags, body_len, p, body);
}

static int arb__answer_publish(arbitro_client_t *c, arb_pending_t *p, uint64_t *out_seq) {
    int rc = arb__answer(c, p, out_seq);
    if (rc == ARBITRO_OK) c->m_publishes_sent++;
    if (rc == ARBITRO_ERR_BROKER) c->m_publish_errors++;
    return arb__told(rc);
}

static int arb__bad_publish(const arbitro_client_t *c, const uint8_t *subject, uint16_t subject_len,
                            const uint8_t *msg_id, uint16_t msg_id_len,
                            const uint8_t *payload, uint32_t payload_len) {
    return !c || !subject || subject_len == 0 || (msg_id_len > 0 && !msg_id) ||
           (payload_len > 0 && !payload);
}

int arbitro_publish_with_id(arbitro_client_t *c, uint32_t stream_id,
                            const uint8_t *subject, uint16_t subject_len,
                            const uint8_t *msg_id, uint16_t msg_id_len,
                            const uint8_t *payload, uint32_t payload_len) {
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, msg_id, msg_id_len, payload, payload_len))
        return ARBITRO_ERR_ARG;
    rc = arb__send_publish(c, ARB_ACT_PUBLISH, 0,
                           8 + (uint64_t)subject_len + msg_id_len + payload_len, &body);
    if (rc == ARBITRO_OK)
        arb__publish_body(body, stream_id, subject, subject_len,
                          msg_id, msg_id_len, payload, payload_len);
    return rc;
}

int arbitro_publish(arbitro_client_t *c, uint32_t stream_id,
                    const uint8_t *subject, uint16_t subject_len,
                    const uint8_t *payload, uint32_t payload_len) {
    return arbitro_publish_with_id(c, stream_id, subject, subject_len, NULL, 0,
                                   payload, payload_len);
}

int arbitro_publish_sync_with_id(arbitro_client_t *c, uint32_t stream_id,
                                 const uint8_t *subject, uint16_t subject_len,
                                 const uint8_t *msg_id, uint16_t msg_id_len,
                                 const uint8_t *payload, uint32_t payload_len,
                                 uint64_t *out_seq) {
    arb_pending_t *p;
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, msg_id, msg_id_len, payload, payload_len))
        return ARBITRO_ERR_ARG;
    rc = arb__ask_publish(c, ARB_ACT_PUBLISH, 0,
                          8 + (uint64_t)subject_len + msg_id_len + payload_len, &p, &body);
    if (rc != ARBITRO_OK) return rc;
    arb__publish_body(body, stream_id, subject, subject_len,
                      msg_id, msg_id_len, payload, payload_len);
    return arb__answer_publish(c, p, out_seq);
}

int arbitro_publish_sync(arbitro_client_t *c, uint32_t stream_id,
                         const uint8_t *subject, uint16_t subject_len,
                         const uint8_t *payload, uint32_t payload_len,
                         uint64_t *out_seq) {
    return arbitro_publish_sync_with_id(c, stream_id, subject, subject_len, NULL, 0,
                                        payload, payload_len, out_seq);
}

int arbitro_publish_wait(arbitro_client_t *c, uint32_t stream_id,
                         const uint8_t *subject, uint16_t subject_len,
                         const uint8_t *payload, uint32_t payload_len,
                         uint64_t *out_seq) {
    return arbitro_publish_sync(c, stream_id, subject, subject_len,
                                payload, payload_len, out_seq);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Subscribe                                                                  */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint8_t arb__match_kind(const uint8_t *filter, uint16_t len) {
    uint16_t i;
    if (len == 0 || (len == 1 && filter[0] == '>')) return ARB_MATCH_ALL;
    for (i = 0; i < len; i++)
        if (filter[i] == '*' || filter[i] == '>') return ARB_MATCH_PATTERN;
    return ARB_MATCH_EXACT;
}

static arb_sub_t *arb__sub_of_consumer(arbitro_client_t *c, uint32_t consumer_id) {
    int i;
    for (i = 0; i < ARB_MAX_SUBS; i++)
        if (c->subs[i].active && c->subs[i].consumer_id == consumer_id) return &c->subs[i];
    return NULL;
}

static void arb__set_fanout(arbitro_client_t *c, uint32_t consumer_id, int fanout) {
    int i;
    for (i = 0; i < ARB_MAX_SUBS; i++)
        if (c->subs[i].active && c->subs[i].consumer_id == consumer_id)
            c->subs[i].fanout = fanout;
}

/* Before the broker is asked: a message may come sooner than the reply. */
static arb_sub_t *arb__sub_open(arbitro_client_t *c, uint32_t stream_id, uint32_t consumer_id,
                                const uint8_t *filter, uint16_t filter_len,
                                arbitro_msg_cb cb, void *userdata) {
    arb_sub_t *sibling = arb__sub_of_consumer(c, consumer_id), *s = NULL;
    int i;
    for (i = 0; i < ARB_MAX_SUBS && !s; i++)
        if (!c->subs[i].active) s = &c->subs[i];
    if (!s) return NULL;
    s->fanout = sibling ? sibling->fanout : 0;
    s->consumer_id = consumer_id;
    s->sub_id = c->next_sub_id++;
    s->stream_id = stream_id;
    /* The number that the request will have. */
    s->opened_by = c->next_seq;
    s->cb = cb;
    s->ud = userdata;
    s->filter_len = filter_len;
    if (filter_len > 0) memcpy(s->filter, filter, filter_len);
    s->kind = arb__match_kind(s->filter, s->filter_len);
    s->active = 1;
    return s;
}

static arb_sub_t *arb__find_sub(arbitro_client_t *c, uint32_t sub_id) {
    int i;
    for (i = 0; i < ARB_MAX_SUBS; i++)
        if (c->subs[i].active && c->subs[i].sub_id == sub_id) return &c->subs[i];
    return NULL;
}

/* By id: the table may have changed while the broker was asked. */
static void arb__sub_close(arbitro_client_t *c, uint32_t sub_id) {
    arb_sub_t *s = arb__find_sub(c, sub_id);
    if (s) s->active = 0;
}

/* Names one subscription: the others of its consumer stay. */
static size_t arb__one_sub_body(uint8_t *buf, size_t cap, uint32_t consumer_id, uint32_t sub_id) {
    arb_json_t j;
    arb__json_begin(&j, buf, cap);
    arb__json_field_u32(&j, "consumer_id", consumer_id);
    arb__json_field_u32(&j, "subscription_id", sub_id);
    return arb__json_end(&j);
}

/* A subscribe that was given up may still be opened: the broker would deliver to nobody. */
static void arb__sub_give_up(arbitro_client_t *c, uint32_t consumer_id, uint32_t sub_id) {
    uint8_t text[96], *body;
    size_t len = arb__one_sub_body(text, sizeof(text), consumer_id, sub_id);
    arb__sub_close(c, sub_id);
    if (arb__out(c, ARB_ACT_UNSUBSCRIBE, 0, 0, (uint32_t)len, c->next_seq++, 0, &body) == ARBITRO_OK)
        memcpy(body, text, len);
}

static void arb__json_sub(arb_json_t *j, const arb_sub_t *s) {
    arb__json_field_u32(j, "consumer_id", s->consumer_id);
    arb__json_field_u32(j, "subscription_id", s->sub_id);
    arb__json_key(j, "filters");
    arb__json_array_begin(j);
    if (s->filter_len > 0) arb__json_bytes(j, s->filter, s->filter_len);
    arb__json_array_end(j);
}

/* A filter takes up to four characters a byte. */
#define ARB_SUB_BODY (ARBITRO_MAX_SUBJECT_LEN * 4 + 128)

static size_t arb__sub_body(uint8_t *buf, size_t cap, const arb_sub_t *s) {
    arb_json_t j;
    arb__json_begin(&j, buf, cap);
    arb__json_sub(&j, s);
    return arb__json_end(&j);
}

static int arb__bad_filter(const uint8_t *filter, uint16_t filter_len) {
    return filter_len > ARBITRO_MAX_SUBJECT_LEN || (filter_len > 0 && !filter);
}

int arbitro_subscribe_filter(arbitro_client_t *c, uint32_t stream_id,
                             uint32_t consumer_id,
                             const uint8_t *filter, uint16_t filter_len,
                             arbitro_msg_cb cb, void *userdata) {
    uint8_t body[ARB_SUB_BODY];
    arb_sub_t *s;
    uint64_t reply = 0;
    uint32_t sub_id;
    int rc;
    if (!c || !cb || (filter && arb__bad_filter(filter, filter_len))) return ARBITRO_ERR_ARG;
    if (!filter) filter_len = 0;
    s = arb__sub_open(c, stream_id, consumer_id, filter, filter_len, cb, userdata);
    if (!s) return ARBITRO_ERR_NOMEM;
    sub_id = s->sub_id;
    rc = arb__request_take(c, ARB_ACT_SUBSCRIBE, body, arb__sub_body(body, sizeof(body), s),
                           NULL, NULL, &reply);
    if (rc == ARBITRO_OK) arb__set_fanout(c, consumer_id, (reply & ARB_REP_FANOUT) != 0);
    else if (rc == ARBITRO_ERR_TIMEOUT) arb__sub_give_up(c, consumer_id, sub_id);
    else if (rc != ARB_GONE) arb__sub_close(c, sub_id);
    return arb__told(rc);
}

int arbitro_subscribe(arbitro_client_t *c, uint32_t stream_id,
                      uint32_t consumer_id, arbitro_msg_cb cb, void *userdata) {
    return arbitro_subscribe_filter(c, stream_id, consumer_id, NULL, 0, cb, userdata);
}

typedef struct {
    arbitro_sub_result_t *results;
    uint16_t count;
    uint32_t consumer_id;
    uint16_t refused;
    int      fanout;
} arb_sub_batch_t;

/* The digits from `s` on. */
static uint32_t arb__digits(const uint8_t *s, const uint8_t *end) {
    uint32_t v = 0;
    for (; s < end && *s >= '0' && *s <= '9'; s++) v = v * 10 + (uint32_t)(*s - '0');
    return v;
}

static const uint8_t *arb__after(const uint8_t *s, const uint8_t *end, const char *key) {
    size_t n = strlen(key);
    for (; (size_t)(end - s) >= n; s++)
        if (memcmp(s, key, n) == 0) return s + n;
    return NULL;
}

static int arb__bad_entries(const arbitro_sub_entry_t *entries, uint16_t count) {
    uint16_t n;
    for (n = 0; n < count; n++)
        if (!entries[n].cb || (entries[n].filter &&
                               arb__bad_filter(entries[n].filter, entries[n].filter_len)))
            return 1;
    return 0;
}

/* `{"ok":..,"errors":[{"subscription_id":N,"code":N}..],"fanout_consumers":[N..]}`: only refusals are named. */
static void arb__take_sub_batch(void *ctx, const uint8_t *body, uint32_t len) {
    arb_sub_batch_t *b = (arb_sub_batch_t *)ctx;
    const uint8_t *end = body + len, *s = body;
    const uint8_t *fanout = arb__after(body, end, "\"fanout_consumers\":[");
    while ((s = arb__after(s, end, "\"subscription_id\":")) != NULL) {
        const uint8_t *code = arb__after(s, end, "\"code\":");
        uint32_t id = arb__digits(s, end);
        uint16_t i;
        for (i = 0; i < b->count && code; i++) {
            if (b->results[i].sub_id != id) continue;
            b->results[i].code = (uint16_t)arb__digits(code, end);
            b->refused = b->results[i].code;
        }
    }
    while (fanout && fanout < end && *fanout != ']') {
        if (arb__digits(fanout, end) == b->consumer_id) b->fanout = 1;
        while (fanout < end && *fanout >= '0' && *fanout <= '9') fanout++;
        while (fanout < end && (*fanout == ',' || *fanout == ' ')) fanout++;
        if (fanout < end && *fanout != ']' && (*fanout < '0' || *fanout > '9')) break;
    }
}

static size_t arb__sub_batch_body(uint8_t *buf, size_t cap, const arbitro_client_t *c,
                                  const arbitro_sub_result_t *opened, uint16_t count) {
    arb_json_t j;
    uint16_t n;
    int i;
    arb__json_begin(&j, buf, cap);
    arb__json_key(&j, "entries");
    arb__json_array_begin(&j);
    for (n = 0; n < count; n++) {
        for (i = 0; i < ARB_MAX_SUBS; i++) {
            if (!c->subs[i].active || c->subs[i].sub_id != opened[n].sub_id) continue;
            arb__json_obj_begin(&j);
            arb__json_sub(&j, &c->subs[i]);
            arb__json_obj_end(&j);
        }
    }
    arb__json_array_end(&j);
    return arb__json_end(&j);
}

/* All of them or none: half a batch would leave the caller guessing which half. */
static int arb__sub_batch_open(arbitro_client_t *c, uint32_t stream_id, uint32_t consumer_id,
                               const arbitro_sub_entry_t *entries, uint16_t count,
                               arbitro_sub_result_t *opened) {
    uint16_t n, i;
    for (n = 0; n < count; n++) {
        const arbitro_sub_entry_t *e = &entries[n];
        arb_sub_t *s = arb__sub_open(c, stream_id, consumer_id, e->filter,
                                     e->filter ? e->filter_len : 0, e->cb, e->userdata);
        if (!s) {
            for (i = 0; i < n; i++) arb__sub_close(c, opened[i].sub_id);
            return ARBITRO_ERR_NOMEM;
        }
        opened[n].sub_id = s->sub_id;
        opened[n].code = 0;
    }
    return ARBITRO_OK;
}

int arbitro_subscribe_batch(arbitro_client_t *c, uint32_t stream_id,
                            uint32_t consumer_id,
                            const arbitro_sub_entry_t *entries, uint16_t count,
                            arbitro_sub_result_t *results) {
    arbitro_sub_result_t opened[ARB_MAX_SUBS];
    arb_sub_batch_t reply;
    uint8_t *body;
    size_t cap;
    uint16_t n;
    int rc;
    if (!c || !entries || count == 0 || arb__bad_entries(entries, count)) return ARBITRO_ERR_ARG;
    if (count > ARB_MAX_SUBS) return ARBITRO_ERR_NOMEM;
    cap = 64 + (size_t)count * ARB_SUB_BODY;
    body = (uint8_t *)malloc(cap);
    if (!body) return ARBITRO_ERR_NOMEM;
    rc = arb__sub_batch_open(c, stream_id, consumer_id, entries, count, opened);
    if (rc != ARBITRO_OK) { free(body); return rc; }
    memset(&reply, 0, sizeof(reply));
    reply.results = opened;
    reply.count = count;
    reply.consumer_id = consumer_id;
    rc = arb__request_take(c, ARB_ACT_SUBSCRIBE_BATCH, body,
                           arb__sub_batch_body(body, cap, c, opened, count),
                           arb__take_sub_batch, &reply, NULL);
    free(body);
    if (rc == ARB_GONE) return ARBITRO_ERR_CLOSED;
    if (rc == ARBITRO_OK) arb__set_fanout(c, consumer_id, reply.fanout);
    for (n = 0; n < count; n++) {
        if (rc == ARBITRO_ERR_TIMEOUT) arb__sub_give_up(c, consumer_id, opened[n].sub_id);
        else if (rc != ARBITRO_OK || opened[n].code != 0) arb__sub_close(c, opened[n].sub_id);
    }
    if (rc != ARBITRO_OK) return rc;
    if (results) memcpy(results, opened, count * sizeof(*results));
    if (!reply.refused) return ARBITRO_OK;
    c->errcode = reply.refused;
    return ARBITRO_ERR_BROKER;
}

/* Never emit an empty group: the broker rejects it. */
static const char *arb__group_or_default(const char *group, const char *name,
                                         const char *stream) {
    if (group && group[0]) return group;
    if (name && name[0]) return name;
    return stream;
}

int arbitro_queue_subscribe(arbitro_client_t *c, const char *stream,
                            const arbitro_queue_cfg_t *cfg,
                            arbitro_msg_cb cb, void *userdata) {
    arbitro_queue_cfg_t defaults;
    arbitro_consumer_cfg_t ccfg;
    uint32_t stream_id = 0, consumer_id = 0;
    size_t filter_len;
    int rc;

    if (!c || !stream || !stream[0] || !cb) return ARBITRO_ERR_ARG;
    memset(&defaults, 0, sizeof(defaults));
    if (!cfg) cfg = &defaults;
    /* Before creating: a filter refused later would leave a durable consumer nobody reads. */
    filter_len = cfg->filter ? strlen(cfg->filter) : 0;
    if (filter_len > ARBITRO_MAX_SUBJECT_LEN) return ARBITRO_ERR_ARG;

    /* One name for both, so that two workers can not disagree about the consumer. */
    memset(&ccfg, 0, sizeof(ccfg));
    ccfg.name = ccfg.group = arb__group_or_default(cfg->group, NULL, stream);
    ccfg.ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg.ack_wait_ms = cfg->ack_wait_ms;
    ccfg.max_inflight = cfg->max_inflight;
    ccfg.deliver_policy = cfg->deliver_policy;
    ccfg.start_seq = cfg->start_seq;
    ccfg.subject_limits = cfg->subject_limits;
    ccfg.subject_limit_count = cfg->subject_limit_count;

    rc = arbitro_consumer_create(c, stream, &ccfg, &consumer_id);
    if (rc != ARBITRO_OK) return rc;
    rc = arbitro_resolve_stream_id(c, stream, &stream_id);
    if (rc != ARBITRO_OK) return rc;
    return arbitro_subscribe_filter(c, stream_id, consumer_id,
                                    (const uint8_t *)cfg->filter,
                                    (uint16_t)filter_len, cb, userdata);
}

int arbitro_unsubscribe(arbitro_client_t *c, uint32_t consumer_id) {
    uint8_t body[64];
    int i;
    if (!c) return ARBITRO_ERR_ARG;
    /* Whatever the broker answers: the application is done with these. */
    for (i = 0; i < ARB_MAX_SUBS; i++)
        if (c->subs[i].consumer_id == consumer_id) c->subs[i].active = 0;
    return arb__request(c, ARB_ACT_UNSUBSCRIBE, body,
                        arb__consumer_id_body(body, sizeof(body), consumer_id), NULL);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Ack / Nack (hot path)                                                      */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define ARB_SETTLE_FIXED 8
#define ARB_SETTLE_ENTRY 16

static int arb__batch_takes(const arbitro_client_t *c, uint16_t action, uint32_t consumer_id) {
    const uint8_t *b;
    if (c->wr_batch == ARB_NO_BATCH || c->wr_batch < c->wr_off + c->wr_fixed ||
        c->wr_len + ARB_SETTLE_ENTRY > c->wr_cap)
        return 0;
    b = c->wr_buf + c->wr_batch;
    return arb__get_u16(b) == action &&
           arb__get_u32(b + ARB_HDR_LEN) == consumer_id &&
           arb__get_u32(b + ARB_HDR_LEN + 4) < ARBITRO_ACK_BATCH_MAX;
}

static void arb__settle_entry(uint8_t *e, const arbitro_msg_t *msg, uint32_t delay_ms) {
    arb__put_u64(e + 0, msg->seq);
    arb__put_u32(e + 8, msg->sub_id);
    arb__put_u32(e + 12, delay_ms);
}

/* Acks and nacks in a row share a frame, and never wait: the order of the calls stays. */
static int arb__settle(const arbitro_msg_t *msg, uint16_t action, uint32_t delay_ms) {
    arbitro_client_t *c = msg->client;
    uint8_t *e;
    uint32_t count = 1;
    if (arb__batch_takes(c, action, msg->consumer_id)) {
        uint8_t *b = c->wr_buf + c->wr_batch;
        if (c->ended) return c->ended;
        count = arb__get_u32(b + ARB_HDR_LEN + 4) + 1;
        arb__put_u32(b + 4, ARB_SETTLE_FIXED + count * ARB_SETTLE_ENTRY);
        arb__put_u32(b + ARB_HDR_LEN + 4, count);
        e = c->wr_buf + c->wr_len;
        c->wr_len += ARB_SETTLE_ENTRY;
    } else {
        int rc = arb__out(c, action, 0, 0, ARB_SETTLE_FIXED + ARB_SETTLE_ENTRY,
                          c->next_seq++, 0, &e);
        if (rc != ARBITRO_OK) return rc;
        c->wr_batch = c->wr_len - (ARB_HDR_LEN + ARB_SETTLE_FIXED + ARB_SETTLE_ENTRY);
        arb__put_u32(e, msg->consumer_id);
        arb__put_u32(e + 4, 1);
        e += ARB_SETTLE_FIXED;
    }
    arb__settle_entry(e, msg, delay_ms);
    /* Long before the frame of messages is worked off; an error is met again by the next turn. */
    if (count == ARBITRO_ACK_BATCH_MAX && c->connected) (void)arb__send_some(c);
    return ARBITRO_OK;
}

int arbitro_msg_ack(arbitro_msg_t *msg) {
    int rc;
    if (!msg || !msg->client) return ARBITRO_ERR_ARG;
    rc = arb__settle(msg, ARB_ACT_BATCH_ACK, 0);
    if (rc != ARBITRO_OK) return rc;
    msg->client->m_acks_sent++;
    if (msg->client->wr_len > 0) msg->client->wr_acks++;
    return ARBITRO_OK;
}

int arbitro_msg_ack_sync(arbitro_msg_t *msg, int *out_taken) {
    arbitro_client_t *c;
    arb_pending_t *p;
    uint64_t in_flight = 0;
    uint8_t *b;
    int rc;
    if (!msg || !msg->client) return ARBITRO_ERR_ARG;
    c = msg->client;
    rc = arb__ask(c, ARB_ACT_BATCH_ACK, 0, ARB_SETTLE_FIXED + ARB_SETTLE_ENTRY, &p, &b);
    if (rc != ARBITRO_OK) return rc;
    arb__put_u32(b, msg->consumer_id);
    arb__put_u32(b + 4, 1);
    arb__settle_entry(b + ARB_SETTLE_FIXED, msg, 0);
    c->m_acks_sent++;
    rc = arb__answer(c, p, &in_flight);
    if (rc == ARBITRO_OK && out_taken) *out_taken = in_flight > 0;
    return arb__told(rc);
}

int arbitro_msg_nack_delay(arbitro_msg_t *msg, uint32_t delay_ms) {
    int rc;
    if (!msg || !msg->client) return ARBITRO_ERR_ARG;
    rc = arb__settle(msg, ARB_ACT_BATCH_NACK, delay_ms);
    if (rc == ARBITRO_OK) msg->client->m_nacks_sent++;
    return rc;
}

int arbitro_msg_nack(arbitro_msg_t *msg) {
    return arbitro_msg_nack_delay(msg, 0);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Deliver dispatch (hot path, zero copy)                                     */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* `*` is one token, `>` one or more at the end: `orders.>` does not match `orders`. */
static int arb__pattern_match(const uint8_t *pat, uint16_t plen,
                              const uint8_t *subj, uint16_t slen) {
    uint16_t p = 0, s = 0;

    while (p < plen) {
        uint16_t pe = p, se = s;
        while (pe < plen && pat[pe] != '.') pe++;

        if (pe - p == 1 && pat[p] == '>') return s < slen;

        while (se < slen && subj[se] != '.') se++;
        if (s >= slen) return 0;

        if (!(pe - p == 1 && pat[p] == '*')) {
            if (pe - p != se - s) return 0;
            if (memcmp(pat + p, subj + s, (size_t)(pe - p)) != 0) return 0;
        }
        p = (pe < plen) ? pe + 1 : pe;
        s = (se < slen) ? se + 1 : se;
        if (p >= plen && se < slen) return 0;
    }
    return s >= slen;
}

static int arb__accepts(const arb_sub_t *sub, const uint8_t *subj, uint16_t slen) {
    switch (sub->kind) {
    case ARB_MATCH_ALL:   return 1;
    case ARB_MATCH_EXACT: return sub->filter_len == slen &&
                                 memcmp(sub->filter, subj, slen) == 0;
    default:              return arb__pattern_match(sub->filter, sub->filter_len,
                                                    subj, slen);
    }
}

/* A queue names the one subscription it picked. A fanout sends one copy per connection for all of the consumer. */
static void arb__deliver(arbitro_client_t *c, arbitro_msg_t *msg) {
    arb_sub_t *picked = arb__find_sub(c, msg->sub_id);
    uint32_t consumer_id;
    int i;
    if (!picked) return;
    c->m_deliveries_recv++;
    if (!picked->fanout) {
        picked->cb(msg, picked->ud);
        return;
    }
    consumer_id = picked->consumer_id;
    for (i = 0; i < ARB_MAX_SUBS && !c->closed_in_callback; i++) {
        arb_sub_t *s = &c->subs[i];
        if (!s->active || s->consumer_id != consumer_id) continue;
        if (!arb__accepts(s, msg->subject, msg->subject_len)) continue;
        msg->sub_id = s->sub_id;
        s->cb(msg, s->ud);
    }
}

static int arb__dispatch_deliver_single(arbitro_client_t *c, uint64_t deliver_seq,
                                        const uint8_t *body, uint32_t body_len) {
    arbitro_msg_t msg;
    uint32_t payload_off;

    if (body_len < 12) return ARBITRO_ERR_PROTOCOL;
    msg.subject_len = arb__get_u16(body + 8);
    payload_off = 12 + (uint32_t)msg.subject_len;
    if (payload_off > body_len) return ARBITRO_ERR_PROTOCOL;

    msg.client       = c;
    msg.subject      = body + 12;
    msg.reply_to     = body + payload_off;
    msg.reply_len    = 0;
    msg.data         = body + payload_off;
    msg.data_len     = body_len - payload_off;
    msg.seq          = deliver_seq;
    msg.consumer_id  = arb__get_u32(body + 0);
    msg.sub_id       = arb__get_u32(body + 4);
    arb__deliver(c, &msg);
    return ARBITRO_OK;
}

/* Reads the entry at `*off` and goes on to the next one. */
static int arb__entry(arbitro_client_t *c, const uint8_t *body, uint32_t body_len,
                      uint32_t *off, arbitro_msg_t *msg) {
    const uint8_t *e = body + *off;
    uint32_t left = body_len - *off, data_len;

    if (left < 24u) return ARBITRO_ERR_PROTOCOL;
    data_len = arb__get_u32(e + 16);
    /* A difference, not a sum: 24 + data_len wraps for a length that lies. */
    if (data_len > left - 24u) return ARBITRO_ERR_PROTOCOL;
    msg->subject_len = arb__get_u16(e + 12);
    msg->reply_len   = arb__get_u16(e + 14);
    if ((uint32_t)msg->subject_len + msg->reply_len > data_len) return ARBITRO_ERR_PROTOCOL;

    msg->client      = c;
    msg->consumer_id = arb__get_u32(e);
    msg->seq         = arb__get_u64(e + 4);
    msg->sub_id      = arb__get_u32(e + 20);
    msg->subject     = e + 24;
    msg->reply_to    = msg->subject + msg->subject_len;
    msg->data        = msg->reply_to + msg->reply_len;
    msg->data_len    = data_len - msg->subject_len - msg->reply_len;
    *off += 24u + data_len;
    return ARBITRO_OK;
}

static int arb__dispatch_batch_body(arbitro_client_t *c,
                                    const uint8_t *body, uint32_t body_len) {
    uint16_t count, i;
    uint32_t off = 4;

    if (body_len < 4) return ARBITRO_ERR_PROTOCOL;
    count = arb__get_u16(body);
    for (i = 0; i < count && !c->closed_in_callback; i++) {
        arbitro_msg_t msg;
        int rc = arb__entry(c, body, body_len, &off, &msg);
        if (rc != ARBITRO_OK) return rc;
        arb__deliver(c, &msg);
    }
    return ARBITRO_OK;
}

static void arb__svc_on_reply(arbitro_msg_t *msg, void *ud);

/* The replies to our own calls are taken out of a batch that has to wait: a callback may be waiting for one. */
static int arb__take_replies(arbitro_client_t *c, uint8_t *frame, size_t *len) {
    uint8_t *body = frame + ARB_HDR_LEN;
    uint32_t body_len = (uint32_t)(*len - ARB_HDR_LEN), off = 4, keep = 4;
    uint16_t count, i, kept = 0;

    if (body_len < 4) return ARBITRO_ERR_PROTOCOL;
    count = arb__get_u16(body);
    for (i = 0; i < count; i++) {
        uint32_t at = off;
        arbitro_msg_t msg;
        arb_sub_t *s;
        int rc = arb__entry(c, body, body_len, &off, &msg);
        if (rc != ARBITRO_OK) return rc;
        s = arb__find_sub(c, msg.sub_id);
        if (s && s->cb == arb__svc_on_reply) {
            arb__deliver(c, &msg);
            continue;
        }
        if (keep != at) memmove(body + keep, body + at, off - at);
        keep += off - at;
        kept++;
    }
    arb__put_u16(body, kept);
    arb__put_u32(frame + 8, keep);
    *len = kept ? ARB_HDR_LEN + (size_t)keep : 0;
    return ARBITRO_OK;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Stream management (cold path)                                              */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int arb__bad_name(const char *name) {
    return !name || !name[0] || strlen(name) >= 64;
}

int arbitro_stream_create(arbitro_client_t *c, const char *name,
                          const arbitro_stream_cfg_t *cfg,
                          uint32_t *out_stream_id) {
    uint8_t body[2048];
    arb_json_t j;
    uint64_t id = 0;
    int rc;
    if (!c || !cfg || arb__bad_name(name)) return ARBITRO_ERR_ARG;

    arb__json_begin(&j, body, sizeof(body));
    arb__json_field_text(&j, "name", name);
    arb__json_field_text(&j, "filter", cfg->subject_filter);
    arb__json_field_u64(&j, "max_msgs", cfg->max_msgs);
    arb__json_field_u64(&j, "max_bytes", cfg->max_bytes);
    arb__json_field_u64(&j, "max_age_secs", cfg->max_age_ms / 1000 + (cfg->max_age_ms % 1000 != 0));
    arb__json_field_u32(&j, "replicas", cfg->replicas);
    arb__json_field_u32(&j, "journal_kind", (uint32_t)cfg->journal);
    arb__json_field_u32(&j, "retention", 0);
    arb__json_field_u32(&j, "discard", 0);
    arb__json_field_u32(&j, "idempotency_window_ms", (uint32_t)cfg->idempotency_window_ms);
    rc = arb__request(c, ARB_ACT_CREATE_STREAM, body, arb__json_end(&j), &id);
    if (rc == ARBITRO_OK && out_stream_id) *out_stream_id = (uint32_t)id;
    return rc;
}

int arbitro_stream_delete(arbitro_client_t *c, const char *name, int keep_data) {
    uint8_t body[1536];
    if (!c || !name || !name[0] || keep_data) return ARBITRO_ERR_ARG;
    return arb__request(c, ARB_ACT_DELETE_STREAM, body,
                        arb__name_body(body, sizeof(body), name), NULL);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Consumer management (cold path)                                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint32_t arb__window(const arbitro_consumer_cfg_t *cfg) {
    /* 0 was no limit up to broker 0.8.0: with acks it is never sent. */
    if (cfg->max_inflight == 0 && cfg->ack_policy != ARBITRO_ACK_NONE)
        return ARBITRO_DEFAULT_MAX_INFLIGHT;
    /* A u16 on the wire: a larger one comes back as an InternalError that says nothing. */
    return cfg->max_inflight > 0xFFFF ? 0xFFFF : cfg->max_inflight;
}

static size_t arb__consumer_body(uint8_t *buf, size_t cap, uint32_t stream_id,
                                 const char *stream,
                                 const arbitro_consumer_cfg_t *cfg) {
    arb_json_t j;
    uint32_t i;

    arb__json_begin(&j, buf, cap);
    arb__json_field_u32(&j, "stream_id", stream_id);
    arb__json_field_text(&j, "name", cfg->name);
    arb__json_field_text(&j, "group", arb__group_or_default(cfg->group, cfg->name, stream));
    arb__json_field_text(&j, "subject", cfg->filter);
    arb__json_field_u32(&j, "max_inflight", arb__window(cfg));
    arb__json_field_u32(&j, "ack_policy", (uint32_t)cfg->ack_policy);
    arb__json_field_u32(&j, "deliver_policy", (uint32_t)cfg->deliver_policy);
    /* 0 is fanout on the wire, and a queue in a zero-initialised config. */
    arb__json_field_u32(&j, "deliver_mode", cfg->fanout ? 0u : 1u);
    arb__json_field_u32(&j, "ack_wait_ms", cfg->ack_wait_ms);
    arb__json_field_u64(&j, "start_seq", cfg->start_seq);
    arb__json_key(&j, "subject_limits");
    arb__json_array_begin(&j);
    for (i = 0; i < cfg->subject_limit_count; i++) {
        arb__json_obj_begin(&j);
        arb__json_key(&j, "pattern");
        arb__json_bytes(&j, cfg->subject_limits[i].pattern,
                        cfg->subject_limits[i].pattern_len);
        arb__json_field_u32(&j, "limit", cfg->subject_limits[i].limit);
        arb__json_obj_end(&j);
    }
    arb__json_array_end(&j);
    return arb__json_end(&j);
}

int arbitro_consumer_create(arbitro_client_t *c, const char *stream,
                            const arbitro_consumer_cfg_t *cfg,
                            uint32_t *out_consumer_id) {
    uint8_t body[4096];
    uint32_t stream_id;
    uint64_t id = 0;
    int rc;

    if (!c || arb__bad_name(stream)) return ARBITRO_ERR_ARG;
    if (!cfg || !cfg->name || (cfg->subject_limit_count > 0 && !cfg->subject_limits))
        return ARBITRO_ERR_ARG;
    rc = arbitro_resolve_stream_id(c, stream, &stream_id);
    if (rc != ARBITRO_OK) return rc;
    rc = arb__request(c, ARB_ACT_CREATE_CONSUMER, body,
                      arb__consumer_body(body, sizeof(body), stream_id, stream, cfg), &id);
    if (rc == ARBITRO_OK && out_consumer_id) *out_consumer_id = (uint32_t)id;
    return rc;
}

static int arb__consumer_id_op(arbitro_client_t *c, const char *stream,
                               const char *consumer, uint16_t action) {
    uint8_t body[64];
    arbitro_consumer_info_t info = {0};
    int rc = arbitro_consumer_info(c, stream, consumer, &info);
    if (rc != ARBITRO_OK) return rc;
    return arb__request(c, action, body,
                        arb__consumer_id_body(body, sizeof(body), info.consumer_id), NULL);
}

int arbitro_consumer_delete(arbitro_client_t *c, const char *stream,
                            const char *consumer) {
    return arb__consumer_id_op(c, stream, consumer, ARB_ACT_DELETE_CONSUMER);
}

int arbitro_pause_consumer(arbitro_client_t *c, const char *stream,
                           const char *consumer) {
    return arb__consumer_id_op(c, stream, consumer, ARB_ACT_PAUSE_CONSUMER);
}

int arbitro_resume_consumer(arbitro_client_t *c, const char *stream,
                            const char *consumer) {
    return arb__consumer_id_op(c, stream, consumer, ARB_ACT_RESUME_CONSUMER);
}

int arbitro_get_pending(arbitro_client_t *c, uint32_t consumer_id,
                        uint64_t *out_pending) {
    uint8_t body[64];
    if (!c || !out_pending) return ARBITRO_ERR_ARG;
    return arb__request(c, ARB_ACT_CONSUMER_STATS, body,
                        arb__consumer_id_body(body, sizeof(body), consumer_id), out_pending);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Cron (cold path — registry + CronFire/CronAck dispatch)                    */
/* ═══════════════════════════════════════════════════════════════════════════ */

static arb_cron_t *arb__cron_find(arbitro_client_t *c,
                                  const uint8_t *name, uint16_t name_len) {
    int i;
    for (i = 0; i < ARB_MAX_CRONS; i++) {
        if (c->crons[i].active && c->crons[i].name_len == name_len &&
            memcmp(c->crons[i].name, name, name_len) == 0)
            return &c->crons[i];
    }
    return NULL;
}

static arb_cron_t *arb__cron_alloc(arbitro_client_t *c) {
    int i;
    for (i = 0; i < ARB_MAX_CRONS; i++)
        if (!c->crons[i].active) return &c->crons[i];
    return NULL;
}

static size_t arb__cron_body(uint8_t *buf, size_t cap, const char *name,
                             const char *expr, const char *tz) {
    arb_json_t j;
    arb__json_begin(&j, buf, cap);
    arb__json_key(&j, "name");
    arb__json_str(&j, name);
    arb__json_key(&j, "every");
    arb__json_str(&j, expr);
    if (tz && tz[0]) {
        arb__json_key(&j, "tz");
        arb__json_str(&j, tz);
    }
    /* 0 is the default of the broker. */
    arb__json_field_u32(&j, "timeout_ms", 0);
    arb__json_key(&j, "overlap");
    arb__json_bool(&j, 0);
    return arb__json_end(&j);
}

#define ARB_CRON_BODY 2048

int arbitro_cron_create(arbitro_client_t *c, const char *name,
                        const char *cron_expr, const char *tz,
                        arbitro_cron_cb cb, void *user) {
    uint8_t body[ARB_CRON_BODY];
    arb_cron_t *slot, before;
    size_t nlen;
    int rc;

    if (!c || !name || !name[0] || !cron_expr || !cron_expr[0] || !cb)
        return ARBITRO_ERR_ARG;
    nlen = strlen(name);
    if (nlen >= ARB_CRON_NAME_MAX || strlen(cron_expr) >= ARB_CRON_EXPR_MAX ||
        (tz && strlen(tz) >= ARB_CRON_TZ_MAX))
        return ARBITRO_ERR_ARG;
    slot = arb__cron_find(c, (const uint8_t *)name, (uint16_t)nlen);
    if (!slot) slot = arb__cron_alloc(c);
    if (!slot) return ARBITRO_ERR_NOMEM;

    before = *slot;
    memcpy(slot->name, name, nlen + 1);
    slot->name_len = (uint16_t)nlen;
    snprintf(slot->expr, sizeof(slot->expr), "%s", cron_expr);
    snprintf(slot->tz, sizeof(slot->tz), "%s", tz ? tz : "");
    slot->cb = cb;
    slot->ud = user;
    slot->opened_by = c->next_seq;
    /* Now: it may fire before the reply is here. */
    slot->active = 1;
    rc = arb__request_take(c, ARB_ACT_CREATE_CRON, body,
                           arb__cron_body(body, sizeof(body), name, cron_expr, tz),
                           NULL, NULL, NULL);
    if (rc != ARBITRO_OK && rc != ARB_GONE) *slot = before;
    return arb__told(rc);
}

int arbitro_cron_delete(arbitro_client_t *c, const char *name) {
    arb_cron_t *slot;
    int rc;
    if (!c || !name || !name[0]) return ARBITRO_ERR_ARG;
    rc = arb__request(c, ARB_ACT_DELETE_CRON, (const uint8_t *)name, strlen(name), NULL);
    if (rc != ARBITRO_OK) return rc;
    slot = arb__cron_find(c, (const uint8_t *)name, (uint16_t)strlen(name));
    if (slot) slot->active = 0;
    return rc;
}

static void arb__cron_ack_body(uint8_t *body, const uint8_t *name, uint16_t name_len, int ok) {
    arb__put_u16(body, name_len);
    body[2] = ok ? 0 : 1;
    memcpy(body + 3, name, name_len);
}

static int arb__dispatch_cron_fire(arbitro_client_t *c,
                                   const uint8_t *body, uint32_t body_len) {
    arbitro_cron_fire_t fire;
    arb_cron_t *slot;
    uint8_t *ack;
    int rc, ok = 0;

    if (body_len < ARB_CRON_FIRE_FIXED) return ARBITRO_ERR_PROTOCOL;
    fire.name_len = arb__get_u16(body);
    if (fire.name_len > body_len - ARB_CRON_FIRE_FIXED) return ARBITRO_ERR_PROTOCOL;
    fire.name         = body + ARB_CRON_FIRE_FIXED;
    fire.fire_time_ms = arb__get_u64(body + 2);
    fire.fire_count   = arb__get_u64(body + 10);

    slot = arb__cron_find(c, fire.name, fire.name_len);
    if (slot) ok = slot->cb(&fire, slot->ud) == 0;
    /* The broker holds the next fire back until it hears of this one. */
    rc = arb__out(c, ARB_ACT_CRON_ACK, 0, 0, 3u + fire.name_len, c->next_seq++, 0, &ack);
    if (rc == ARBITRO_OK) arb__cron_ack_body(ack, fire.name, fire.name_len, ok);
    return ARBITRO_OK;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Purge / Drain / DeleteMessage                                              */
/* ═══════════════════════════════════════════════════════════════════════════ */

int arbitro_stream_purge(arbitro_client_t *c, const char *name,
                         uint64_t *out_purged) {
    uint8_t body[1536];
    if (!c || !name) return ARBITRO_ERR_ARG;
    return arb__request(c, ARB_ACT_PURGE_STREAM, body,
                        arb__name_body(body, sizeof(body), name), out_purged);
}

int arbitro_subject_drain(arbitro_client_t *c, const char *stream,
                          const char *subject_pattern, uint64_t *out_drained) {
    uint8_t body[2560];
    arb_json_t j;
    if (!c || !stream || !subject_pattern) return ARBITRO_ERR_ARG;
    arb__json_begin(&j, body, sizeof(body));
    arb__json_field_text(&j, "name", stream);
    arb__json_field_text(&j, "subject", subject_pattern);
    return arb__request(c, ARB_ACT_DRAIN_SUBJECT, body, arb__json_end(&j), out_drained);
}

int arbitro_message_delete(arbitro_client_t *c, const char *stream, uint64_t seq) {
    uint8_t body[1536];
    arb_json_t j;
    if (!c || !stream) return ARBITRO_ERR_ARG;
    arb__json_begin(&j, body, sizeof(body));
    arb__json_field_text(&j, "name", stream);
    arb__json_field_u64(&j, "seq", seq);
    return arb__request(c, ARB_ACT_DELETE_MESSAGE, body, arb__json_end(&j), NULL);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Reply-to codec + msg_reply                                                 */
/* ═══════════════════════════════════════════════════════════════════════════ */

static int arb__replyto_encode(uint8_t *dst, size_t dst_cap,
                               uint32_t stream_id,
                               const uint8_t *subject, uint16_t subject_len,
                               uint32_t *out_len) {
    if (dst_cap < (size_t)5 + subject_len) return ARBITRO_ERR_TOOLARGE;
    dst[0] = 0xFF;
    arb__put_u32(dst + 1, stream_id);
    memcpy(dst + 5, subject, subject_len);
    if (out_len) *out_len = 5 + subject_len;
    return ARBITRO_OK;
}

static int arb__replyto_decode(const uint8_t *src, uint16_t len,
                               uint32_t *out_stream_id,
                               const uint8_t **out_subject,
                               uint16_t *out_subject_len) {
    if (len < 5 || src[0] != 0xFF)
        return ARBITRO_ERR_PROTOCOL;
    *out_stream_id  = arb__get_u32(src + 1);
    *out_subject    = src + 5;
    *out_subject_len = len - 5;
    return ARBITRO_OK;
}

int arbitro_msg_reply(arbitro_msg_t *msg, const uint8_t *payload,
                      uint32_t payload_len) {
    uint32_t reply_stream_id;
    const uint8_t *reply_subject;
    uint16_t reply_subject_len;
    int rc;

    if (!msg) return ARBITRO_ERR_ARG;
    if (msg->reply_len == 0)
        return ARBITRO_ERR_STATE;

    rc = arb__replyto_decode(msg->reply_to, msg->reply_len,
                             &reply_stream_id, &reply_subject, &reply_subject_len);
    if (rc != ARBITRO_OK) return rc;

    return arbitro_publish(msg->client, reply_stream_id,
                           reply_subject, reply_subject_len,
                           payload, payload_len);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Message copy                                                               */
/* ═══════════════════════════════════════════════════════════════════════════ */

int arbitro_msg_copy(const arbitro_msg_t *msg, arbitro_msg_owned_t *out) {
    size_t total;
    uint8_t *buf;

    if (!msg || !out) return ARBITRO_ERR_ARG;

    total = (size_t)msg->subject_len + msg->reply_len + msg->data_len;
    /* malloc(0) may return NULL, which is no error for an empty message. */
    buf = (uint8_t *)malloc(total ? total : 1);
    if (!buf) return ARBITRO_ERR_NOMEM;

    if (msg->subject_len)
        memcpy(buf, msg->subject, msg->subject_len);
    if (msg->reply_len)
        memcpy(buf + msg->subject_len, msg->reply_to, msg->reply_len);
    if (msg->data_len)
        memcpy(buf + msg->subject_len + msg->reply_len, msg->data, msg->data_len);

    out->buf          = buf;
    out->subject_len  = msg->subject_len;
    out->reply_len    = msg->reply_len;
    out->data_len     = msg->data_len;
    out->seq          = msg->seq;
    out->consumer_id  = msg->consumer_id;
    out->sub_id = msg->sub_id;
    return ARBITRO_OK;
}

void arbitro_msg_owned_free(arbitro_msg_owned_t *m) {
    if (m && m->buf) { free(m->buf); m->buf = NULL; }
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Metrics                                                                    */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint32_t arb__active_subs(const arbitro_client_t *c) {
    uint32_t n = 0;
    int i;
    for (i = 0; i < ARB_MAX_SUBS; i++)
        if (c->subs[i].active) n++;
    return n;
}

void arbitro_client_metrics(const arbitro_client_t *c, arbitro_metrics_t *out) {
    if (!out) return;
    memset(out, 0, sizeof(*out));
    if (!c) return;
    out->publishes_sent    = c->m_publishes_sent;
    out->batch_entries_sent = c->m_batch_entries_sent;
    out->deliveries_recv   = c->m_deliveries_recv;
    out->acks_sent         = c->m_acks_sent;
    out->nacks_sent        = c->m_nacks_sent;
    out->reconnects        = c->m_reconnects;
    out->batch_frames_recv = c->m_batch_frames_recv;
    out->requests_sent     = c->m_requests_sent;
    out->replies_recv      = c->m_replies_recv;
    out->publish_errors    = c->m_publish_errors;
    out->last_pong_rtt_ns  = c->m_last_pong_rtt_ns;
    out->unknown_frames    = c->m_unknown_frames;
    out->active_subs       = arb__active_subs(c);
    out->pending_requests  = c->pending_count;
}

void arbitro_client_stats(const arbitro_client_t *c, arbitro_stats_t *out) {
    int i;
    if (!out) return;
    memset(out, 0, sizeof(*out));
    if (!c) return;
    for (i = 0; i < ARB_MAX_WAITERS; i++)
        if (c->waiters[i].in_use) out->waiters_in_use++;
    for (i = 0; i < ARB_MAX_STREAMS; i++)
        if (c->stream_cache[i].name[0]) out->stream_cache_entries++;
    out->active_subs          = arb__active_subs(c);
    out->pending_slots_in_use = c->pending_count;
    out->wr_buffered_bytes    = (uint32_t)(c->wr_len - c->wr_off);
    out->ack_pending          = c->wr_acks;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Batch publish                                                              */
/* ═══════════════════════════════════════════════════════════════════════════ */

static uint64_t arb__batch_entry_len(const arbitro_batch_entry_t *e) {
    return 8 + (uint64_t)e->subject_len + e->msg_id_len + e->payload_len;
}

/* Before anything is sent: one bad entry refuses the whole batch. */
static int arb__batch_check(const arbitro_client_t *c, const arbitro_batch_entry_t *entries,
                            size_t count) {
    size_t i;
    if (!c || (count > 0 && !entries)) return ARBITRO_ERR_ARG;
    for (i = 0; i < count; i++) {
        const arbitro_batch_entry_t *e = &entries[i];
        if (arb__bad_publish(c, e->subject, e->subject_len, e->msg_id, e->msg_id_len,
                             e->payload, e->payload_len))
            return ARBITRO_ERR_ARG;
        if (ARB_HDR_LEN + 8 + arb__batch_entry_len(e) > c->frame_buf_size)
            return ARBITRO_ERR_TOOLARGE;
    }
    return ARBITRO_OK;
}

/* How many of them go into one frame. */
static size_t arb__batch_chunk(const arbitro_client_t *c, const arbitro_batch_entry_t *entries,
                               size_t count, uint64_t *body_len) {
    size_t n = 0;
    *body_len = 8;
    while (n < count && n < ARBITRO_PUBLISH_BATCH_MAX) {
        uint64_t len = arb__batch_entry_len(&entries[n]);
        if (ARB_HDR_LEN + *body_len + len > c->frame_buf_size) break;
        *body_len += len;
        n++;
    }
    return n;
}

static void arb__batch_body(uint8_t *at, uint32_t stream_id,
                            const arbitro_batch_entry_t *entries, size_t count) {
    size_t i;
    arb__put_u32(at, stream_id);
    arb__put_u32(at + 4, (uint32_t)count);
    at += 8;
    for (i = 0; i < count; i++) {
        const arbitro_batch_entry_t *e = &entries[i];
        arb__put_u16(at, e->subject_len);
        arb__put_u16(at + 2, e->msg_id_len);
        arb__put_u32(at + 4, e->payload_len);
        at += 8;
        memcpy(at, e->subject, e->subject_len);
        at += e->subject_len;
        if (e->msg_id_len > 0) memcpy(at, e->msg_id, e->msg_id_len);
        at += e->msg_id_len;
        if (e->payload_len > 0) memcpy(at, e->payload, e->payload_len);
        at += e->payload_len;
    }
}

int arbitro_publish_batch(arbitro_client_t *c, uint32_t stream_id,
                          const arbitro_batch_entry_t *entries, size_t count,
                          uint64_t *out_first_seq) {
    size_t done = 0;
    int rc = arb__batch_check(c, entries, count);
    if (rc != ARBITRO_OK) return rc;
    do {
        arb_pending_t *p;
        uint64_t body_len;
        uint8_t *body;
        size_t chunk = arb__batch_chunk(c, entries + done, count - done, &body_len);
        rc = arb__ask_publish(c, ARB_ACT_PUBLISH_BATCH, 0, body_len, &p, &body);
        if (rc != ARBITRO_OK) return rc;
        arb__batch_body(body, stream_id, entries + done, chunk);
        rc = arb__answer_publish(c, p, done == 0 ? out_first_seq : NULL);
        if (rc != ARBITRO_OK) return rc;
        c->m_batch_entries_sent += (uint64_t)chunk;
        done += chunk;
    } while (done < count);
    return ARBITRO_OK;
}

int arbitro_publish_batch_sync(arbitro_client_t *c, uint32_t stream_id,
                               const arbitro_batch_entry_t *entries, size_t count,
                               uint64_t *out_first_seq) {
    return arbitro_publish_batch(c, stream_id, entries, count, out_first_seq);
}

int arbitro_publish_batch_async(arbitro_client_t *c, uint32_t stream_id,
                                const arbitro_batch_entry_t *entries, size_t count) {
    size_t done = 0;
    int rc = arb__batch_check(c, entries, count);
    if (rc != ARBITRO_OK) return rc;
    do {
        uint64_t body_len;
        uint8_t *body;
        size_t chunk = arb__batch_chunk(c, entries + done, count - done, &body_len);
        rc = arb__send_publish(c, ARB_ACT_PUBLISH_BATCH, 0, body_len, &body);
        if (rc != ARBITRO_OK) return rc;
        arb__batch_body(body, stream_id, entries + done, chunk);
        c->m_batch_entries_sent += (uint64_t)chunk;
        done += chunk;
    } while (done < count);
    return ARBITRO_OK;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Non-blocking mode                                                          */
/* ═══════════════════════════════════════════════════════════════════════════ */

int arbitro_client_set_nonblock(arbitro_client_t *c, int enable) {
    if (!c) return ARBITRO_ERR_ARG;
    c->nonblock = enable != 0;
    return ARBITRO_OK;
}

int arbitro_client_fd(const arbitro_client_t *c) {
    return c ? (int)c->sock : -1;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Upsert convenience                                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

int arbitro_stream_upsert(arbitro_client_t *c, const char *name,
                          const arbitro_stream_cfg_t *cfg,
                          uint32_t *out_stream_id) {
    return arbitro_stream_create(c, name, cfg, out_stream_id);
}

int arbitro_consumer_upsert(arbitro_client_t *c, const char *stream,
                            const arbitro_consumer_cfg_t *cfg,
                            uint32_t *out_consumer_id) {
    return arbitro_consumer_create(c, stream, cfg, out_consumer_id);
}

/* The id comes from the name, so it is the same for ever. */
int arbitro_resolve_stream_id(arbitro_client_t *c, const char *stream_name,
                              uint32_t *out_stream_id) {
    arbitro_stream_info_t info;
    size_t len;
    int i, rc;

    if (!c || !stream_name || !out_stream_id) return ARBITRO_ERR_ARG;
    for (i = 0; i < ARB_MAX_STREAMS; i++) {
        if (c->stream_cache[i].id != 0 &&
            strcmp(c->stream_cache[i].name, stream_name) == 0) {
            *out_stream_id = c->stream_cache[i].id;
            return ARBITRO_OK;
        }
    }
    rc = arbitro_stream_info(c, stream_name, &info);
    if (rc != ARBITRO_OK) return rc;
    *out_stream_id = info.stream_id;
    len = strlen(stream_name);
    for (i = 0; i < ARB_MAX_STREAMS && len < sizeof(c->stream_cache[0].name); i++) {
        if (c->stream_cache[i].id == 0) {
            memcpy(c->stream_cache[i].name, stream_name, len + 1);
            c->stream_cache[i].id = info.stream_id;
            break;
        }
    }
    return ARBITRO_OK;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Info / List queries                                                        */
/* ═══════════════════════════════════════════════════════════════════════════ */

int arbitro_stream_info(arbitro_client_t *c, const char *name,
                        arbitro_stream_info_t *out) {
    uint8_t body[1536];
    uint64_t id = 0;
    int rc;
    if (!c || !name) return ARBITRO_ERR_ARG;
    rc = arb__request(c, ARB_ACT_STREAM_INFO, body,
                      arb__name_body(body, sizeof(body), name), &id);
    if (rc == ARBITRO_OK && out) out->stream_id = (uint32_t)id;
    return rc;
}

#define ARB_LIST_PAGE 1000

typedef struct {
    arbitro_stream_info_t   *streams;
    arbitro_consumer_info_t *consumers;
    size_t   count;
    uint32_t limit;
    uint32_t page;
    int      rc;
} arb_list_t;

/* `[id u32][name_len u16][name]` each */
static uint32_t arb__take_stream(arb_list_t *l, const uint8_t *e, uint32_t len) {
    if (len < 6 || len - 6 < arb__get_u16(e + 4)) return 0;
    if (l->streams) l->streams[l->count].stream_id = arb__get_u32(e);
    return 6u + arb__get_u16(e + 4);
}

/* `[id u32][stream u32][queue u32][paused u8]` each */
static uint32_t arb__take_consumer(arb_list_t *l, const uint8_t *e, uint32_t len) {
    if (len < 13) return 0;
    if (l->consumers) l->consumers[l->count].consumer_id = arb__get_u32(e);
    return 13;
}

static void arb__take_page(arb_list_t *l, const uint8_t *body, uint32_t len,
                           uint32_t (*take)(arb_list_t *, const uint8_t *, uint32_t)) {
    uint32_t i, off = 4;
    l->page = len >= 4 ? arb__get_u32(body) : 0;
    l->rc = len >= 4 && l->page <= l->limit ? ARBITRO_OK : ARBITRO_ERR_PROTOCOL;
    for (i = 0; i < l->page && l->rc == ARBITRO_OK; i++) {
        uint32_t n = take(l, body + off, len - off);
        if (n == 0) l->rc = ARBITRO_ERR_PROTOCOL;
        else l->count++;
        off += n;
    }
}

static void arb__take_streams(void *ctx, const uint8_t *body, uint32_t len) {
    arb__take_page((arb_list_t *)ctx, body, len, arb__take_stream);
}

static void arb__take_consumers(void *ctx, const uint8_t *body, uint32_t len) {
    arb__take_page((arb_list_t *)ctx, body, len, arb__take_consumer);
}

/* Page by page, until one is not full. */
static int arb__list(arbitro_client_t *c, uint16_t action, uint32_t stream_id,
                     arb_take_fn take, arb_list_t *l, size_t cap, size_t *out_n) {
    int rc = ARBITRO_OK;
    while (rc == ARBITRO_OK && l->page == l->limit && l->count < cap) {
        uint8_t body[96];
        arb_json_t j;
        l->limit = cap - l->count < ARB_LIST_PAGE ? (uint32_t)(cap - l->count) : ARB_LIST_PAGE;
        arb__json_begin(&j, body, sizeof(body));
        if (stream_id) arb__json_field_u32(&j, "stream_id", stream_id);
        arb__json_field_u32(&j, "offset", (uint32_t)l->count);
        arb__json_field_u32(&j, "limit", l->limit);
        rc = arb__request_take(c, action, body, arb__json_end(&j), take, l, NULL);
        if (rc == ARBITRO_OK) rc = l->rc;
    }
    if (out_n) *out_n = l->count;
    return arb__told(rc);
}

int arbitro_stream_list(arbitro_client_t *c, arbitro_stream_info_t *out,
                        size_t cap, size_t *out_n) {
    arb_list_t l;
    if (!c) return ARBITRO_ERR_ARG;
    memset(&l, 0, sizeof(l));
    l.streams = out;
    return arb__list(c, ARB_ACT_LIST_STREAMS, 0, arb__take_streams, &l, cap, out_n);
}

int arbitro_consumer_info(arbitro_client_t *c, const char *stream,
                          const char *consumer,
                          arbitro_consumer_info_t *out) {
    uint8_t body[1536];
    arb_json_t j;
    uint32_t stream_id;
    uint64_t id = 0;
    int rc;

    if (!c || !stream || !consumer) return ARBITRO_ERR_ARG;
    rc = arbitro_resolve_stream_id(c, stream, &stream_id);
    if (rc != ARBITRO_OK) return rc;
    arb__json_begin(&j, body, sizeof(body));
    arb__json_field_u32(&j, "stream_id", stream_id);
    arb__json_field_text(&j, "name", consumer);
    rc = arb__request(c, ARB_ACT_CONSUMER_INFO, body, arb__json_end(&j), &id);
    if (rc == ARBITRO_OK && out) out->consumer_id = (uint32_t)id;
    return rc;
}

int arbitro_consumer_list(arbitro_client_t *c, const char *stream,
                          arbitro_consumer_info_t *out, size_t cap,
                          size_t *out_n) {
    arb_list_t l;
    uint32_t stream_id;
    int rc;

    if (!c || !stream) return ARBITRO_ERR_ARG;
    rc = arbitro_resolve_stream_id(c, stream, &stream_id);
    if (rc != ARBITRO_OK) return rc;
    memset(&l, 0, sizeof(l));
    l.consumers = out;
    return arb__list(c, ARB_ACT_LIST_CONSUMERS, stream_id, arb__take_consumers, &l, cap, out_n);
}

/* Any other refusal does not say whether it is there. */
static int arb__is_there(const arbitro_client_t *c, int rc) {
    if (rc == ARBITRO_OK) return 1;
    if (rc == ARBITRO_ERR_BROKER && (c->errcode == ARBITRO_ERRCODE_STREAM_NOT_FOUND ||
                                     c->errcode == ARBITRO_ERRCODE_CONSUMER_NOT_FOUND))
        return 0;
    return rc;
}

int arbitro_stream_exists(arbitro_client_t *c, const char *name) {
    return arb__is_there(c, arbitro_stream_info(c, name, NULL));
}

int arbitro_consumer_exists(arbitro_client_t *c, const char *stream, const char *consumer) {
    return arb__is_there(c, arbitro_consumer_info(c, stream, consumer, NULL));
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Publish with headers (TLV)                                                 */
/* ═══════════════════════════════════════════════════════════════════════════ */

typedef struct {
    const uint8_t *msg_id;
    uint16_t       msg_id_len;
    uint64_t       tlv_len;
    uint64_t       body_len;
} arb_headers_t;

/* Sizes everything first. A header "msg-id" is also what the broker finds duplicates by. */
static int arb__headers_measure(const arbitro_header_t *h, size_t count, uint16_t subject_len,
                                uint32_t payload_len, arb_headers_t *out) {
    size_t i;
    memset(out, 0, sizeof(*out));
    if ((count > 0 && !h) || count > 0xFFFF) return ARBITRO_ERR_ARG;
    out->tlv_len = 6;
    for (i = 0; i < count; i++) {
        if (!h[i].key || h[i].key_len > 0xFF || h[i].val_len > 0xFFFF ||
            (h[i].val_len > 0 && !h[i].val))
            return ARBITRO_ERR_ARG;
        out->tlv_len += 3 + (uint64_t)h[i].key_len + h[i].val_len;
        if (!out->msg_id && h[i].key_len == 6 && memcmp(h[i].key, "msg-id", 6) == 0) {
            out->msg_id = h[i].val;
            out->msg_id_len = (uint16_t)h[i].val_len;
        }
    }
    out->body_len = 8 + (uint64_t)subject_len + out->msg_id_len + 4 + payload_len + out->tlv_len;
    return ARBITRO_OK;
}

static void arb__headers_body(uint8_t *at, uint32_t stream_id,
                              const uint8_t *subject, uint16_t subject_len,
                              const arb_headers_t *m,
                              const arbitro_header_t *h, size_t count,
                              const uint8_t *payload, uint32_t payload_len) {
    size_t i;
    at += arb__publish_body(at, stream_id, subject, subject_len, m->msg_id, m->msg_id_len, NULL, 0);
    arb__put_u32(at, payload_len);
    at += 4;
    if (payload_len > 0) memcpy(at, payload, payload_len);
    at += payload_len;
    arb__put_u32(at, (uint32_t)m->tlv_len);
    arb__put_u16(at + 4, (uint16_t)count);
    at += 6;
    for (i = 0; i < count; i++) {
        at[0] = (uint8_t)h[i].key_len;
        arb__put_u16(at + 1, (uint16_t)h[i].val_len);
        memcpy(at + 3, h[i].key, h[i].key_len);
        if (h[i].val_len > 0) memcpy(at + 3 + h[i].key_len, h[i].val, h[i].val_len);
        at += 3 + (size_t)h[i].key_len + h[i].val_len;
    }
}

int arbitro_publish_with_headers(arbitro_client_t *c, uint32_t stream_id,
                                 const uint8_t *subject, uint16_t subject_len,
                                 const arbitro_header_t *headers,
                                 size_t header_count,
                                 const uint8_t *payload,
                                 uint32_t payload_len) {
    arb_headers_t m;
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, NULL, 0, payload, payload_len))
        return ARBITRO_ERR_ARG;
    rc = arb__headers_measure(headers, header_count, subject_len, payload_len, &m);
    if (rc != ARBITRO_OK) return rc;
    rc = arb__send_publish(c, ARB_ACT_PUBLISH, ARB_ENTRY_HAS_HEADERS, m.body_len, &body);
    if (rc == ARBITRO_OK)
        arb__headers_body(body, stream_id, subject, subject_len, &m,
                          headers, header_count, payload, payload_len);
    return rc;
}

int arbitro_publish_with_headers_sync(arbitro_client_t *c, uint32_t stream_id,
                                      const uint8_t *subject, uint16_t subject_len,
                                      const arbitro_header_t *headers,
                                      size_t header_count,
                                      const uint8_t *payload,
                                      uint32_t payload_len,
                                      uint64_t *out_seq) {
    arb_headers_t m;
    arb_pending_t *p;
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, NULL, 0, payload, payload_len))
        return ARBITRO_ERR_ARG;
    rc = arb__headers_measure(headers, header_count, subject_len, payload_len, &m);
    if (rc != ARBITRO_OK) return rc;
    rc = arb__ask_publish(c, ARB_ACT_PUBLISH, ARB_ENTRY_HAS_HEADERS, m.body_len, &p, &body);
    if (rc != ARBITRO_OK) return rc;
    arb__headers_body(body, stream_id, subject, subject_len, &m,
                      headers, header_count, payload, payload_len);
    return arb__answer_publish(c, p, out_seq);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Delayed publish                                                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

static void arb__delayed_body(uint8_t *body, uint32_t stream_id,
                              const uint8_t *subject, uint16_t subject_len,
                              const uint8_t *msg_id, uint16_t msg_id_len,
                              const uint8_t *payload, uint32_t payload_len,
                              uint64_t delay_ms) {
    arb__put_u32(body, stream_id);
    arb__put_u16(body + 4, subject_len);
    arb__put_u16(body + 6, msg_id_len);
    arb__put_u64(body + 8, delay_ms);
    body += 16;
    memcpy(body, subject, subject_len);
    body += subject_len;
    if (msg_id_len > 0) memcpy(body, msg_id, msg_id_len);
    if (payload_len > 0) memcpy(body + msg_id_len, payload, payload_len);
}

int arbitro_publish_delayed_with_id(arbitro_client_t *c, uint32_t stream_id,
                                    const uint8_t *subject, uint16_t subject_len,
                                    const uint8_t *msg_id, uint16_t msg_id_len,
                                    const uint8_t *payload, uint32_t payload_len,
                                    uint64_t delay_ms) {
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, msg_id, msg_id_len, payload, payload_len) ||
        delay_ms > ARBITRO_MAX_DELAY_MS)
        return ARBITRO_ERR_ARG;
    rc = arb__send_publish(c, ARB_ACT_PUBLISH_DELAYED, 0,
                           16 + (uint64_t)subject_len + msg_id_len + payload_len, &body);
    if (rc == ARBITRO_OK)
        arb__delayed_body(body, stream_id, subject, subject_len, msg_id, msg_id_len,
                          payload, payload_len, delay_ms);
    return rc;
}

int arbitro_publish_delayed_sync_with_id(arbitro_client_t *c, uint32_t stream_id,
                                         const uint8_t *subject, uint16_t subject_len,
                                         const uint8_t *msg_id, uint16_t msg_id_len,
                                         const uint8_t *payload, uint32_t payload_len,
                                         uint64_t delay_ms, uint64_t *out_seq) {
    arb_pending_t *p;
    uint8_t *body;
    int rc;
    if (arb__bad_publish(c, subject, subject_len, msg_id, msg_id_len, payload, payload_len) ||
        delay_ms > ARBITRO_MAX_DELAY_MS)
        return ARBITRO_ERR_ARG;
    rc = arb__ask_publish(c, ARB_ACT_PUBLISH_DELAYED, 0,
                          16 + (uint64_t)subject_len + msg_id_len + payload_len, &p, &body);
    if (rc != ARBITRO_OK) return rc;
    arb__delayed_body(body, stream_id, subject, subject_len, msg_id, msg_id_len,
                      payload, payload_len, delay_ms);
    return arb__answer_publish(c, p, out_seq);
}

int arbitro_publish_delayed(arbitro_client_t *c, uint32_t stream_id,
                            const uint8_t *subject, uint16_t subject_len,
                            const uint8_t *payload, uint32_t payload_len,
                            uint64_t delay_ms) {
    return arbitro_publish_delayed_with_id(c, stream_id, subject, subject_len, NULL, 0,
                                           payload, payload_len, delay_ms);
}

int arbitro_publish_delayed_sync(arbitro_client_t *c, uint32_t stream_id,
                                 const uint8_t *subject, uint16_t subject_len,
                                 const uint8_t *payload, uint32_t payload_len,
                                 uint64_t delay_ms, uint64_t *out_seq) {
    return arbitro_publish_delayed_sync_with_id(c, stream_id, subject, subject_len, NULL, 0,
                                                payload, payload_len, delay_ms, out_seq);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Service struct definitions (needed by request path)                        */
/* ═══════════════════════════════════════════════════════════════════════════ */

#define ARB_MAX_HANDLERS    32
/* `_svc-<name>` has to be the name of a stream. */
#define ARB_SVC_NAME_MAX    58
#define ARB_SVC_MAX_AGE_MS  3600000u
#define ARB_SVC_ACK_WAIT_MS 30000u
/* Until a request that could not be handled comes again. */
#define ARB_SVC_RETRY_MS    250u
/* Whoever only asks shares its consumer: a name for each client would leave a stream for each. */
#define ARB_SVC_REQUESTER   "rq"

typedef struct {
    char                method[128];
    size_t              method_len;
    arbitro_svc_handler handler;
    void               *userdata;
} arb_handler_t;

struct arbitro_service {
    arbitro_client_t *client;
    char              name[ARB_SVC_NAME_MAX + 1];
    uint32_t          stream_id;
    /* No other instance has it, in no other process either. */
    uint64_t          instance;
    int               in_handler;
    int               ended;
    arb_handler_t     handlers[ARB_MAX_HANDLERS];
};

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Correlated request                                                         */
/* ═══════════════════════════════════════════════════════════════════════════ */

static arb_waiter_t *arb__waiter_alloc(const arbitro_service_t *svc, uint64_t corr_id,
                                       uint8_t *out, uint32_t cap) {
    arbitro_client_t *c = svc->client;
    int i;
    for (i = 0; i < ARB_MAX_WAITERS; i++) {
        if (!c->waiters[i].in_use) {
            memset(&c->waiters[i], 0, sizeof(arb_waiter_t));
            c->waiters[i].svc = svc;
            c->waiters[i].corr_id = corr_id;
            c->waiters[i].out = out;
            c->waiters[i].cap = out ? cap : 0;
            c->waiters[i].in_use = 1;
            return &c->waiters[i];
        }
    }
    return NULL;
}

static void arb__waiter_release(arb_waiter_t *w) {
    w->in_use = 0;
}

static arb_waiter_t *arb__waiter_find(arbitro_client_t *c, uint64_t corr_id) {
    int i;
    for (i = 0; i < ARB_MAX_WAITERS; i++) {
        if (c->waiters[i].in_use && c->waiters[i].corr_id == corr_id)
            return &c->waiters[i];
    }
    return NULL;
}

typedef struct {
    char           subject[ARBITRO_MAX_SUBJECT_LEN + 1];
    uint16_t       subject_len;
    uint32_t       stream_id;
    uint8_t        reply_to[ARBITRO_MAX_SUBJECT_LEN + 1];
    uint32_t       reply_to_len;
    const uint8_t *msg_id;
    uint16_t       msg_id_len;
    const uint8_t *payload;
    uint32_t       payload_len;
} arb_call_t;

/* Asks the broker for the stream of `target` the first time. */
static int arb__call_to(arbitro_client_t *c, const char *target, const char *method,
                        arb_call_t *call) {
    char stream[128];
    int n = snprintf(call->subject, sizeof(call->subject), "_svc.%s.m.%s", target, method);
    if (n < 0 || (size_t)n >= sizeof(call->subject)) return ARBITRO_ERR_ARG;
    call->subject_len = (uint16_t)n;
    n = snprintf(stream, sizeof(stream), "_svc-%s", target);
    if (n < 0 || (size_t)n >= sizeof(stream)) return ARBITRO_ERR_ARG;
    return arbitro_resolve_stream_id(c, stream, &call->stream_id);
}

static int arb__call_reply_to(const arbitro_service_t *svc, uint64_t corr_id, arb_call_t *call) {
    char subject[128];
    int n = snprintf(subject, sizeof(subject), "_svc.%s._re.%016llx.%llu", svc->name,
                     (unsigned long long)svc->instance, (unsigned long long)corr_id);
    if (n < 0 || (size_t)n >= sizeof(subject)) return ARBITRO_ERR_ARG;
    return arb__replyto_encode(call->reply_to, sizeof(call->reply_to), svc->stream_id,
                               (const uint8_t *)subject, (uint16_t)n, &call->reply_to_len);
}

static int arb__call_send(arbitro_client_t *c, const arb_call_t *call, arb_pending_t **sent) {
    uint8_t *at;
    int rc = arb__ask_publish(c, ARB_ACT_PUBLISH_WITH_REPLY, 0,
                              12 + (uint64_t)call->subject_len + call->reply_to_len +
                                  call->msg_id_len + call->payload_len, sent, &at);
    if (rc != ARBITRO_OK) return rc;
    arb__put_u32(at, call->stream_id);
    arb__put_u16(at + 4, call->subject_len);
    arb__put_u16(at + 6, (uint16_t)call->reply_to_len);
    arb__put_u16(at + 8, call->msg_id_len);
    arb__put_u16(at + 10, 0);
    at += 12;
    memcpy(at, call->subject, call->subject_len);
    at += call->subject_len;
    memcpy(at, call->reply_to, call->reply_to_len);
    at += call->reply_to_len;
    if (call->msg_id_len > 0) memcpy(at, call->msg_id, call->msg_id_len);
    at += call->msg_id_len;
    if (call->payload_len > 0) memcpy(at, call->payload, call->payload_len);
    c->m_publishes_sent++;
    return ARBITRO_OK;
}

static uint64_t arb__random(arbitro_client_t *c) {
    c->random += 0x9E3779B97F4A7C15ULL;
    return arb__mix(c->random);
}

/* Until the reply is here, or the broker has refused the request. May return ARB_GONE. */
static int arb__reply_await(arbitro_client_t *c, const arb_waiter_t *w, const arb_pending_t *sent,
                            uint64_t until) {
    while (!w->done) {
        int rc = arb__turn(c, ARB_CALLS, until);
        if (rc == ARB_GONE) return rc;
        if (w->done) break;
        if (rc != ARBITRO_OK) return rc;
        if (sent->done && sent->err != ARBITRO_OK) return sent->err;
    }
    return w->err;
}

static int arb__do_request(arbitro_service_t *svc, const char *target, const char *method,
                           arb_call_t *call, uint64_t until,
                           uint8_t *out_buf, uint32_t out_cap, uint32_t *out_len) {
    arbitro_client_t *c = svc->client;
    uint64_t corr_id = c->next_seq++, outer = arb__steps_begin(c, until);
    arb_pending_t *sent;
    arb_waiter_t *w;
    int rc = arb__call_to(c, target, method, call);
    arb__steps_end(c, outer);
    if (rc == ARBITRO_OK) rc = arb__call_reply_to(svc, corr_id, call);
    if (rc != ARBITRO_OK) return rc;

    w = arb__waiter_alloc(svc, corr_id, out_buf, out_cap);
    if (!w) return ARBITRO_ERR_POOL;
    rc = arb__call_send(c, call, &sent);
    if (rc == ARBITRO_OK) {
        c->m_requests_sent++;
        rc = arb__reply_await(c, w, sent, until);
        if (rc == ARB_GONE) return ARBITRO_ERR_CLOSED;
        if (rc == ARBITRO_ERR_BROKER) c->m_publish_errors++;
        if (!sent->done) arb__out_cancel(c, sent->seq);
        arb__pending_release(c, sent);
    }
    if (w->done && out_len) *out_len = w->len;
    arb__waiter_release(w);
    return rc;
}

static int arb__svc_new(arbitro_client_t *c, const char *name, uint32_t max_inflight,
                        int has_handlers, arbitro_service_t **out_svc);

int arbitro_request_with_id(arbitro_client_t *c, const char *service,
                            const char *method,
                            const uint8_t *msg_id, uint16_t msg_id_len,
                            const uint8_t *payload, uint32_t payload_len,
                            uint32_t timeout_ms,
                            uint8_t *out_buf, uint32_t out_cap, uint32_t *out_len) {
    uint64_t until = arb__now_ms() + timeout_ms;
    arb_call_t call;
    if (!c || !service || !method || (msg_id_len > 0 && !msg_id) || (payload_len > 0 && !payload))
        return ARBITRO_ERR_ARG;
    if (!c->default_svc) {
        uint64_t outer = arb__steps_begin(c, until);
        int rc = arb__svc_new(c, ARB_SVC_REQUESTER, 0, 0, &c->default_svc);
        arb__steps_end(c, outer);
        if (rc != ARBITRO_OK) return rc;
    }
    memset(&call, 0, sizeof(call));
    call.msg_id = msg_id;
    call.msg_id_len = msg_id_len;
    call.payload = payload;
    call.payload_len = payload_len;
    return arb__do_request(c->default_svc, service, method, &call, until,
                           out_buf, out_cap, out_len);
}

int arbitro_request(arbitro_client_t *c, const char *service,
                    const char *method,
                    const uint8_t *payload, uint32_t payload_len,
                    uint32_t timeout_ms,
                    uint8_t *out_buf, uint32_t out_cap, uint32_t *out_len) {
    return arbitro_request_with_id(c, service, method, NULL, 0, payload, payload_len,
                                   timeout_ms, out_buf, out_cap, out_len);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Service builder                                                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* The number at the end of `_svc.<name>._re.<instance>.<number>`, or 0, which no request has. */
static uint64_t arb__reply_number(const uint8_t *subject, size_t len) {
    const uint8_t *end = subject + len, *s = end;
    uint64_t number = 0;
    while (s > subject && s[-1] >= '0' && s[-1] <= '9') s--;
    if (s == subject || s[-1] != '.') return 0;
    for (; s < end; s++) number = number * 10 + (uint64_t)(*s - '0');
    return number;
}

/* The filter lets only the replies of this instance through. */
static void arb__svc_on_reply(arbitro_msg_t *msg, void *ud) {
    arb_waiter_t *w = arb__waiter_find(msg->client,
                                       arb__reply_number(msg->subject, msg->subject_len));
    if (w && w->svc == ud && !w->done) {
        uint32_t fits = msg->data_len < w->cap ? msg->data_len : w->cap;
        if (fits > 0) memcpy(w->out, msg->data, fits);
        w->len = msg->data_len;
        w->err = msg->data_len > w->cap ? ARBITRO_ERR_TOOLARGE : ARBITRO_OK;
        w->done = 1;
        msg->client->m_replies_recv++;
    }
    arbitro_msg_ack(msg);
}

/* `get` answers `get` and `get.<anything>`; of several the longest does. */
static const arb_handler_t *arb__handler_of(const arbitro_service_t *svc,
                                            const uint8_t *method, size_t len) {
    const arb_handler_t *best = NULL;
    int i;
    for (i = 0; i < ARB_MAX_HANDLERS; i++) {
        const arb_handler_t *h = &svc->handlers[i];
        if (!h->handler || h->method_len > len || (best && h->method_len < best->method_len))
            continue;
        if (memcmp(h->method, method, h->method_len) != 0) continue;
        if (h->method_len == len || method[h->method_len] == '.') best = h;
    }
    return best;
}

static int arb__svc_answer(const arb_handler_t *h, arbitro_msg_t *msg) {
    uint8_t reply[ARBITRO_SERVICE_REPLY_MAX];
    uint32_t len = 0;
    arbitro_request_t req;
    int rc;
    req.subject     = msg->subject;
    req.subject_len = msg->subject_len;
    req.payload     = msg->data;
    req.payload_len = msg->data_len;
    req.has_reply   = msg->reply_len > 0;
    req.seq         = msg->seq;
    req.consumer_id = msg->consumer_id;
    rc = h->handler(&req, reply, sizeof(reply), &len, h->userdata);
    if (rc < 0) return rc;
    if (len > sizeof(reply)) return ARBITRO_ERR_TOOLARGE;
    if (!req.has_reply || len == 0) return ARBITRO_OK;
    rc = arbitro_msg_reply(msg, reply, len);
    /* Nobody can be reached at such an address, the next time neither. */
    return rc == ARBITRO_ERR_PROTOCOL ? ARBITRO_OK : rc;
}

static void arb__svc_end(arbitro_service_t *svc);

/* `_svc.<name>.m.<method>` */
static void arb__svc_on_call(arbitro_msg_t *msg, void *ud) {
    arbitro_service_t *svc = (arbitro_service_t *)ud;
    size_t skip = 5 + strlen(svc->name) + 3;
    const arb_handler_t *h = NULL;
    int rc = ARBITRO_ERR_NOTFOUND;
    if (msg->subject_len > skip)
        h = arb__handler_of(svc, msg->subject + skip, msg->subject_len - skip);
    if (h) {
        svc->in_handler = 1;
        rc = arb__svc_answer(h, msg);
        svc->in_handler = 0;
    }
    if (rc == ARBITRO_OK) arbitro_msg_ack(msg);
    else arbitro_msg_nack_delay(msg, ARB_SVC_RETRY_MS);
    /* Not before the ack: what is open when it leaves goes to another instance. */
    if (svc->ended) arb__svc_end(svc);
}

static void arb__svc_worker_cfg(arbitro_consumer_cfg_t *ccfg, const char *name,
                                const char *group, const char *filter,
                                uint32_t max_inflight) {
    memset(ccfg, 0, sizeof(*ccfg));
    ccfg->name = name;
    ccfg->filter = filter;
    ccfg->group = group;
    ccfg->ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg->max_inflight = max_inflight;
    ccfg->ack_wait_ms = ARB_SVC_ACK_WAIT_MS;
}

static void arb__svc_reply_cfg(arbitro_consumer_cfg_t *ccfg, const char *name,
                               const char *filter) {
    memset(ccfg, 0, sizeof(*ccfg));
    ccfg->name = name;
    ccfg->filter = filter;
    ccfg->ack_policy = ARBITRO_ACK_EXPLICIT;
    ccfg->fanout = 1;
    ccfg->ack_wait_ms = ARB_SVC_ACK_WAIT_MS;
}

static int arb__svc_listen(arbitro_service_t *svc, const char *stream,
                           const arbitro_consumer_cfg_t *cfg, const char *filter,
                           arbitro_msg_cb cb) {
    uint32_t consumer = 0;
    int rc = arbitro_consumer_upsert(svc->client, stream, cfg, &consumer);
    if (rc != ARBITRO_OK) return rc;
    return arbitro_subscribe_filter(svc->client, svc->stream_id, consumer,
                                    (const uint8_t *)filter, (uint16_t)strlen(filter), cb, svc);
}

/* Not below `._r.`: each instance of an older client has a consumer there, and they may not nest. */
static int arb__svc_hear_replies(arbitro_service_t *svc, const char *stream) {
    arbitro_consumer_cfg_t cfg;
    char name[128], all[128], mine[128];
    snprintf(name, sizeof(name), "_svc-%s-reply", svc->name);
    snprintf(all, sizeof(all), "_svc.%s._re.>", svc->name);
    snprintf(mine, sizeof(mine), "_svc.%s._re.%016llx.>", svc->name,
             (unsigned long long)svc->instance);
    arb__svc_reply_cfg(&cfg, name, all);
    return arb__svc_listen(svc, stream, &cfg, mine, arb__svc_on_reply);
}

/* One consumer for all, named after its settings: a new version may come with others. */
static int arb__svc_join_workers(arbitro_service_t *svc, const char *stream,
                                 uint32_t max_inflight) {
    arbitro_consumer_cfg_t cfg;
    char name[128], group[128], calls[128];
    snprintf(group, sizeof(group), "_svc-%s-worker", svc->name);
    snprintf(name, sizeof(name), "_svc-%s-worker_%ux%u", svc->name,
             (unsigned)max_inflight, (unsigned)ARB_SVC_ACK_WAIT_MS);
    snprintf(calls, sizeof(calls), "_svc.%s.m.>", svc->name);
    arb__svc_worker_cfg(&cfg, name, group, calls, max_inflight);
    return arb__svc_listen(svc, stream, &cfg, calls, arb__svc_on_call);
}

static int arb__svc_start(arbitro_service_t *svc, uint32_t max_inflight, int has_handlers) {
    arbitro_stream_cfg_t cfg = {0};
    char stream[128], all[128];
    int rc;
    snprintf(stream, sizeof(stream), "_svc-%s", svc->name);
    snprintf(all, sizeof(all), "_svc.%s.>", svc->name);
    cfg.subject_filter = all;
    cfg.max_age_ms = ARB_SVC_MAX_AGE_MS;
    cfg.replicas = 1;
    rc = arbitro_stream_create(svc->client, stream, &cfg, &svc->stream_id);
    if (rc == ARBITRO_OK) rc = arb__svc_hear_replies(svc, stream);
    if (rc == ARBITRO_OK && has_handlers) rc = arb__svc_join_workers(svc, stream, max_inflight);
    return rc;
}

static int arb__svc_new(arbitro_client_t *c, const char *name, uint32_t max_inflight,
                        int has_handlers, arbitro_service_t **out_svc) {
    arbitro_service_t *svc = (arbitro_service_t *)calloc(1, sizeof(arbitro_service_t));
    uint64_t outer;
    int rc;
    if (!svc) return ARBITRO_ERR_NOMEM;
    svc->client = c;
    svc->instance = arb__random(c);
    memcpy(svc->name, name, strlen(name) + 1);
    outer = arb__steps_begin(c, UINT64_MAX);
    rc = arb__svc_start(svc, max_inflight, has_handlers);
    if (rc == ARBITRO_OK) *out_svc = svc;
    else arb__svc_end(svc);
    arb__steps_end(c, outer);
    return rc;
}

int arbitro_service_create(arbitro_client_t *c, const char *name,
                           uint32_t max_inflight,
                           arbitro_service_t **out_svc) {
    if (!c || !name || !name[0] || strlen(name) > ARB_SVC_NAME_MAX || max_inflight > 0xFFFF ||
        !out_svc)
        return ARBITRO_ERR_ARG;
    /* Not only on the wire: it is part of the name that all clients agree on. */
    if (!max_inflight) max_inflight = ARBITRO_DEFAULT_MAX_INFLIGHT;
    return arb__svc_new(c, name, max_inflight, 1, out_svc);
}

static arb_handler_t *arb__handler_named(arbitro_service_t *svc, const char *method) {
    int i;
    for (i = 0; i < ARB_MAX_HANDLERS; i++)
        if (svc->handlers[i].handler && strcmp(svc->handlers[i].method, method) == 0)
            return &svc->handlers[i];
    return NULL;
}

int arbitro_service_handle(arbitro_service_t *svc, const char *method,
                           arbitro_svc_handler handler, void *userdata) {
    arb_handler_t *h;
    size_t len;
    int i;
    if (!svc || !method || !method[0] || !handler) return ARBITRO_ERR_ARG;
    len = strlen(method);
    if (len >= sizeof(h->method)) return ARBITRO_ERR_ARG;
    h = arb__handler_named(svc, method);
    for (i = 0; i < ARB_MAX_HANDLERS && !h; i++)
        if (!svc->handlers[i].handler) h = &svc->handlers[i];
    if (!h) return ARBITRO_ERR_NOMEM;
    memcpy(h->method, method, len + 1);
    h->method_len = len;
    h->handler = handler;
    h->userdata = userdata;
    return ARBITRO_OK;
}

int arbitro_service_unhandle(arbitro_service_t *svc, const char *method) {
    arb_handler_t *h;
    if (!svc || !method) return ARBITRO_ERR_ARG;
    h = arb__handler_named(svc, method);
    if (!h) return ARBITRO_ERR_NOTFOUND;
    h->handler = NULL;
    return ARBITRO_OK;
}

static void arb__svc_end(arbitro_service_t *svc) {
    arbitro_client_t *c = svc->client;
    uint64_t outer = arb__steps_begin(c, UINT64_MAX);
    int i;
    for (i = 0; i < ARB_MAX_SUBS; i++) {
        arb_sub_t *s = &c->subs[i];
        uint8_t body[96];
        if (!s->active || s->ud != svc || (s->cb != arb__svc_on_call && s->cb != arb__svc_on_reply))
            continue;
        s->active = 0;
        /* Without a connection there is nothing to end: it is not opened again. */
        if (c->connected)
            (void)arb__request(c, ARB_ACT_UNSUBSCRIBE, body,
                               arb__one_sub_body(body, sizeof(body), s->consumer_id, s->sub_id),
                               NULL);
    }
    arb__steps_end(c, outer);
    free(svc);
}

void arbitro_service_destroy(arbitro_service_t *svc) {
    int i;
    if (!svc || svc->ended) return;
    svc->ended = 1;
    for (i = 0; i < ARB_MAX_WAITERS; i++) {
        arb_waiter_t *w = &svc->client->waiters[i];
        if (!w->in_use || w->done || w->svc != svc) continue;
        w->err = ARBITRO_ERR_CLOSED;
        w->done = 1;
    }
    if (!svc->in_handler) arb__svc_end(svc);
}

const char *arbitro_service_name(const arbitro_service_t *svc) {
    return svc ? svc->name : NULL;
}

uint32_t arbitro_service_stream_id(const arbitro_service_t *svc) {
    return svc ? svc->stream_id : 0;
}

int arbitro_service_request(arbitro_service_t *svc,
                            const char *target_service, const char *method,
                            const uint8_t *payload, uint32_t len,
                            uint32_t timeout_ms,
                            uint8_t *out, uint32_t cap, uint32_t *out_len) {
    uint64_t until = arb__now_ms() + timeout_ms;
    arb_call_t call;
    if (!svc || !target_service || !method || (len > 0 && !payload)) return ARBITRO_ERR_ARG;
    memset(&call, 0, sizeof(call));
    call.payload = payload;
    call.payload_len = len;
    return arb__do_request(svc, target_service, method, &call, until, out, cap, out_len);
}

int arbitro_service_send(arbitro_service_t *svc,
                         const char *target, const char *method,
                         const uint8_t *payload, uint32_t len) {
    arbitro_client_t *c;
    arb_call_t call;
    int rc;
    if (!svc || !target || !method) return ARBITRO_ERR_ARG;
    c = svc->client;
    rc = arb__call_to(c, target, method, &call);
    if (rc != ARBITRO_OK) return rc;
    return arbitro_publish(c, call.stream_id, (const uint8_t *)call.subject, call.subject_len,
                           payload, len);
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* Connect and reconnect                                                      */
/* ═══════════════════════════════════════════════════════════════════════════ */

/* Hello and the token in one write: the broker answers only if it refuses. */
static int arb__send_hello(arbitro_client_t *c, uint64_t until) {
    uint8_t buf[8 + ARB_HDR_LEN + ARB_MAX_AUTH_TOKEN] = {0};
    size_t len = 8, done = 0, n;

    arb__put_u32(buf, ARB_MAGIC);
    buf[4] = ARB_PROTO_VERSION;
    if (c->auth_token_len > 0) {
        arb__hdr_write(buf + len, ARB_ACT_AUTH, 0, 0, (uint32_t)c->auth_token_len, 0);
        memcpy(buf + len + ARB_HDR_LEN, c->auth_token, c->auth_token_len);
        len += ARB_HDR_LEN + c->auth_token_len;
    }
    while (done < len) {
        int rc = arb__io_send(c, buf + done, len - done, &n);
        if (rc != ARBITRO_OK) return rc;
        done += n;
        if (n > 0) continue;
        if (arb__left(until) == 0) return ARBITRO_ERR_TIMEOUT;
        arb__net_wait(c->sock, ARB_WRITE, arb__left(until));
    }
    return ARBITRO_OK;
}

static void arb__drop_socket(arbitro_client_t *c) {
#ifdef ARBITRO_TLS
    arb__tls_hang_up(c, 0);
#endif
    arb__net_close(c->sock);
    c->sock = ARB_SOCK_INVALID;
    c->connected = 0;
}

static int arb__dial(arbitro_client_t *c) {
    uint64_t until = arb__now_ms() + c->connect_timeout_ms;
    int rc = arb__net_connect(c->host, c->port, until, c->send_buf_size, &c->sock);
    if (rc != ARBITRO_OK) return rc;
#ifdef ARBITRO_TLS
    if (c->tls_enabled) rc = arb__tls_connect(c, until);
#endif
    if (rc == ARBITRO_OK) rc = arb__send_hello(c, until);
    if (rc != ARBITRO_OK) {
        arb__drop_socket(c);
        return rc;
    }
    c->connected = 1;
    c->connected_at_ms = c->heard_at_ms = arb__now_ms();
    c->ping_at_ms = 0;
    return ARBITRO_OK;
}

/* Queues the request that opens it again. Not when the one that opened it is
   unanswered: its caller hears that it failed. */
static int arb__queue_again(arbitro_client_t *c, uint16_t action, uint64_t *opened_by,
                            const uint8_t *body, size_t len) {
    arb_pending_t *p;
    if (arb__pending_find(c, *opened_by)) return ARBITRO_OK;
    p = arb__pending_alloc(c);
    if (!p) return ARBITRO_ERR_POOL;
    p->replay = 1;
    *opened_by = p->seq;
    if (arb__out_grow(c, ARB_HDR_LEN + len) != ARBITRO_OK) return ARBITRO_ERR_NOMEM;
    arb__hdr_write(c->wr_buf + c->wr_len, action, ARB_FLAG_ACK_REQ, 0, (uint32_t)len, p->seq);
    memcpy(c->wr_buf + c->wr_len + ARB_HDR_LEN, body, len);
    c->wr_len += ARB_HDR_LEN + len;
    return ARBITRO_OK;
}

/* Queues what was open before. The ids stay: the broker keys what waits for an ack by them. */
static int arb__queue_replay(arbitro_client_t *c) {
    uint8_t body[ARB_CRON_BODY];
    int i, rc = ARBITRO_OK;
    for (i = 0; i < ARB_MAX_SUBS && rc == ARBITRO_OK; i++) {
        arb_sub_t *s = &c->subs[i];
        if (!s->active) continue;
        rc = arb__queue_again(c, ARB_ACT_SUBSCRIBE, &s->opened_by, body,
                              arb__sub_body(body, sizeof(body), s));
    }
    for (i = 0; i < ARB_MAX_CRONS && rc == ARBITRO_OK; i++) {
        arb_cron_t *k = &c->crons[i];
        if (!k->active) continue;
        rc = arb__queue_again(c, ARB_ACT_CREATE_CRON, &k->opened_by, body,
                              arb__cron_body(body, sizeof(body), k->name, k->expr, k->tz));
    }
    return rc;
}

/* Waits for one reply of the replay. A refusal ends that subscription or cron, and is told. */
static int arb__replayed(arbitro_client_t *c, int *active, uint64_t opened_by, uint64_t until,
                         uint64_t *value) {
    arb_pending_t *p = arb__pending_find(c, opened_by);
    int rc;
    if (!p || !p->replay) return ARBITRO_OK;
    rc = arb__await(c, p, ARB_HOLDS, until);
    *value = p->value;
    arb__pending_release(c, p);
    if (rc != ARBITRO_ERR_BROKER) return rc;
    *active = 0;
    c->replay_refused = 1;
    return ARBITRO_OK;
}

/* All that was open is asked for before what was still queued; then the answers are awaited. */
static int arb__replay(arbitro_client_t *c) {
    size_t kept = c->wr_len;
    uint64_t until = arb__now_ms() + c->request_timeout_ms, value;
    int i, rc = arb__queue_replay(c);
    arb__out_rotate(c, kept);
    for (i = 0; i < ARB_MAX_SUBS && rc == ARBITRO_OK; i++) {
        arb_sub_t *s = &c->subs[i];
        if (!s->active) continue;
        value = 0;
        rc = arb__replayed(c, &s->active, s->opened_by, until, &value);
        if (rc == ARBITRO_OK) s->fanout = (value & ARB_REP_FANOUT) != 0;
    }
    for (i = 0; i < ARB_MAX_CRONS && rc == ARBITRO_OK; i++)
        if (c->crons[i].active)
            rc = arb__replayed(c, &c->crons[i].active, c->crons[i].opened_by, until, &value);
    for (i = 0; i < ARB_MAX_PENDING && rc != ARBITRO_OK; i++)
        if (c->pending[i].in_use && c->pending[i].replay) arb__pending_release(c, &c->pending[i]);
    return rc;
}

/* Everything that belonged to the connection ends now; what waits to be sent or handed over stays. */
static void arb__hang_up(arbitro_client_t *c) {
    int i;
    arb__drop_socket(c);
    c->rd_len = c->rd_scan;
    arb__out_rewind(c);
    for (i = 0; i < ARB_MAX_PENDING; i++) {
        if (!c->pending[i].in_use || c->pending[i].done) continue;
        c->pending[i].err = ARBITRO_ERR_CLOSED;
        c->pending[i].done = 1;
    }
}

/* For good. Whoever finds out hears why, the others that it is over. */
static int arb__end(arbitro_client_t *c, int why) {
    c->ended = why == ARBITRO_ERR_AUTH ? why : ARBITRO_ERR_CLOSED;
    return why;
}

static int arb__out_of_redials(const arbitro_client_t *c) {
    return c->reconnect_max > 0 && c->redials >= c->reconnect_max;
}

/* Decorrelated jitter: somewhere between the base and three times the last one. */
static void arb__plan_redial(arbitro_client_t *c) {
    uint64_t base = c->reconnect_delay_ms ? c->reconnect_delay_ms : 1;
    uint64_t span = (uint64_t)c->redial_delay_ms * 3;
    uint64_t delay = base + (span > base ? arb__random(c) % (span - base + 1) : 0);
    if (delay > ARB_RECONNECT_DELAY_CAP_MS) delay = ARB_RECONNECT_DELAY_CAP_MS;
    c->redial_delay_ms = (uint32_t)delay;
    c->redial_at_ms = arb__now_ms() + delay;
}

/* The connection broke. With a reconnect that is no error yet. */
static int arb__lost(arbitro_client_t *c, int why) {
    arb__hang_up(c);
    if (why == ARBITRO_ERR_AUTH) return arb__end(c, why);
    if (!c->reconnect)
        return arb__end(c, why == ARBITRO_ERR_SOCKET ? ARBITRO_ERR_CLOSED : why);
    if (arb__now_ms() - c->connected_at_ms >= ARB_STABLE_MS) {
        c->redials = 0;
        c->redial_delay_ms = c->reconnect_delay_ms;
    }
    if (arb__out_of_redials(c)) return arb__end(c, ARBITRO_ERR_CONNECT);
    arb__plan_redial(c);
    return ARBITRO_OK;
}

/* Tries until `until`; an attempt that has begun may take connect_timeout_ms longer. */
static int arb__redial(arbitro_client_t *c, uint64_t until) {
    for (;;) {
        uint64_t now = arb__now_ms(), wait;
        int rc;
        if (now < c->redial_at_ms) {
            if (now >= until) return ARBITRO_ERR_TIMEOUT;
            wait = (c->redial_at_ms < until ? c->redial_at_ms : until) - now;
            arb__sleep(wait);
            continue;
        }
        c->redials++;
        rc = arb__dial(c);
        if (rc == ARBITRO_OK) {
            rc = arb__replay(c);
            if (rc == ARBITRO_OK) {
                c->m_reconnects++;
                return ARBITRO_OK;
            }
            if (c->ended) return c->ended;
            if (!c->connected) continue; /* arb__lost has planned the next one */
            arb__hang_up(c);
        }
        if (arb__out_of_redials(c)) return arb__end(c, ARBITRO_ERR_CONNECT);
        arb__plan_redial(c);
    }
}

static int arb__configure(arbitro_client_t *c, const char *host, uint16_t port,
                          const arbitro_opts_t *opts) {
    size_t tlen = opts->auth_token ? strlen(opts->auth_token) : 0;
    const char *name = opts->tls_server_name ? opts->tls_server_name : host;
    if (tlen > ARB_MAX_AUTH_TOKEN || strlen(host) >= sizeof(c->host) ||
        strlen(name) >= sizeof(c->tls_server_name) ||
        (opts->tls_ca_file && strlen(opts->tls_ca_file) >= sizeof(c->tls_ca_file)))
        return ARBITRO_ERR_ARG;
    if (tlen > 0) memcpy(c->auth_token, opts->auth_token, tlen);
    c->auth_token_len = tlen;
    memcpy(c->host, host, strlen(host) + 1);
    memcpy(c->tls_server_name, name, strlen(name) + 1);
    if (opts->tls_ca_file) memcpy(c->tls_ca_file, opts->tls_ca_file, strlen(opts->tls_ca_file) + 1);
    c->port                  = port;
    c->connect_timeout_ms    = opts->connect_timeout_ms;
    c->request_timeout_ms    = opts->request_timeout_ms;
    c->max_buffered_bytes    = opts->max_buffered_bytes ? opts->max_buffered_bytes : ARB_MAX_HELD;
    c->reconnect             = opts->reconnect;
    c->reconnect_max         = opts->reconnect_max;
    c->reconnect_delay_ms    = opts->reconnect_delay_ms;
    c->redial_delay_ms       = opts->reconnect_delay_ms;
    c->keepalive_interval_ms = opts->keepalive_interval_ms;
    c->keepalive_timeout_ms  = opts->keepalive_timeout_ms;
    c->send_buf_size         = opts->send_buf_size;
    c->tls_enabled           = opts->tls_enabled;
    c->tls_verify            = opts->tls_verify;
#ifndef ARBITRO_TLS
    if (c->tls_enabled) return ARBITRO_ERR_STATE;
#endif
    return ARBITRO_OK;
}

/* One allocation: the state, and both buffers as long as they are large enough. */
static arbitro_client_t *arb__new(uint32_t buf_size) {
    arbitro_client_t *c;
    if (buf_size < ARB_MIN_BUF) buf_size = ARB_MIN_BUF;
    c = (arbitro_client_t *)calloc(1, sizeof(*c) + (size_t)buf_size * 2);
    if (!c) return NULL;
    c->rd_buf = c->rd_inline = (uint8_t *)(c + 1);
    c->wr_buf = c->wr_inline = c->rd_inline + buf_size;
    c->rd_cap = c->wr_cap = c->frame_buf_size = buf_size;
    c->wr_batch = ARB_NO_BATCH;
    c->sock = ARB_SOCK_INVALID;
    c->next_seq = 1;
    c->next_sub_id = 1;
    c->random = arb__seed(c);
    return c;
}

static void arb__free(arbitro_client_t *c) {
    arb__drop_socket(c);
#ifdef ARBITRO_TLS
    arb__tls_free(c);
#endif
#ifdef _WIN32
    WSACleanup();
#endif
    if (c->rd_buf != c->rd_inline) free(c->rd_buf);
    if (c->rd_other != c->rd_inline) free(c->rd_other);
    if (c->wr_buf != c->wr_inline) free(c->wr_buf);
    free(c->default_svc);
    free(c);
}

int arbitro_client_connect(const char *host, uint16_t port,
                           const arbitro_opts_t *opts,
                           arbitro_client_t **out_client) {
    arbitro_opts_t defaults;
    arbitro_client_t *c;
    int rc;
#ifdef _WIN32
    WSADATA wsa;
#endif
    if (!host || !out_client) return ARBITRO_ERR_ARG;
    arbitro_opts_init(&defaults);
    if (!opts) opts = &defaults;
#ifdef _WIN32
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) return ARBITRO_ERR_SOCKET;
#endif
    c = arb__new(opts->frame_buf_size);
    if (!c) {
#ifdef _WIN32
        WSACleanup();
#endif
        return ARBITRO_ERR_NOMEM;
    }
    rc = arb__configure(c, host, port, opts);
    if (rc == ARBITRO_OK) rc = arb__dial(c);
    if (rc != ARBITRO_OK) {
        arb__free(c);
        return rc;
    }
    *out_client = c;
    return ARBITRO_OK;
}

/* Sends the rest while it throws away what comes, so that neither side waits for the other. */
static int arb__drain_out(arbitro_client_t *c, uint64_t until) {
    uint8_t sink[4096];
    for (;;) {
        size_t n = 0;
        int rc = arb__send_some(c);
        if (rc != ARBITRO_OK || c->wr_len == 0) return rc;
        rc = arb__io_recv(c, sink, sizeof(sink), &n);
        if (rc != ARBITRO_OK) return rc;
        if (arb__left(until) == 0) return ARBITRO_ERR_TIMEOUT;
        if (n == 0) arb__net_wait(c->sock, ARB_READ | ARB_WRITE, arb__left(until));
    }
}

/* Reads until the broker hangs up: closing with unread bytes resets the
   connection, and that throws away what the broker has not read yet. */
static int arb__wait_for_hang_up(arbitro_client_t *c, uint64_t until) {
    uint8_t sink[4096];
#ifdef ARBITRO_TLS
    arb__tls_hang_up(c, 1);
#endif
#ifdef _WIN32
    shutdown(c->sock, SD_SEND);
#else
    shutdown(c->sock, SHUT_WR);
#endif
    for (;;) {
        size_t n;
        int rc = arb__net_recv(c->sock, sink, sizeof(sink), &n);
        if (rc == ARBITRO_ERR_CLOSED) return ARBITRO_OK;
        if (rc != ARBITRO_OK) return rc;
        if (arb__left(until) == 0) return ARBITRO_ERR_TIMEOUT;
        if (n == 0) arb__net_wait(c->sock, ARB_READ, arb__left(until));
    }
}

int arbitro_client_close(arbitro_client_t *c) {
    int rc = ARBITRO_OK;
    if (!c) return ARBITRO_OK;
    if (c->connected) {
        uint8_t *none;
        rc = arb__out(c, ARB_ACT_DISCONNECT, 0, 0, 0, 0, 0, &none);
        if (rc == ARBITRO_OK) rc = arb__drain_out(c, arb__now_ms() + ARB_CLOSE_MS);
        if (rc == ARBITRO_OK) rc = arb__wait_for_hang_up(c, arb__now_ms() + ARB_CLOSE_MS);
    } else if (c->wr_len > 0) {
        rc = ARBITRO_ERR_CLOSED;
    }
    if (!c->in_callback) {
        arb__free(c);
        return rc;
    }
    arb__drop_socket(c);
    c->ended = ARBITRO_ERR_CLOSED;
    c->closed_in_callback = 1;
    return rc;
}

int arbitro_client_is_connected(const arbitro_client_t *c) {
    return c ? c->connected : 0;
}

uint16_t arbitro_client_errcode(const arbitro_client_t *c) {
    return c ? c->errcode : 0;
}

/* ═══════════════════════════════════════════════════════════════════════════ */
/* TLS (behind #ifdef ARBITRO_TLS)                                            */
/* ═══════════════════════════════════════════════════════════════════════════ */

#ifdef ARBITRO_TLS
#include <openssl/err.h>
#include <openssl/ssl.h>

/* One per client: the CA that one client trusts is not for the others. */
static int arb__tls_init(arbitro_client_t *c) {
    SSL_CTX *ctx;
    if (c->tls_ctx) return ARBITRO_OK;
    ctx = SSL_CTX_new(TLS_client_method());
    if (!ctx) return ARBITRO_ERR_NOMEM;
    SSL_CTX_set_mode(ctx, SSL_MODE_ENABLE_PARTIAL_WRITE | SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    if (c->tls_ca_file[0]
            ? !SSL_CTX_load_verify_locations(ctx, c->tls_ca_file, NULL)
            : !SSL_CTX_set_default_verify_paths(ctx)) {
        SSL_CTX_free(ctx);
        return ARBITRO_ERR_CONNECT;
    }
    c->tls_ctx = ctx;
    return ARBITRO_OK;
}

static int arb__tls_handshake(arbitro_client_t *c, SSL *ssl, uint64_t until) {
    for (;;) {
        int n, err;
        ERR_clear_error();
        n = SSL_connect(ssl);
        if (n == 1) return ARBITRO_OK;
        err = SSL_get_error(ssl, n);
        if (err != SSL_ERROR_WANT_READ && err != SSL_ERROR_WANT_WRITE)
            return ARBITRO_ERR_HANDSHAKE;
        if (arb__left(until) == 0) return ARBITRO_ERR_TIMEOUT;
        arb__net_wait(c->sock, err == SSL_ERROR_WANT_READ ? ARB_READ : ARB_WRITE,
                      arb__left(until));
    }
}

static int arb__tls_connect(arbitro_client_t *c, uint64_t until) {
    SSL *ssl;
    int rc = arb__tls_init(c);
    if (rc != ARBITRO_OK) return rc;
    ssl = SSL_new((SSL_CTX *)c->tls_ctx);
    if (!ssl) return ARBITRO_ERR_NOMEM;
    SSL_set_verify(ssl, c->tls_verify ? SSL_VERIFY_PEER : SSL_VERIFY_NONE, NULL);
    if ((c->tls_verify && SSL_set1_host(ssl, c->tls_server_name) != 1) ||
        SSL_set_tlsext_host_name(ssl, c->tls_server_name) != 1 ||
        SSL_set_fd(ssl, (int)c->sock) != 1)
        rc = ARBITRO_ERR_CONNECT;
    if (rc == ARBITRO_OK) rc = arb__tls_handshake(c, ssl, until);
    if (rc != ARBITRO_OK) {
        SSL_free(ssl);
        return rc;
    }
    c->tls_ssl = ssl;
    return ARBITRO_OK;
}

static int arb__tls_result(SSL *ssl, int got, size_t *n) {
    *n = got > 0 ? (size_t)got : 0;
    if (got > 0) return ARBITRO_OK;
    switch (SSL_get_error(ssl, got)) {
    case SSL_ERROR_WANT_READ:
    case SSL_ERROR_WANT_WRITE:  return ARBITRO_OK;
    case SSL_ERROR_ZERO_RETURN: return ARBITRO_ERR_CLOSED;
    default:                    return ARBITRO_ERR_SOCKET;
    }
}

static int arb__tls_send(arbitro_client_t *c, const uint8_t *buf, size_t len, size_t *n) {
    SSL *ssl = (SSL *)c->tls_ssl;
    ERR_clear_error();
    return arb__tls_result(ssl, SSL_write(ssl, buf, arb__io_len(len)), n);
}

static int arb__tls_recv(arbitro_client_t *c, uint8_t *buf, size_t cap, size_t *n) {
    SSL *ssl = (SSL *)c->tls_ssl;
    ERR_clear_error();
    return arb__tls_result(ssl, SSL_read(ssl, buf, arb__io_len(cap)), n);
}

static void arb__tls_hang_up(arbitro_client_t *c, int politely) {
    if (!c->tls_ssl) return;
    ERR_clear_error();
    if (politely) (void)SSL_shutdown((SSL *)c->tls_ssl);
    SSL_free((SSL *)c->tls_ssl);
    c->tls_ssl = NULL;
}

static void arb__tls_free(arbitro_client_t *c) {
    if (c->tls_ctx) SSL_CTX_free((SSL_CTX *)c->tls_ctx);
    c->tls_ctx = NULL;
}

#endif /* ARBITRO_TLS */
