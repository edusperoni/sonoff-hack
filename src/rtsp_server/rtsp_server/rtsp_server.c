/*
 * Copyright (c) 2026 sonoff-hack contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, version 3.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

/*
 * RTSP server for the streams that avencode writes in shared memory.
 *
 * Streams: /av_stream/ch0 (H.264 + PCMA) and /av_stream/ch1 (H.264).
 * Transports: RTP over the RTSP connection (interleaved) or over UDP.
 *
 * The rings in shared memory are the only frame buffer: every client keeps
 * a cursor in them and builds one RTP packet at a time. A client that falls
 * behind skips to the newest key frame instead of being buffered.
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <stdint.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <getopt.h>
#include <sys/time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#include "ring.h"

#define MAX_CLIENTS     8
#define MAX_USERS       16
#define IN_SIZE         2048
#define OUT_SIZE        6144
#define RTP_PAYLOAD     1400
#define PACKET_MAX      (4 + 12 + 2 + RTP_PAYLOAD)
#define SNDBUF_SIZE     32768
#define SERVER_RTP_PORT 6970
/* A client further behind than this skips to the newest key frame */
#define MAX_LAG_MS      4000
/* No progress on a connection with pending data for this long: drop it */
#define STALL_MS        15000
/* UDP sessions must send a request (keep alive) within this time */
#define SESSION_TIMEOUT 60
#define SR_INTERVAL_MS  5000
#define CLOCK_WAIT_MS   2000
#define TICK_MS         15

#define TRACK_VIDEO     0
#define TRACK_AUDIO     1

struct track {
    int setup;
    int tcp;
    int channel;                /* interleaved RTP channel, RTCP is +1 */
    struct sockaddr_in dst;     /* UDP RTP destination, RTCP is port + 1 */
    uint16_t seq;
    uint32_t ssrc;
    uint32_t ts_base;
    uint32_t packets;
    uint32_t octets;
    uint64_t last_sr;

    int active;                 /* cursor points to a record to send */
    struct cursor cur;
    struct rec rec;
    uint32_t pos;               /* next payload byte to send */
    uint32_t nal_start;         /* current NAL unit, payload offsets */
    uint32_t nal_end;
    int fu;                     /* sending a fragmented NAL unit */
};

struct client {
    int fd;
    struct sockaddr_in peer;
    char in[IN_SIZE];
    int in_len;
    uint32_t skip;              /* bytes of body or interleaved data to drop */
    uint8_t out[OUT_SIZE];
    int out_len;
    int out_pos;
    uint64_t last_progress;
    time_t last_request;

    int stream;                 /* -1, 0 or 1 */
    char base[256];
    char session[16];
    int playing;
    uint64_t play_start;
    struct track tracks[2];
};

static struct ring rings[3];    /* ch0, ch1, audio */
static struct client clients[MAX_CLIENTS];
static char users[MAX_USERS][128];
static int nusers;
static int debug;
static int listen_fd = -1;
static int rtp_fd = -1;
static int rtcp_fd = -1;

#define LOG(...) do { if (debug) fprintf(stderr, __VA_ARGS__); } while (0)

static uint64_t now_ms(void)
{
    struct timespec ts;

    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t) ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void base64(const uint8_t *in, int n, char *out)
{
    static const char t[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    int i;

    for (i = 0; i + 2 < n; i += 3) {
        *out++ = t[in[i] >> 2];
        *out++ = t[((in[i] & 3) << 4) | (in[i + 1] >> 4)];
        *out++ = t[((in[i + 1] & 15) << 2) | (in[i + 2] >> 6)];
        *out++ = t[in[i + 2] & 63];
    }
    if (i < n) {
        *out++ = t[in[i] >> 2];
        if (i + 1 < n) {
            *out++ = t[((in[i] & 3) << 4) | (in[i + 1] >> 4)];
            *out++ = t[(in[i + 1] & 15) << 2];
        } else {
            *out++ = t[(in[i] & 3) << 4];
            *out++ = '=';
        }
        *out++ = '=';
    }
    *out = '\0';
}

static struct ring *video_ring(const struct client *c)
{
    return &rings[c->stream == 1 ? 1 : 0];
}

/* ------------------------------------------------------------------ output */

static void client_close(struct client *c)
{
    LOG("%s:%d closed\n", inet_ntoa(c->peer.sin_addr), ntohs(c->peer.sin_port));
    close(c->fd);
    memset(c, 0, sizeof(*c));
    c->fd = -1;
}

static int out_room(struct client *c)
{
    if (c->out_pos > 0 && c->out_pos == c->out_len) {
        c->out_pos = c->out_len = 0;
    } else if (c->out_pos > 0 && OUT_SIZE - c->out_len < PACKET_MAX) {
        memmove(c->out, c->out + c->out_pos, c->out_len - c->out_pos);
        c->out_len -= c->out_pos;
        c->out_pos = 0;
    }
    return OUT_SIZE - c->out_len;
}

static int out_append(struct client *c, const void *data, int n)
{
    if (out_room(c) < n)
        return -1;
    memcpy(c->out + c->out_len, data, n);
    c->out_len += n;
    return 0;
}

/* Returns -1 if the connection is gone */
static int flush(struct client *c, uint64_t now)
{
    ssize_t n;

    while (c->out_pos < c->out_len) {
        n = send(c->fd, c->out + c->out_pos, c->out_len - c->out_pos, MSG_NOSIGNAL | MSG_DONTWAIT);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            if (errno == EINTR)
                continue;
            return -1;
        }
        c->out_pos += n;
        c->last_progress = now;
    }
    if (c->out_pos == c->out_len) {
        c->out_pos = c->out_len = 0;
        c->last_progress = now;
    }
    return 0;
}

/* ----------------------------------------------------------------- RTP/RTCP */

static void send_packet(struct client *c, struct track *t, int rtcp, const uint8_t *pkt, int n)
{
    uint8_t hdr[4];
    struct sockaddr_in dst;

    if (t->tcp) {
        hdr[0] = '$';
        hdr[1] = t->channel + rtcp;
        hdr[2] = n >> 8;
        hdr[3] = n & 0xff;
        if (out_room(c) < n + 4)
            return;
        out_append(c, hdr, 4);
        out_append(c, pkt, n);
    } else {
        dst = t->dst;
        if (rtcp)
            dst.sin_port = htons(ntohs(dst.sin_port) + 1);
        sendto(rtcp ? rtcp_fd : rtp_fd, pkt, n, MSG_DONTWAIT, (struct sockaddr *) &dst, sizeof(dst));
    }
}

static void put32(uint8_t *p, uint32_t v)
{
    p[0] = v >> 24;
    p[1] = v >> 16;
    p[2] = v >> 8;
    p[3] = v;
}

/* The rings share one clock: the video ring, updated more often, maps it for both tracks */
static void send_sr(struct client *c, struct track *t, struct ring *r, uint64_t now)
{
    static int64_t wall_offset = INT64_MIN;
    uint8_t p[28];
    struct timeval tv;
    uint32_t media = ring_media_now(r, now);
    uint32_t rtp = t->ts_base + media * (t == &c->tracks[TRACK_VIDEO] ? 90 : 8);
    uint64_t wall;

    /* Wall clock read once: ntpd may slew or step it, which clients take as drift */
    if (wall_offset == INT64_MIN) {
        gettimeofday(&tv, NULL);
        wall_offset = (int64_t) tv.tv_sec * 1000 + tv.tv_usec / 1000 - (int64_t) now;
    }
    wall = now + wall_offset;
    p[0] = 0x80;
    p[1] = 200;
    p[2] = 0;
    p[3] = 6;
    put32(p + 4, t->ssrc);
    put32(p + 8, (uint32_t) (wall / 1000) + 2208988800u);
    put32(p + 12, (uint32_t) ((wall % 1000) * 4294967296ull / 1000));
    put32(p + 16, rtp);
    put32(p + 20, t->packets);
    put32(p + 24, t->octets);
    send_packet(c, t, 1, p, sizeof(p));
    t->last_sr = now;
}

static void rtp_header(uint8_t *p, struct track *t, int pt, int marker, uint32_t ts)
{
    p[0] = 0x80;
    p[1] = (marker ? 0x80 : 0) | pt;
    p[2] = t->seq >> 8;
    p[3] = t->seq & 0xff;
    put32(p + 4, ts);
    put32(p + 8, t->ssrc);
    t->seq++;
}

/* Offset of the next start code at or after pos, or len */
static uint32_t next_start_code(const struct ring *r, uint32_t base, uint32_t pos, uint32_t len)
{
    uint8_t buf[512];
    uint32_t n, i;

    while (pos + 3 <= len) {
        n = len - pos < sizeof(buf) ? len - pos : sizeof(buf);
        ring_read(r, base + pos, buf, n);
        for (i = 0; i + 3 <= n; i++)
            if (buf[i] == 0 && buf[i + 1] == 0 && buf[i + 2] == 1)
                return (i > 0 && buf[i - 1] == 0) ? pos + i - 1 : pos + i;
        if (n < 3)
            break;
        pos += n - 2;
    }
    return len;
}

/* Find the NAL unit that starts at or after t->pos. Returns 0 at the end of the frame. */
static int next_nal(const struct ring *r, struct track *t)
{
    uint32_t base = t->cur.off + REC_HDR_SIZE;
    uint32_t len = rec_payload_len(&t->rec);
    uint32_t sc = next_start_code(r, base, t->pos, len);
    uint8_t b[4];

    if (sc >= len)
        return 0;
    ring_read(r, base + sc, b, 4);
    t->nal_start = sc + (b[2] == 1 ? 3 : 4);
    if (t->nal_start >= len)
        return 0;
    t->nal_end = next_start_code(r, base, t->nal_start, len);
    t->pos = t->nal_start;
    t->fu = 0;
    return 1;
}

static void track_seek(struct track *t, struct cursor c)
{
    t->cur = c;
    t->active = 0;
}

/* Load the record at the cursor. Returns 1 if it is ready to send, 0 if not yet written. */
static int track_load(struct client *c, struct track *t, struct ring *r, int video)
{
    struct cursor k;
    uint32_t kts;

    if (t->active)
        return 1;
    if (ring_rec(r, t->cur, &t->rec) < 0) {
        if (ring_pending(r, t->cur))
            return 0;
        /* Overwritten: start again from the newest key frame */
        if (video) {
            if (ring_last_key(r, &k, NULL) < 0 || k.seq == t->cur.seq)
                return 0;
            LOG("%s: video cursor lost, seq %u -> %u\n", c->session, t->cur.seq, k.seq);
            t->cur = k;
        } else {
            if (ring_find_ts(r, ring_media_now(r, now_ms()), &k) < 0 || k.seq == t->cur.seq)
                return 0;
            t->cur = k;
        }
        if (ring_rec(r, t->cur, &t->rec) < 0)
            return 0;
    }
    if (video && (int32_t) (r->newest_ts - t->rec.ts) > MAX_LAG_MS &&
            ring_last_key(r, &k, &kts) == 0 && (int32_t) (k.seq - t->cur.seq) > 0) {
        LOG("%s: %u ms behind, skipping to key frame %u\n", c->session, r->newest_ts - t->rec.ts, k.seq);
        t->cur = k;
        if (ring_rec(r, t->cur, &t->rec) < 0)
            return 0;
    }
    t->active = 1;
    t->pos = 0;
    if (video && !next_nal(r, t)) {
        t->active = 0;
        t->cur = ring_after(r, t->cur, &t->rec);
        return 0;
    }
    return 1;
}

static void track_done(struct ring *r, struct track *t)
{
    t->active = 0;
    t->cur = ring_after(r, t->cur, &t->rec);
}

/* Build and queue the next video packet. Returns 1 if a packet was sent. */
static int video_packet(struct client *c, struct track *t, struct ring *r)
{
    uint8_t p[12 + 2 + RTP_PAYLOAD];
    uint8_t nal_hdr;
    uint32_t base = t->cur.off + REC_HDR_SIZE;
    uint32_t len = t->nal_end - t->pos, n, hl;
    int last_nal, last_part, marker;
    struct rec check;

    if (!t->fu && len <= RTP_PAYLOAD) {
        hl = 12;
        n = len;
        ring_read(r, base + t->pos, p + hl, n);
        last_part = 1;
    } else {
        if (!t->fu) {
            /* The NAL header is replaced by the FU indicator and header */
            t->fu = 1;
            t->pos++;
            len--;
        }
        ring_read(r, base + t->nal_start, &nal_hdr, 1);
        hl = 14;
        n = len < RTP_PAYLOAD ? len : RTP_PAYLOAD;
        last_part = n == len;
        p[12] = (nal_hdr & 0xe0) | 28;
        p[13] = (nal_hdr & 0x1f) | (t->pos == t->nal_start + 1 ? 0x80 : 0) | (last_part ? 0x40 : 0);
        ring_read(r, base + t->pos, p + hl, n);
    }

    /* The writer may have reused the record while we were copying it */
    if (ring_rec(r, t->cur, &check) < 0) {
        t->active = 0;
        return 0;
    }

    last_nal = last_part && t->nal_end >= rec_payload_len(&t->rec);
    marker = last_nal;
    rtp_header(p, t, 96, marker, t->ts_base + t->rec.ts * 90);
    send_packet(c, t, 0, p, hl + n);
    t->packets++;
    t->octets += hl + n - 12;
    t->pos += n;

    if (last_part) {
        if (last_nal || !next_nal(r, t))
            track_done(r, t);
    }
    return 1;
}

static int audio_packet(struct client *c, struct track *t, struct ring *r)
{
    uint8_t p[12 + 1280];
    uint32_t n = rec_payload_len(&t->rec);
    struct rec check;

    if (n > sizeof(p) - 12)
        n = sizeof(p) - 12;
    ring_read(r, t->cur.off + REC_HDR_SIZE, p + 12, n);
    if (ring_rec(r, t->cur, &check) < 0) {
        t->active = 0;
        return 0;
    }
    rtp_header(p, t, 8, 1, t->ts_base + t->rec.ts * 8);
    send_packet(c, t, 0, p, 12 + n);
    t->packets++;
    t->octets += n;
    track_done(r, t);
    return 1;
}

/* Queue packets while there is room and data. Returns -1 if the connection is gone. */
static int pump(struct client *c, uint64_t now)
{
    struct track *v = &c->tracks[TRACK_VIDEO];
    struct track *a = &c->tracks[TRACK_AUDIO];
    struct ring *vr = video_ring(c), *ar = &rings[2];
    struct cursor k;
    int budget = 200, va, aa;

    if (flush(c, now) < 0)
        return -1;
    /* Clients align the tracks with the first sender reports: they must be right */
    if (!ring_clock_ready(vr) && (int64_t) (now - c->play_start) < CLOCK_WAIT_MS)
        return 0;
    if (v->setup && now - v->last_sr >= SR_INTERVAL_MS)
        send_sr(c, v, vr, now);
    if (a->setup && now - a->last_sr >= SR_INTERVAL_MS)
        send_sr(c, a, vr, now);
    while (budget-- > 0) {
        if (out_room(c) < PACKET_MAX + 4) {
            if (flush(c, now) < 0)
                return -1;
            if (out_room(c) < PACKET_MAX + 4)
                break;
        }
        va = v->setup && track_load(c, v, vr, 1);
        aa = a->setup && track_load(c, a, ar, 0);
        if (va && aa && (int32_t) (v->rec.ts - a->rec.ts) > 1000 &&
                ring_find_ts(ar, v->rec.ts, &k) == 0 && k.seq != a->cur.seq) {
            /* Video skipped ahead: audio follows */
            track_seek(a, k);
            continue;
        }
        if (aa && (!va || (int32_t) (a->rec.ts - v->rec.ts) <= 0))
            audio_packet(c, a, ar);
        else if (va)
            video_packet(c, v, vr);
        else
            break;
    }
    return flush(c, now);
}

/* --------------------------------------------------------------------- RTSP */

static const char *header(const char *req, const char *name, char *val, int size)
{
    const char *p = req;
    int nl = strlen(name), n;

    while ((p = strchr(p, '\n')) != NULL) {
        p++;
        if (strncasecmp(p, name, nl) == 0 && p[nl] == ':') {
            p += nl + 1;
            while (*p == ' ' || *p == '\t')
                p++;
            for (n = 0; p[n] && p[n] != '\r' && p[n] != '\n' && n < size - 1; n++)
                val[n] = p[n];
            val[n] = '\0';
            return val;
        }
    }
    return NULL;
}

static void reply(struct client *c, int code, const char *status, const char *cseq, const char *extra, const char *body)
{
    char buf[2048];
    int n;

    n = snprintf(buf, sizeof(buf), "RTSP/1.0 %d %s\r\nCSeq: %s\r\nServer: sonoff-hack\r\n%s",
            code, status, cseq ? cseq : "0", extra ? extra : "");
    if (c->session[0] && code == 200)
        n += snprintf(buf + n, sizeof(buf) - n, "Session: %s;timeout=%d\r\n", c->session, SESSION_TIMEOUT);
    if (body)
        n += snprintf(buf + n, sizeof(buf) - n, "Content-Length: %d\r\n\r\n%s", (int) strlen(body), body);
    else
        n += snprintf(buf + n, sizeof(buf) - n, "\r\n");
    if (n >= (int) sizeof(buf) || out_append(c, buf, n) < 0)
        LOG("reply dropped\n");
}

static int authorized(const char *req)
{
    char val[256];
    int i;

    if (nusers == 0)
        return 1;
    if (header(req, "Authorization", val, sizeof(val)) == NULL || strncasecmp(val, "Basic ", 6) != 0)
        return 0;
    for (i = 0; i < nusers; i++)
        if (strcmp(val + 6, users[i]) == 0)
            return 1;
    return 0;
}

static int url_stream(const char *url)
{
    const char *p = strstr(url, "/av_stream/");

    if (p == NULL)
        return -2;
    p += strlen("/av_stream/");
    if (strncmp(p, "ch0", 3) == 0 && (p[3] == '\0' || p[3] == '/'))
        return 0;
    if (strncmp(p, "ch1", 3) == 0 && (p[3] == '\0' || p[3] == '/'))
        return 1;
    /* Track url resolved without the stream (av_stream/trackID=0) */
    if (strncmp(p, "trackID=", 8) == 0 || *p == '\0')
        return -1;
    return -2;
}

static void set_base(struct client *c, const char *url)
{
    int n = snprintf(c->base, sizeof(c->base), "%s", url);

    while (n > 0 && c->base[n - 1] == '/')
        c->base[--n] = '\0';
    if (n < (int) sizeof(c->base) - 1) {
        c->base[n] = '/';
        c->base[n + 1] = '\0';
    }
}

static void describe(struct client *c, const char *cseq)
{
    struct ring *r = video_ring(c);
    char sdp[1024], sps[128], pps[128], extra[320], fmtp[400] = "";
    int n;

    ring_update(r, now_ms());
    if (r->sps_len >= 4 && r->pps_len > 0) {
        base64(r->sps, r->sps_len, sps);
        base64(r->pps, r->pps_len, pps);
        snprintf(fmtp, sizeof(fmtp), "a=fmtp:96 packetization-mode=1;profile-level-id=%02X%02X%02X;sprop-parameter-sets=%s,%s\r\n",
                r->sps[1], r->sps[2], r->sps[3], sps, pps);
    }
    n = snprintf(sdp, sizeof(sdp),
            "v=0\r\n"
            "o=- %u 1 IN IP4 0.0.0.0\r\n"
            "s=Session\r\n"
            "c=IN IP4 0.0.0.0\r\n"
            "t=0 0\r\n"
            "a=control:*\r\n"
            "a=range:npt=0-\r\n"
            "m=video 0 RTP/AVP 96\r\n"
            "a=rtpmap:96 H264/90000\r\n"
            "%s"
            "a=control:trackID=0\r\n",
            (unsigned) time(NULL), fmtp);
    if (c->stream == 0)
        snprintf(sdp + n, sizeof(sdp) - n,
                "m=audio 0 RTP/AVP 8\r\n"
                "a=rtpmap:8 PCMA/8000/1\r\n"
                "a=control:trackID=1\r\n");
    snprintf(extra, sizeof(extra), "Content-Base: %s\r\nContent-Type: application/sdp\r\n", c->base);
    reply(c, 200, "OK", cseq, extra, sdp);
}

static void setup(struct client *c, const char *req, const char *url, const char *cseq)
{
    char tr[256], extra[384];
    const char *p;
    struct track *t;
    int id = 0, a, b;

    p = strstr(url, "trackID=");
    if (p)
        id = atoi(p + 8);
    if (id < 0 || id > 1 || (id == TRACK_AUDIO && c->stream != 0)) {
        reply(c, 404, "Not Found", cseq, NULL, NULL);
        return;
    }
    if (header(req, "Transport", tr, sizeof(tr)) == NULL) {
        reply(c, 461, "Unsupported Transport", cseq, NULL, NULL);
        return;
    }
    t = &c->tracks[id];
    memset(t, 0, sizeof(*t));
    t->ssrc = ((uint32_t) rand() << 16) ^ (uint32_t) rand();
    t->ts_base = ((uint32_t) rand() << 16) ^ (uint32_t) rand();
    t->seq = rand();

    if (strstr(tr, "RTP/AVP/TCP")) {
        t->tcp = 1;
        p = strstr(tr, "interleaved=");
        if (p && sscanf(p + 12, "%d-%d", &a, &b) >= 1)
            t->channel = a;
        else
            t->channel = id * 2;
        snprintf(extra, sizeof(extra), "Transport: RTP/AVP/TCP;unicast;interleaved=%d-%d;ssrc=%08X\r\n",
                t->channel, t->channel + 1, t->ssrc);
    } else {
        p = strstr(tr, "client_port=");
        if (p == NULL || sscanf(p + 12, "%d-%d", &a, &b) < 1 || rtp_fd < 0) {
            reply(c, 461, "Unsupported Transport", cseq, NULL, NULL);
            return;
        }
        t->dst = c->peer;
        t->dst.sin_port = htons(a);
        snprintf(extra, sizeof(extra), "Transport: RTP/AVP;unicast;client_port=%d-%d;server_port=%d-%d;ssrc=%08X\r\n",
                a, a + 1, SERVER_RTP_PORT, SERVER_RTP_PORT + 1, t->ssrc);
    }
    t->setup = 1;
    if (c->session[0] == '\0')
        snprintf(c->session, sizeof(c->session), "%08X", ((uint32_t) rand() << 16) ^ (uint32_t) rand());
    reply(c, 200, "OK", cseq, extra, NULL);
}

static void play(struct client *c, const char *cseq)
{
    struct track *v = &c->tracks[TRACK_VIDEO], *a = &c->tracks[TRACK_AUDIO];
    struct ring *vr = video_ring(c);
    struct cursor k;
    uint32_t kts = 0;
    char extra[700];
    int n = 0;

    if (!v->setup && !a->setup) {
        reply(c, 455, "Method Not Valid in This State", cseq, NULL, NULL);
        return;
    }
    if (!c->playing) {
        ring_update(vr, now_ms());
        ring_update(&rings[2], now_ms());
        /* Start from the newest key frame: the picture appears at once */
        if (ring_last_key(vr, &k, &kts) == 0) {
            track_seek(v, k);
        } else {
            k.off = vr->next.off;
            k.seq = vr->next.seq;
            kts = vr->newest_ts;
            track_seek(v, k);
        }
        if (a->setup && ring_find_ts(&rings[2], kts, &k) == 0)
            track_seek(a, k);
        else if (a->setup)
            track_seek(a, rings[2].next);
        v->last_sr = a->last_sr = 0;
        c->play_start = now_ms();
    }
    n = snprintf(extra, sizeof(extra), "Range: npt=0.000-\r\nRTP-Info: ");
    if (v->setup)
        n += snprintf(extra + n, sizeof(extra) - n, "url=%strackID=0;seq=%u;rtptime=%u%s",
                c->base, v->seq, v->ts_base + kts * 90, a->setup ? "," : "");
    if (a->setup)
        n += snprintf(extra + n, sizeof(extra) - n, "url=%strackID=1;seq=%u;rtptime=%u",
                c->base, a->seq, a->ts_base + kts * 8);
    snprintf(extra + n, sizeof(extra) - n, "\r\n");
    c->playing = 1;
    reply(c, 200, "OK", cseq, extra, NULL);
}

static void handle_request(struct client *c, const char *req)
{
    char method[32], url[256], cseq[16] = "0", val[64];
    int stream;

    if (sscanf(req, "%31s %255s", method, url) != 2)
        return;
    header(req, "CSeq", cseq, sizeof(cseq));
    c->last_request = time(NULL);
    LOG("%s:%d %s %s\n", inet_ntoa(c->peer.sin_addr), ntohs(c->peer.sin_port), method, url);

    if (strcmp(method, "OPTIONS") == 0) {
        reply(c, 200, "OK", cseq, "Public: OPTIONS, DESCRIBE, SETUP, TEARDOWN, PLAY, PAUSE, GET_PARAMETER, SET_PARAMETER\r\n", NULL);
        return;
    }
    if (strcmp(method, "GET_PARAMETER") == 0 || strcmp(method, "SET_PARAMETER") == 0) {
        reply(c, 200, "OK", cseq, NULL, NULL);
        return;
    }
    if (!authorized(req)) {
        reply(c, 401, "Unauthorized", cseq, "WWW-Authenticate: Basic realm=\"RTSPD\"\r\n", NULL);
        return;
    }

    stream = url_stream(url);
    if (stream >= 0 && c->stream >= 0 && stream != c->stream && c->session[0]) {
        reply(c, 459, "Aggregate Operation Not Allowed", cseq, NULL, NULL);
        return;
    }
    if (stream == -2 || (stream == -1 && c->stream < 0)) {
        reply(c, 404, "Not Found", cseq, NULL, NULL);
        return;
    }
    if (stream >= 0)
        c->stream = stream;

    if (strcmp(method, "DESCRIBE") == 0) {
        set_base(c, url);
        describe(c, cseq);
    } else if (strcmp(method, "SETUP") == 0) {
        if (c->session[0] && header(req, "Session", val, sizeof(val)) && strncmp(val, c->session, strlen(c->session)) != 0) {
            reply(c, 454, "Session Not Found", cseq, NULL, NULL);
            return;
        }
        if (c->base[0] == '\0')
            set_base(c, url);
        setup(c, req, url, cseq);
    } else if (strcmp(method, "PLAY") == 0) {
        play(c, cseq);
    } else if (strcmp(method, "PAUSE") == 0) {
        c->playing = 0;
        reply(c, 200, "OK", cseq, NULL, NULL);
    } else if (strcmp(method, "TEARDOWN") == 0) {
        c->playing = 0;
        memset(c->tracks, 0, sizeof(c->tracks));
        reply(c, 200, "OK", cseq, NULL, NULL);
        c->session[0] = '\0';
    } else {
        reply(c, 501, "Not Implemented", cseq, NULL, NULL);
    }
}

/* Returns -1 if the connection must be closed */
static int client_read(struct client *c)
{
    char *end;
    ssize_t n;
    int used, len;
    char cl[16];

    n = recv(c->fd, c->in + c->in_len, IN_SIZE - 1 - c->in_len, MSG_DONTWAIT);
    if (n == 0)
        return -1;
    if (n < 0)
        return (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) ? 0 : -1;
    c->in_len += n;

    for (;;) {
        if (c->skip > 0) {
            used = c->skip < (uint32_t) c->in_len ? (int) c->skip : c->in_len;
            memmove(c->in, c->in + used, c->in_len - used);
            c->in_len -= used;
            c->skip -= used;
            if (c->skip > 0)
                return 0;
        }
        if (c->in_len == 0)
            return 0;
        if (c->in[0] == '$') {
            /* Interleaved data from the client (RTCP receiver reports) */
            if (c->in_len < 4)
                return 0;
            c->skip = 4 + (((uint8_t) c->in[2] << 8) | (uint8_t) c->in[3]);
            continue;
        }
        c->in[c->in_len] = '\0';
        end = strstr(c->in, "\r\n\r\n");
        if (end == NULL)
            return c->in_len >= IN_SIZE - 1 ? -1 : 0;
        *end = '\0';
        used = end + 4 - c->in;
        handle_request(c, c->in);
        len = header(c->in, "Content-Length", cl, sizeof(cl)) ? atoi(cl) : 0;
        memmove(c->in, c->in + used, c->in_len - used);
        c->in_len -= used;
        if (len > 0)
            c->skip = len;
    }
}

/* --------------------------------------------------------------------- main */

static int udp_socket(int port)
{
    struct sockaddr_in a;
    int fd = socket(AF_INET, SOCK_DGRAM, 0);

    if (fd < 0)
        return -1;
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(port);
    if (bind(fd, (struct sockaddr *) &a, sizeof(a)) < 0) {
        close(fd);
        return -1;
    }
    fcntl(fd, F_SETFL, O_NONBLOCK);
    return fd;
}

static void accept_client(uint64_t now)
{
    struct sockaddr_in a;
    socklen_t al = sizeof(a);
    int fd = accept(listen_fd, (struct sockaddr *) &a, &al), i, v;

    if (fd < 0)
        return;
    for (i = 0; i < MAX_CLIENTS && clients[i].fd >= 0; i++)
        ;
    if (i == MAX_CLIENTS) {
        close(fd);
        return;
    }
    fcntl(fd, F_SETFL, O_NONBLOCK);
    v = SNDBUF_SIZE;
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &v, sizeof(v));
    v = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &v, sizeof(v));
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &v, sizeof(v));

    memset(&clients[i], 0, sizeof(clients[i]));
    clients[i].fd = fd;
    clients[i].peer = a;
    clients[i].stream = -1;
    clients[i].last_progress = now;
    clients[i].last_request = time(NULL);
    LOG("%s:%d connected\n", inet_ntoa(a.sin_addr), ntohs(a.sin_port));
}

static void usage(const char *prog)
{
    fprintf(stderr, "Usage: %s [-p port] [-u user:password]... [-d]\n", prog);
}

int main(int argc, char **argv)
{
    struct pollfd fds[MAX_CLIENTS + 1];
    struct sockaddr_in a;
    struct client *c;
    int port = 554, opt, i, n, playing, tcp;
    uint64_t now;
    time_t t;

    while ((opt = getopt(argc, argv, "p:u:dh")) != -1) {
        switch (opt) {
        case 'p':
            port = atoi(optarg);
            break;
        case 'u':
            if (nusers < MAX_USERS && strlen(optarg) < 90)
                base64((const uint8_t *) optarg, strlen(optarg), users[nusers++]);
            break;
        case 'd':
            debug = 1;
            break;
        default:
            usage(argv[0]);
            return 1;
        }
    }

    signal(SIGPIPE, SIG_IGN);
    srand(time(NULL) ^ getpid());
    for (i = 0; i < MAX_CLIENTS; i++)
        clients[i].fd = -1;
    ring_init(&rings[0], RING_KEY_CH0, 1);
    ring_init(&rings[1], RING_KEY_CH1, 1);
    ring_init(&rings[2], RING_KEY_AUDIO, 0);

    listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    memset(&a, 0, sizeof(a));
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(port);
    if (bind(listen_fd, (struct sockaddr *) &a, sizeof(a)) < 0 || listen(listen_fd, 8) < 0) {
        perror("listen");
        return 1;
    }
    fcntl(listen_fd, F_SETFL, O_NONBLOCK);
    rtp_fd = udp_socket(SERVER_RTP_PORT);
    rtcp_fd = udp_socket(SERVER_RTP_PORT + 1);

    for (;;) {
        fds[0].fd = listen_fd;
        fds[0].events = POLLIN;
        playing = 0;
        for (i = 0; i < MAX_CLIENTS; i++) {
            c = &clients[i];
            fds[i + 1].fd = c->fd;
            fds[i + 1].events = 0;
            fds[i + 1].revents = 0;
            if (c->fd < 0)
                continue;
            fds[i + 1].events = POLLIN | (c->out_pos < c->out_len ? POLLOUT : 0);
            playing |= c->playing;
        }
        n = poll(fds, MAX_CLIENTS + 1, playing ? TICK_MS : 1000);
        if (n < 0 && errno != EINTR)
            break;
        now = now_ms();
        t = time(NULL);

        if (fds[0].revents & POLLIN)
            accept_client(now);
        for (i = 0; i < 3; i++)
            if (playing)
                ring_update(&rings[i], now);

        for (i = 0; i < MAX_CLIENTS; i++) {
            c = &clients[i];
            if (c->fd < 0)
                continue;
            if ((fds[i + 1].revents & (POLLERR | POLLHUP | POLLNVAL)) ||
                    ((fds[i + 1].revents & POLLIN) && client_read(c) < 0)) {
                client_close(c);
                continue;
            }
            if (c->playing ? pump(c, now) < 0 : flush(c, now) < 0) {
                client_close(c);
                continue;
            }
            tcp = c->tracks[0].tcp || c->tracks[1].tcp;
            if (c->out_pos < c->out_len && now - c->last_progress > STALL_MS) {
                LOG("%s: stalled\n", c->session);
                client_close(c);
            } else if (!tcp && t - c->last_request > SESSION_TIMEOUT * 2) {
                LOG("%s: session timeout\n", c->session);
                client_close(c);
            }
        }
    }
    return 0;
}
