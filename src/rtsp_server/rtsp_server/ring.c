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

#include <string.h>
#include <sys/ipc.h>
#include <sys/shm.h>

#include "ring.h"

#define REC_MAGIC       0x31305944      /* "DY01" */
#define MAX_REC_LEN     (1024 * 1024)
#define OFFSET_WINDOW_MS 30000
/* Records are only timed when the ring is polled at least this often */
#define FRESH_POLL_MS   50
#define CLOCK_SAMPLES   10
#define CLOCK_JUMP_MS   500

void ring_init(struct ring *r, key_t key, int video)
{
    memset(r, 0, sizeof(*r));
    r->key = key;
    r->video = video;
}

static int ring_attach(struct ring *r)
{
    struct shmid_ds ds;
    void *p;
    int id = shmget(r->key, 0, 0);

    if (id < 0 || shmctl(id, IPC_STAT, &ds) < 0 || ds.shm_segsz <= REC_HDR_SIZE)
        return -1;
    p = shmat(id, NULL, SHM_RDONLY);
    if (p == (void *) -1)
        return -1;
    r->shm = p;
    r->dsize = ds.shm_segsz - REC_HDR_SIZE;
    return 0;
}

void ring_read(const struct ring *r, uint32_t off, void *dst, uint32_t n)
{
    const uint8_t *data = r->shm + REC_HDR_SIZE;
    uint32_t first;

    off %= r->dsize;
    first = r->dsize - off;
    if (first >= n) {
        memcpy(dst, data + off, n);
    } else {
        memcpy(dst, data + off, first);
        memcpy((uint8_t *) dst + first, data, n - first);
    }
}

static void ring_header(const struct ring *r, uint32_t *tail, uint32_t *used)
{
    uint32_t h[8];

    memcpy(h, r->shm, sizeof(h));
    *tail = h[1] % r->dsize;
    *used = h[3] < r->dsize ? h[3] : r->dsize;
}

int ring_rec(const struct ring *r, struct cursor c, struct rec *rec)
{
    uint32_t tail, used;

    if (r->shm == NULL)
        return -1;
    ring_header(r, &tail, &used);
    if ((c.off + r->dsize - tail) % r->dsize >= used)
        return -1;
    ring_read(r, c.off, rec, sizeof(*rec));
    if (rec->magic != REC_MAGIC || rec->seq != c.seq ||
            rec->len < REC_HDR_SIZE - 8 || rec->len > MAX_REC_LEN)
        return -1;
    return 0;
}

int ring_pending(const struct ring *r, struct cursor c)
{
    uint32_t h[8];

    if (r->shm == NULL)
        return 0;
    memcpy(h, r->shm, sizeof(h));
    return c.seq == h[7] + 1 && c.off == h[2] % r->dsize;
}

struct cursor ring_after(const struct ring *r, struct cursor c, const struct rec *rec)
{
    struct cursor n;

    n.off = (c.off + rec->len + 8) % r->dsize;
    n.seq = c.seq + 1;
    return n;
}

static void find_param_sets(struct ring *r, struct cursor c, const struct rec *rec)
{
    uint8_t buf[256];
    uint32_t n = rec_payload_len(rec);
    uint32_t i, start, end;
    int type;

    if (n > sizeof(buf))
        n = sizeof(buf);
    ring_read(r, c.off + REC_HDR_SIZE, buf, n);
    for (i = 0; i + 3 < n; i++) {
        if (buf[i] != 0 || buf[i + 1] != 0 || buf[i + 2] != 1)
            continue;
        start = i + 3;
        for (end = start; end + 2 < n; end++)
            if (buf[end] == 0 && buf[end + 1] == 0 && (buf[end + 2] == 1 || buf[end + 2] == 0))
                break;
        if (end + 2 >= n)
            end = n;
        type = buf[start] & 0x1f;
        if (type == 7 && end - start <= PARAM_SET_MAX) {
            memcpy(r->sps, buf + start, end - start);
            r->sps_len = end - start;
        } else if (type == 8 && end - start <= PARAM_SET_MAX) {
            memcpy(r->pps, buf + start, end - start);
            r->pps_len = end - start;
        } else if (type == 5 || type == 1) {
            break;
        }
        i = end - 1;
    }
}

static void add_key(struct ring *r, struct cursor c, uint32_t ts)
{
    if (r->nkeys == RING_KEYFRAMES) {
        memmove(r->keys, r->keys + 1, sizeof(r->keys[0]) * (RING_KEYFRAMES - 1));
        memmove(r->key_ts, r->key_ts + 1, sizeof(r->key_ts[0]) * (RING_KEYFRAMES - 1));
        r->nkeys--;
    }
    r->keys[r->nkeys] = c;
    r->key_ts[r->nkeys] = ts;
    r->nkeys++;
}

/*
 * Records seen as soon as they are written give the offset of the clocks.
 * Once known it stays fixed, as any change shifts the time of the sender
 * reports: it only moves when the clocks clearly jumped.
 */
static void observe_offset(struct ring *r, int64_t offset, uint64_t now_ms)
{
    int64_t error;

    if (r->clock_samples < CLOCK_SAMPLES) {
        if (r->clock_samples == 0 || offset < r->offset)
            r->offset = offset;
        r->clock_samples++;
        r->window_start = now_ms;
        r->offset_window = offset;
        return;
    }
    if (offset < r->offset_window)
        r->offset_window = offset;
    if (now_ms - r->window_start >= OFFSET_WINDOW_MS) {
        error = r->offset_window - r->offset;
        if (error > CLOCK_JUMP_MS || error < -CLOCK_JUMP_MS)
            r->offset = r->offset_window;
        r->offset_window = offset;
        r->window_start = now_ms;
    }
}

int ring_update(struct ring *r, uint64_t now_ms)
{
    uint32_t h[8];
    struct rec rec;
    int n, fresh;

    if (r->shm == NULL && ring_attach(r) < 0)
        return -1;

    memcpy(h, r->shm, sizeof(h));
    if (h[3] == 0 || h[4] == 0)
        return -1;

    fresh = r->indexed && r->last_update != 0 && now_ms - r->last_update <= FRESH_POLL_MS;
    r->last_update = now_ms;
    if (!r->indexed) {
        /* Start from the oldest record and remember every key frame */
        r->next.off = h[1] % r->dsize;
        r->next.seq = h[6];
        r->nkeys = 0;
        r->indexed = 1;
    }

    /* A walk never needs more records than the ring holds */
    for (n = 0; n <= (int) h[4] + 1; n++) {
        if (ring_rec(r, r->next, &rec) < 0) {
            /* Not written yet, or overwritten while we were not looking */
            if (r->next.seq - h[7] != 1) {
                r->indexed = 0;
                return n > 0 || r->nkeys > 0 ? 0 : -1;
            }
            break;
        }
        if (rec.key == 1) {
            add_key(r, r->next, rec.ts);
            if (r->video)
                find_param_sets(r, r->next, &rec);
        }
        if (fresh)
            observe_offset(r, (int64_t) now_ms - rec.ts, now_ms);
        r->newest_ts = rec.ts;
        r->newest_seq = rec.seq;
        r->next = ring_after(r, r->next, &rec);
    }
    return 0;
}

int ring_last_key(const struct ring *r, struct cursor *c, uint32_t *ts)
{
    struct rec rec;
    int i;

    for (i = r->nkeys - 1; i >= 0; i--) {
        if (ring_rec(r, r->keys[i], &rec) == 0) {
            *c = r->keys[i];
            if (ts)
                *ts = r->key_ts[i];
            return 0;
        }
    }
    return -1;
}

int ring_find_ts(const struct ring *r, uint32_t ts, struct cursor *c)
{
    uint32_t h[8];
    struct cursor cur, last;
    struct rec rec;
    int n, found = 0;

    if (r->shm == NULL)
        return -1;
    memcpy(h, r->shm, sizeof(h));
    cur.off = h[1] % r->dsize;
    cur.seq = h[6];
    for (n = 0; n <= (int) h[4]; n++) {
        if (ring_rec(r, cur, &rec) < 0)
            break;
        last = cur;
        found = 1;
        if ((int32_t) (rec.ts - ts) >= 0) {
            *c = cur;
            return 0;
        }
        cur = ring_after(r, cur, &rec);
    }
    if (!found)
        return -1;
    *c = last;
    return 0;
}

int ring_clock_ready(const struct ring *r)
{
    return r->clock_samples >= CLOCK_SAMPLES;
}

uint32_t ring_media_now(const struct ring *r, uint64_t now_ms)
{
    if (r->clock_samples == 0)
        return r->newest_ts;
    return (uint32_t) ((int64_t) now_ms - r->offset);
}
