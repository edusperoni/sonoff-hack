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
 * Read-only access to the frame rings that avencode writes in SysV shared
 * memory (the same ones the stock rtspd reads).
 *
 * Segment: 32 bytes of header, then a data area of (size - 32) bytes.
 *   header words: size, tail, head, used bytes, records, 0, oldest seq, newest seq
 *   tail and head are offsets in the data area: tail is the first byte of
 *   the oldest record, head is the end of the newest one.
 * Record: 32 bytes of header ("DY01", len, ?, key, seq, timestamp in ms,
 *   width | height << 16, 0), then len - 24 bytes of payload. Records are
 *   contiguous modulo the data area, so a record can wrap around its end.
 *   Video payload is H.264 Annex B: key frames carry SPS and PPS.
 * When it needs room, avencode drops the oldest records, a GOP at a time.
 */

#ifndef RING_H
#define RING_H

#include <stdint.h>
#include <sys/types.h>

#define RING_KEY_CH0    0x0a0b014a
#define RING_KEY_CH1    0x140b014a
#define RING_KEY_AUDIO  0x320b014a

#define REC_HDR_SIZE    32
#define RING_KEYFRAMES  8
#define PARAM_SET_MAX   64

struct rec {
    uint32_t magic;
    uint32_t len;
    uint32_t type;
    uint32_t key;
    uint32_t seq;
    uint32_t ts;
    uint32_t size;
    uint32_t pad;
};

struct cursor {
    uint32_t off;
    uint32_t seq;
};

struct ring {
    key_t key;
    const uint8_t *shm;
    uint32_t dsize;
    int video;

    /* Records up to (excluding) next have been indexed */
    int indexed;
    struct cursor next;
    uint32_t newest_ts;
    uint32_t newest_seq;
    /* now - timestamp of the records, smallest seen: the clock offset of
     * avencode plus its minimum latency */
    int64_t offset;
    int64_t offset_window;
    uint64_t window_start;
    int clock_samples;
    uint64_t last_update;

    /* Most recent key frames, newest last */
    int nkeys;
    struct cursor keys[RING_KEYFRAMES];
    uint32_t key_ts[RING_KEYFRAMES];

    uint8_t sps[PARAM_SET_MAX];
    int sps_len;
    uint8_t pps[PARAM_SET_MAX];
    int pps_len;
};

void ring_init(struct ring *r, key_t key, int video);
/* Attach if needed and index the new records. Returns 0 if the ring is usable. */
int ring_update(struct ring *r, uint64_t now_ms);

void ring_read(const struct ring *r, uint32_t off, void *dst, uint32_t n);
/* Header of the record at c, if it is still in the ring and is the expected one */
int ring_rec(const struct ring *r, struct cursor c, struct rec *rec);
/* 1 if c is where the next record will be written */
int ring_pending(const struct ring *r, struct cursor c);
/* Cursor of the record after c (that may not exist yet) */
struct cursor ring_after(const struct ring *r, struct cursor c, const struct rec *rec);
/* The newest key frame, or -1 */
int ring_last_key(const struct ring *r, struct cursor *c, uint32_t *ts);
/* The oldest record with a timestamp >= ts, else the newest one */
int ring_find_ts(const struct ring *r, uint32_t ts, struct cursor *c);
/* Media time (ms, the clock of the record timestamps, common to all the rings) that corresponds to now */
uint32_t ring_media_now(const struct ring *r, uint64_t now_ms);
/* 1 once ring_media_now is accurate */
int ring_clock_ready(const struct ring *r);

static inline uint32_t rec_payload_len(const struct rec *rec)
{
    return rec->len - (REC_HDR_SIZE - 8);
}

#endif
