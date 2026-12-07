#include "cachelab.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <pthread.h>

static pthread_mutex_t output_lock = PTHREAD_MUTEX_INITIALIZER;

/* ---------- Provided thread-safe event output ---------- */

void output_event(event_context_t *ev, const char *fmt, ...) {
    (void)ev;
    pthread_mutex_lock(&output_lock);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    putchar('\n');
    fflush(stdout);
    pthread_mutex_unlock(&output_lock);
}

#define UNFINISHED(name) do { \
    fprintf(stderr, "TODO cache.c: implement %s\n", name); \
    exit(EXIT_FAILURE); \
} while (0)

/* ---------- Provided eviction and insertion helpers (caller holds cache lock) ---------- */

cache_entry_t *evict_fifo_select(cache_t *cache) {
    return cache->policy_head;
}

cache_entry_t *evict_clock_select(cache_t *cache) {
    if (!cache->clock_hand)
        return NULL;

    for (;;) {
        cache_entry_t *candidate = cache->clock_hand;
        cache_entry_t *succ = policy_successor(cache, candidate);

        if (candidate->reference_bit == 1) {
            candidate->reference_bit = 0;
            cache->clock_hand = succ;
            continue;
        }

        cache->clock_hand = succ;
        return candidate;
    }
}

static void evict_one(cache_t *cache, cache_entry_t *victim, event_context_t *ev) {
    output_event(ev, "EVICT req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, victim->key,
                 pool_offset(&cache->pool, victim->payload),
                 victim->requested_size);

    index_remove(cache, victim);
    policy_remove(cache, victim);
    cache->occupancy -= victim->requested_size;
    cache->evictions++;
    pool_free(&cache->pool, victim->payload, ev);
}

/* Allocate space in pool (evicting victims as needed) and insert entry.
 * Caller must hold the cache lock and ensure size <= pool.size - HEADER_SIZE. */
static int allocate_and_insert(cache_t *cache, request_t *req, size_t size,
                               event_context_t *ev) {
    void *payload = pool_try_alloc(&cache->pool, size);
    while (!payload) {
        cache_entry_t *victim = (cache->eviction_policy == EVICT_FIFO)
                                    ? evict_fifo_select(cache)
                                    : evict_clock_select(cache);
        if (!victim)
            break;
        evict_one(cache, victim, ev);
        payload = pool_try_alloc(&cache->pool, size);
    }

    if (!payload)
        return -1;

    cache_entry_t *entry = &req->entry_storage;
    memcpy(entry->key, req->key, KEY_MAX);
    entry->key[KEY_MAX] = '\0';
    entry->requested_size = size;
    entry->payload = payload;
    entry->reference_bit = 1;
    entry->active = 0;

    index_insert(cache, entry);
    policy_append(cache, entry);
    cache->occupancy += size;

    output_event(ev, "ALLOC req=%zu client=%d key=%s addr=%zu size=%zu",
                 ev->req_seq, ev->client_id, req->key,
                 pool_offset(&cache->pool, payload), size);
    return 0;
}

/* ---------- Student work: synchronization and in-flight state ---------- */

typedef enum {
    OUTCOME_ACTIVE = 0,
    OUTCOME_SUCCESS,
    OUTCOME_FAIL,
    OUTCOME_REJECTED,
    OUTCOME_ABORTED
} inflight_status_t;

typedef struct inflight_entry {
    char key[KEY_BUF];
    inflight_status_t status;
    pthread_cond_t done_cv;
    size_t ref_count; /* Reference counting protects node lifetime across waits */
    struct inflight_entry *next;
} inflight_entry_t;

struct cache_sync {
    /* TODO: Define your mutex, condition variable(s), in-flight table,
     * active fetch counter, and shutdown flag here. */
    pthread_mutex_t lock;
    pthread_cond_t throttle_cv;
    size_t active_fetches;
    int shutdown;
    inflight_entry_t *inflight_head;
};

/* Helper: caller must hold sync->lock */
static inflight_entry_t *find_inflight(cache_sync_t *sync, const char *key) {
    inflight_entry_t *cur = sync->inflight_head;
    while (cur) {
        if (strcmp(cur->key, key) == 0)
            return cur;
        cur = cur->next;
    }
    return NULL;
}

/* Helper: unlinks from active list so new lookups cannot join. Caller holds sync->lock. */
static void unlink_inflight(cache_sync_t *sync, inflight_entry_t *rec) {
    inflight_entry_t **curr = &sync->inflight_head;
    while (*curr) {
        if (*curr == rec) {
            *curr = rec->next;
            rec->next = NULL;
            return;
        }
        curr = &(*curr)->next;
    }
}

/* Helper: releases reference and cleans up memory when ref_count drops to 0. Caller holds sync->lock. */
static void release_inflight(inflight_entry_t *rec) {
    if (!rec)
        return;
    rec->ref_count--;
    if (rec->ref_count == 0) {
        pthread_cond_destroy(&rec->done_cv);
        free(rec);
    }
}

/* ---------- Student work: cache lifecycle ---------- */

int cache_init(cache_t *cache, size_t pool_size, size_t max_fetches,
               alloc_policy_t alloc_pol, eviction_policy_t evict_pol) {
    /* TODO: Zero cache, initialize cache->pool via pool_init, allocate
     * BUCKET_COUNT hash_buckets, set bucket_count, allocation_policy,
     * eviction_policy, and max_fetches (at least 1), and allocate and
     * initialize cache->sync. Return 0 on success or -1 on error. */
    if (!cache)
        return -1;

    memset(cache, 0, sizeof(*cache));

    if (pool_init(&cache->pool, pool_size, alloc_pol) != 0) {
        return -1;
    }

    cache->bucket_count = BUCKET_COUNT;
    cache->hash_buckets = calloc(cache->bucket_count, sizeof(cache_entry_t *));
    if (!cache->hash_buckets) {
        pool_destroy(&cache->pool);
        return -1;
    }

    cache->allocation_policy = alloc_pol;
    cache->eviction_policy = evict_pol;
    cache->max_fetches = (max_fetches > 0) ? max_fetches : 1;

    cache_sync_t *sync = calloc(1, sizeof(cache_sync_t));
    if (!sync) {
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    if (pthread_mutex_init(&sync->lock, NULL) != 0) {
        free(sync);
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    if (pthread_cond_init(&sync->throttle_cv, NULL) != 0) {
        pthread_mutex_destroy(&sync->lock);
        free(sync);
        free(cache->hash_buckets);
        pool_destroy(&cache->pool);
        return -1;
    }

    sync->active_fetches = 0;
    sync->shutdown = 0;
    sync->inflight_head = NULL;
    cache->sync = sync;

    return 0;
}

void cache_shutdown(cache_t *cache, event_context_t *ev) {
    /* TODO: Under your synchronization lock, mark the cache as shutting
     * down, emit SHUTDOWN, and broadcast to all threads waiting on the
     * fetch throttle or any in-flight key condition variable. */
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);

    sync->shutdown = 1;
    output_event(ev, "SHUTDOWN req=%zu client=%d", ev->req_seq, ev->client_id);

    /* Wake all threads waiting for fetch admission */
    pthread_cond_broadcast(&sync->throttle_cv);

    /* Wake all threads waiting on any in-flight key */
    inflight_entry_t *cur = sync->inflight_head;
    while (cur) {
        pthread_cond_broadcast(&cur->done_cv);
        cur = cur->next;
    }

    pthread_mutex_unlock(&sync->lock);
}

void cache_destroy(cache_t *cache) {
    /* TODO: Destroy and free all synchronization primitives and any
     * remaining in-flight entries in cache->sync, call pool_destroy,
     * and free cache->hash_buckets. */
    if (!cache)
        return;

    cache_sync_t *sync = cache->sync;
    if (sync) {
        pthread_mutex_lock(&sync->lock);
        inflight_entry_t *cur = sync->inflight_head;
        while (cur) {
            inflight_entry_t *next = cur->next;
            pthread_cond_destroy(&cur->done_cv);
            free(cur);
            cur = next;
        }
        sync->inflight_head = NULL;
        pthread_mutex_unlock(&sync->lock);

        pthread_cond_destroy(&sync->throttle_cv);
        pthread_mutex_destroy(&sync->lock);
        free(sync);
        cache->sync = NULL;
    }

    if (cache->hash_buckets) {
        free(cache->hash_buckets);
        cache->hash_buckets = NULL;
    }

    pool_destroy(&cache->pool);
}

/* ---------- Student work: GET request handler ---------- */

void handle_get(cache_t *cache, request_t *req, event_context_t *ev) {
    /* TODO: Under your cache lock:
     * 1. If shutting down, emit ABORT and return.
     * 2. Fast path: if index_find locates req->key, set reference_bit = 1,
     *    increment hits, emit HIT, unlock, and return.
     * 3. Coalesced path: if req->key is already in flight, emit
     *    COALESCED_WAIT and wait on its condition variable until the fetch
     *    completes or shutdown occurs. Then emit ABORT (on shutdown),
     *    COALESCED_HIT (and increment coalesced_hits / set reference_bit),
     *    or COALESCED_FAIL (if the fetch failed or was rejected).
     * 4. Fetcher path: increment misses, emit MISS, register req->key as
     *    in-flight, and wait on the throttle condition variable while
     *    active_fetches >= cache->max_fetches (checking for shutdown).
     *    Once a slot is claimed, increment active_fetches and fetches,
     *    update peak_fetches, emit FETCH_START, and UNLOCK the cache
     *    before calling backing_fetch(req->key, &fetched_size).
     *    Re-lock after backing_fetch returns, decrement active_fetches,
     *    signal the throttle CV, unlink the in-flight entry, handle
     *    shutdown (ABORT), fetch failure (FETCH_FAIL + fetch_fails++), or
     *    success (FETCH_DONE + size check: REJECT + rejects++ if 0 or
     *    > pool.size - HEADER_SIZE, else allocate_and_insert), broadcast
     *    to coalesced waiters, and unlock. */
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);

    /* 1. Shutdown check */
    if (sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* 2. Fast path: Hit in cache */
    cache_entry_t *entry = index_find(cache, req->key);
    if (entry) {
        entry->reference_bit = 1;
        cache->hits++;
        output_event(ev, "HIT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* 3. Coalesced path: In-flight check */
    inflight_entry_t *rec = find_inflight(sync, req->key);
    if (rec) {
        output_event(ev, "COALESCED_WAIT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        rec->ref_count++;

        while (rec->status == OUTCOME_ACTIVE && !sync->shutdown) {
            pthread_cond_wait(&rec->done_cv, &sync->lock);
        }

        if (sync->shutdown) {
            output_event(ev, "ABORT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
            release_inflight(rec);
            pthread_mutex_unlock(&sync->lock);
            return;
        }

        inflight_status_t outcome = rec->status;
        release_inflight(rec);

        if (outcome == OUTCOME_SUCCESS) {
            cache->coalesced_hits++;
            cache_entry_t *cur_e = index_find(cache, req->key);
            if (cur_e) {
                cur_e->reference_bit = 1;
            }
            output_event(ev, "COALESCED_HIT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        } else {
            output_event(ev, "COALESCED_FAIL req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
        }

        pthread_mutex_unlock(&sync->lock);
        return;
    }

    /* 4. First Miss (Fetcher path) */
    cache->misses++;
    output_event(ev, "MISS req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);

    rec = calloc(1, sizeof(inflight_entry_t));
    if (!rec) {
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }
    strncpy(rec->key, req->key, KEY_MAX);
    rec->key[KEY_MAX] = '\0';
    rec->status = OUTCOME_ACTIVE;
    pthread_cond_init(&rec->done_cv, NULL);
    rec->ref_count = 1;
    rec->next = sync->inflight_head;
    sync->inflight_head = rec;

    /* Wait for admission under max_fetches */
    while (sync->active_fetches >= cache->max_fetches && !sync->shutdown) {
        pthread_cond_wait(&sync->throttle_cv, &sync->lock);
    }

    if (sync->shutdown) {
        unlink_inflight(sync, rec);
        rec->status = OUTCOME_ABORTED;
        pthread_cond_broadcast(&rec->done_cv);
        release_inflight(rec);
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    sync->active_fetches++;
    cache->fetches++;
    if (sync->active_fetches > cache->peak_fetches) {
        cache->peak_fetches = sync->active_fetches;
    }

    output_event(ev, "FETCH_START req=%zu client=%d key=%s active=%zu/%zu",
                 ev->req_seq, ev->client_id, req->key, sync->active_fetches, cache->max_fetches);

    /* Unlock cache lock during backing store I/O */
    pthread_mutex_unlock(&sync->lock);

    size_t fetched_size = 0;
    int fetch_rc = backing_fetch(req->key, &fetched_size);

    /* Re-acquire cache lock */
    pthread_mutex_lock(&sync->lock);

    sync->active_fetches--;
    pthread_cond_signal(&sync->throttle_cv);

    unlink_inflight(sync, rec);

    if (sync->shutdown) {
        rec->status = OUTCOME_ABORTED;
        pthread_cond_broadcast(&rec->done_cv);
        release_inflight(rec);
        output_event(ev, "ABORT req=%zu client=%d key=%s", ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    if (fetch_rc != 0) {
        cache->fetch_fails++;
        output_event(ev, "FETCH_FAIL req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        rec->status = OUTCOME_FAIL;
        pthread_cond_broadcast(&rec->done_cv);
        release_inflight(rec);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    output_event(ev, "FETCH_DONE req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, fetched_size);

    if (fetched_size == 0 || fetched_size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);
        rec->status = OUTCOME_REJECTED;
        pthread_cond_broadcast(&rec->done_cv);
        release_inflight(rec);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    int alloc_rc = allocate_and_insert(cache, req, fetched_size, ev);
    if (alloc_rc != 0) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, fetched_size);
        rec->status = OUTCOME_REJECTED;
    } else {
        rec->status = OUTCOME_SUCCESS;
    }

    pthread_cond_broadcast(&rec->done_cv);
    release_inflight(rec);
    pthread_mutex_unlock(&sync->lock);
}

/* ---------- Student work: PUT request handler ---------- */

void handle_put(cache_t *cache, request_t *req, event_context_t *ev) {
    /* TODO: Under your cache lock, if an in-flight fetch for req->key is
     * currently active, wait for it to finish (or for shutdown) before
     * mutating the key. If shutting down, emit ABORT and return.
     * Otherwise emit PUT, reject sizes > pool.size - HEADER_SIZE (emit
     * REJECT and increment rejects before touching any existing entry),
     * handle UPDATE if index_find locates an existing entry (emit UPDATE,
     * subtract occupancy, unlink from index and policy list, pool_free),
     * and call allocate_and_insert(cache, req, req->size, ev). */
    cache_sync_t *sync = cache->sync;
    pthread_mutex_lock(&sync->lock);

    /* Wait for any active in-flight fetch for req->key to finish */
    for (;;) {
        if (sync->shutdown) {
            output_event(ev, "ABORT req=%zu client=%d key=%s",
                         ev->req_seq, ev->client_id, req->key);
            pthread_mutex_unlock(&sync->lock);
            return;
        }

        inflight_entry_t *rec = find_inflight(sync, req->key);
        if (!rec)
            break;

        rec->ref_count++;
        while (rec->status == OUTCOME_ACTIVE && !sync->shutdown) {
            pthread_cond_wait(&rec->done_cv, &sync->lock);
        }
        release_inflight(rec);
    }

    if (sync->shutdown) {
        output_event(ev, "ABORT req=%zu client=%d key=%s",
                     ev->req_seq, ev->client_id, req->key);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    output_event(ev, "PUT req=%zu client=%d key=%s size=%zu",
                 ev->req_seq, ev->client_id, req->key, req->size);

    if (req->size > cache->pool.size - HEADER_SIZE) {
        cache->rejects++;
        output_event(ev, "REJECT req=%zu client=%d key=%s size=%zu",
                     ev->req_seq, ev->client_id, req->key, req->size);
        pthread_mutex_unlock(&sync->lock);
        return;
    }

    cache_entry_t *old_entry = index_find(cache, req->key);
    if (old_entry) {
        output_event(ev, "UPDATE req=%zu client=%d key=%s old_size=%zu new_size=%zu",
                     ev->req_seq, ev->client_id, req->key,
                     old_entry->requested_size, req->size);

        index_remove(cache, old_entry);
        policy_remove(cache, old_entry);
        cache->occupancy -= old_entry->requested_size;
        pool_free(&cache->pool, old_entry->payload, ev);
    }

    allocate_and_insert(cache, req, req->size, ev);
    pthread_mutex_unlock(&sync->lock);
}