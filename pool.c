#include "cachelab.h"
#include <stdlib.h>
#include <stdio.h>

/*
 * Alignment helper: round val up to next multiple of align (must be power of 2).
 */
static inline size_t round_up(size_t val, size_t align) {
    return (val + align - 1) & ~(align - 1);
}

/*
 * Pointer helpers: translate between block headers, payloads, and pool offsets.
 */
static inline void *payload_from_header(block_header_t *h) {
    return (void *)((unsigned char *)h + HEADER_SIZE);
}

static inline block_header_t *header_from_payload(void *payload) {
    return (block_header_t *)((unsigned char *)payload - HEADER_SIZE);
}

size_t pool_offset(memory_pool_t *pool, void *payload) {
    return (size_t)((unsigned char *)payload - pool->bytes);
}

/*
 * Placement search: first-fit.
 * Return the first free block with size >= requested, or NULL.
 */
static block_header_t *first_fit(memory_pool_t *pool, size_t size) {
    // TODO: implement first-fit search across the embedded block list
    block_header_t *cur = pool->blocks;
    while (cur != NULL) {
        if (cur->free && cur->size >= size) {
            return cur;
        }
        cur = cur->next;
    }
    return NULL;
}

/*
 * Placement search: best-fit.
 * Return the smallest free block with size >= requested, or NULL.
 * Break ties by selecting the block at the lower address.
 */
static block_header_t *best_fit(memory_pool_t *pool, size_t size) {
    // TODO: implement best-fit search across the embedded block list
    block_header_t *best = NULL;
    size_t min_size = (size_t)-1;

    block_header_t *cur = pool->blocks;
    while (cur != NULL) {
        if (cur->free && cur->size >= size) {
            if (cur->size < min_size) {
                min_size = cur->size;
                best = cur;
            }
        }
        cur = cur->next;
    }
    return best;
}

/*
 * Split block if the remainder is large enough to form a valid free block.
 * requested is the unaligned size requested by the caller.
 */
static void split_if_possible(memory_pool_t *pool, block_header_t *block, size_t requested) {
    // TODO: implement block splitting with proper alignment and minimum size checks
    (void)pool;
    size_t physical = round_up(requested, HEADER_ALIGNMENT);
    if (physical <= block->size && (block->size - physical) >= MIN_BLOCK_SIZE) {
        block_header_t *new_hdr = (block_header_t *)((unsigned char *)payload_from_header(block) + physical);
        new_hdr->size = block->size - physical - HEADER_SIZE;
        new_hdr->free = 1;
        new_hdr->next = block->next;

        block->size = physical;
        block->next = new_hdr;
    }
}

/*
 * Attempt to allocate requested bytes from the pool.
 * Return a pointer to the payload, or NULL if no fitting block exists.
 */
void *pool_try_alloc(memory_pool_t *pool, size_t requested) {
    // TODO: implement allocation using configured placement policy and splitting
    block_header_t *block = NULL;
    if (pool->policy == ALLOC_FIRST_FIT) {
        block = first_fit(pool, requested);
    } else if (pool->policy == ALLOC_BEST_FIT) {
        block = best_fit(pool, requested);
    }

    if (block == NULL) {
        return NULL;
    }

    split_if_possible(pool, block, requested);
    block->free = 0;
    return payload_from_header(block);
}

/*
 * Free a previously allocated payload and coalesce adjacent free blocks.
 * Emits COALESCE events via output_event for every merge.
 */
void pool_free(memory_pool_t *pool, void *payload, event_context_t *ev) {
    // TODO: implement block freeing, forward coalescing, and backward coalescing
    if (payload == NULL) {
        return;
    }

    block_header_t *b = header_from_payload(payload);
    b->free = 1;

    /* Forward coalescing */
    if (b->next != NULL && b->next->free) {
        b->size += HEADER_SIZE + b->next->size;
        b->next = b->next->next;
        if (ev) {
            output_event(ev, "COALESCE addr=%zu size=%zu", pool_offset(pool, payload_from_header(b)), b->size);
        }
    }

    /* Backward coalescing */
    block_header_t *prev = NULL;
    block_header_t *curr = pool->blocks;
    while (curr != NULL && curr != b) {
        prev = curr;
        curr = curr->next;
    }

    if (prev != NULL && prev->free) {
        prev->size += HEADER_SIZE + b->size;
        prev->next = b->next;
        if (ev) {
            output_event(ev, "COALESCE addr=%zu size=%zu", pool_offset(pool, payload_from_header(prev)), prev->size);
        }
    }
}

/*
 * Return the payload capacity of a given allocated payload block.
 */
size_t pool_payload_capacity(void *payload) {
    if (!payload) {
        return 0;
    }
    block_header_t *h = header_from_payload(payload);
    return h->size;
}

/*
 * Inspect pool blocks to count total blocks, free blocks, and free payload bytes.
 */
void pool_inspect(memory_pool_t *pool, size_t *free_payload, size_t *free_blocks, size_t *largest_free) {
    size_t free_bytes = 0;
    size_t n_free = 0;
    size_t max_free = 0;

    block_header_t *cur = pool->blocks;
    while (cur != NULL) {
        if (cur->free) {
            n_free++;
            free_bytes += cur->size;
            if (cur->size > max_free) {
                max_free = cur->size;
            }
        }
        cur = cur->next;
    }

    if (free_payload) {
        *free_payload = free_bytes;
    }
    if (free_blocks) {
        *free_blocks = n_free;
    }
    if (largest_free) {
        *largest_free = max_free;
    }
}

void print_pool(memory_pool_t *pool) {
    fprintf(stderr, "Pool %p size=%zu\n", (void *)pool->bytes, pool->size);
    block_header_t *cur = pool->blocks;
    while (cur) {
        fprintf(stderr, "  block=%p size=%zu free=%d next=%p\n",
                (void *)cur, cur->size, cur->free, (void *)cur->next);
        cur = cur->next;
    }
}

/*
 * Initialize the memory pool with a single free block spanning the whole pool.
 */
int pool_init(memory_pool_t *pool, size_t size, alloc_policy_t policy) {
    pool->bytes = malloc(size);
    if (!pool->bytes) {
        return -1;
    }
    pool->size = size;
    pool->policy = policy;

    block_header_t *first = (block_header_t *)pool->bytes;
    first->size = size - HEADER_SIZE;
    first->free = 1;
    first->next = NULL;
    pool->blocks = first;
    return 0;
}

void pool_destroy(memory_pool_t *pool) {
    free(pool->bytes);
    pool->bytes = NULL;
    pool->blocks = NULL;
}