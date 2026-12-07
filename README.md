# Concurrent Coalescing Cache & Slab Memory Pool

A thread-safe C11 caching runtime backed by a custom boundary-coalescing memory pool. Implements single-flight request coalescing for concurrent cache misses, condition-variable fetch throttling, reference-counted in-flight entries, and deterministic shutdown broadcast verified under Valgrind and Helgrind.

## System Boundary & Attribution
- Implemented (cache.c & pool.c): cache_init, cache_shutdown, cache_destroy, handle_get, handle_put, reference-counted inflight_entry_t synchronization, first_fit, best_fit, split_if_possible, pool_try_alloc, and pool_free.
- Provided Scaffold: Hash index, FIFO/Clock eviction list helpers, backing-store fetch stub, and stress harness (cachelab.h, check_p3.py) provided as part of CSC 139 (Operating Systems) at CSU Sacramento.

## Build & Run
```bash
gcc -std=c11 -Wall -Wextra -pthread -O2 cache.c pool.c -o cachelab
```
