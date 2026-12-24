#include "_cgo_export.h"
#include "bridge.h"

/* Commits. An unconditional one that worked was written. */

static void on_commit(void *call, FelixStatus status, const char *message, uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCommit((uintptr_t)call, &error, true, offset);
}
static void on_commit_if(void *call, FelixStatus status, const char *message, bool written,
                         uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCommit((uintptr_t)call, &error, written, offset);
}
static void on_state(void *call, FelixStatus status, const char *message,
                     const FelixStateValue *state) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnState((uintptr_t)call, &error, (FelixStateValue *)state);
}

FelixStatus felixgo_commit(const FelixClient *client, const char *tenant_id, const char *ns,
                           const uint32_t *shard, const uint8_t *entity_key, size_t entity_key_len,
                           const FelixCommitOp *ops, size_t count, const uint64_t *expected,
                           const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error) {
    void *data = (void *)call;
    FelixStatus status;
    if (expected && shard)
        status = felix_client_commit_if_on_shard(client, tenant_id, ns, *shard, entity_key,
                                                 entity_key_len, ops, count, *expected, cancel,
                                                 on_commit_if, data);
    else if (expected)
        status = felix_client_commit_if(client, tenant_id, ns, entity_key, entity_key_len, ops,
                                        count, *expected, cancel, on_commit_if, data);
    else if (shard)
        status = felix_client_commit_on_shard(client, tenant_id, ns, *shard, entity_key,
                                              entity_key_len, ops, count, cancel, on_commit, data);
    else
        status = felix_client_commit(client, tenant_id, ns, entity_key, entity_key_len, ops, count,
                                     cancel, on_commit, data);
    return felixgo_started(status, error);
}

FelixStatus felixgo_state_get(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, const uint32_t *shard, const uint8_t *entity_key,
                              size_t entity_key_len, const char *key,
                              const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error) {
    void *data = (void *)call;
    FelixStatus status =
        shard ? felix_client_state_get_on_shard(client, tenant_id, ns, stream, *shard, key, cancel,
                                                on_state, data)
              : felix_client_state_get(client, tenant_id, ns, stream, entity_key, entity_key_len,
                                       key, cancel, on_state, data);
    return felixgo_started(status, error);
}

/* Caches and counters. */

static void on_put(void *call, FelixStatus status, const char *message) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDone((uintptr_t)call, &error);
}
static void on_value(void *call, FelixStatus status, const char *message, bool found,
                     const uint8_t *value, size_t len) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnValue((uintptr_t)call, &error, found, (uint8_t *)value, len, 0);
}
static void on_versioned(void *call, FelixStatus status, const char *message, bool found,
                         const uint8_t *value, size_t len, uint64_t version) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnValue((uintptr_t)call, &error, found, (uint8_t *)value, len, version);
}
static void on_condition(void *call, FelixStatus status, const char *message, bool applied,
                         bool has_version, uint64_t version) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCondition((uintptr_t)call, &error, applied, has_version, version);
}
static void on_lease(void *call, FelixStatus status, const char *message, bool applied,
                     bool has_version, uint64_t version, const char *token, uint64_t expires_at,
                     const char *refused) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnLease((uintptr_t)call, &error, applied, has_version, version, (char *)token,
                   expires_at, (char *)refused);
}
static void on_counter(void *call, FelixStatus status, const char *message, bool has_value,
                       int64_t value) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCounter((uintptr_t)call, &error, has_value, value);
}

FelixStatus felixgo_cache_read(int how, const FelixClient *client, const char *tenant_id,
                               const char *ns, const char *cache, const char *key,
                               const FelixCancelToken *cancel, uintptr_t call,
                               felixgo_error *error) {
    void *data = (void *)call;
    FelixStatus status =
        how == FELIXGO_GET_VERSIONED
            ? felix_client_cache_get_versioned(client, tenant_id, ns, cache, key, cancel,
                                               on_versioned, data)
        : how == FELIXGO_DELETE
            ? felix_client_cache_delete(client, tenant_id, ns, cache, key, cancel, on_value, data)
            : felix_client_cache_get(client, tenant_id, ns, cache, key, cancel, on_value, data);
    return felixgo_started(status, error);
}

FelixStatus felixgo_cache_put(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *cache, const char *key, const uint8_t *value, size_t len,
                              uint64_t ttl_ms, const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error) {
    return felixgo_started(felix_client_cache_put(client, tenant_id, ns, cache, key, value, len,
                                                  ttl_ms, cancel, on_put, (void *)call),
                           error);
}

FelixStatus felixgo_cache_put_if(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const char *key, const uint8_t *value,
                                 size_t len, uint64_t ttl_ms, FelixCacheCondition condition,
                                 uint64_t version, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    return felixgo_started(felix_client_cache_put_if(client, tenant_id, ns, cache, key, value, len,
                                                     ttl_ms, condition, version, cancel,
                                                     on_condition, (void *)call),
                           error);
}

FelixStatus felixgo_cache_put_if_lease(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *cache, const char *key,
                                       const uint8_t *value, size_t len, uint64_t ttl_ms,
                                       FelixCacheCondition condition, uint64_t version,
                                       const FelixCancelToken *cancel, uintptr_t call,
                                       felixgo_error *error) {
    return felixgo_started(felix_client_cache_put_if_lease(client, tenant_id, ns, cache, key, value,
                                                           len, ttl_ms, condition, version, cancel,
                                                           on_lease, (void *)call),
                           error);
}

FelixStatus felixgo_cache_delete_if(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *cache, const char *key,
                                    uint64_t version, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_cache_delete_if(client, tenant_id, ns, cache, key, version,
                                                        cancel, on_condition, (void *)call),
                           error);
}

FelixStatus felixgo_counter(const FelixClient *client, const char *tenant_id, const char *ns,
                            const char *cache, const char *key, const int64_t *delta,
                            const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error) {
    void *data = (void *)call;
    FelixStatus status = delta ? felix_client_counter_add(client, tenant_id, ns, cache, key, *delta,
                                                          cancel, on_counter, data)
                               : felix_client_counter_get(client, tenant_id, ns, cache, key, cancel,
                                                          on_counter, data);
    return felixgo_started(status, error);
}

/* Watches. */

static void on_watch(void *call, FelixStatus status, const char *message, FelixCacheWatch *watch) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnWatch((uintptr_t)call, &error, watch);
}
static void on_watch_item(void *call, FelixStatus status, const char *message,
                          const FelixWatchItem *item) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnWatchItem((uintptr_t)call, &error, (FelixWatchItem *)item);
}

FelixStatus felixgo_watch_key(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *cache, const char *key, bool retained,
                              const uint64_t *from_offset, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_watch_cache(client, tenant_id, ns, cache, FELIX_WATCH_KEY,
                                                    key, retained, from_offset != NULL,
                                                    from_offset ? *from_offset : 0, cancel,
                                                    on_watch, (void *)call),
                           error);
}

FelixStatus felixgo_watch_prefix(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const char *prefix, bool retained,
                                 const uint32_t *shards, const uint64_t *offsets, size_t count,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    return felixgo_started(felix_client_watch_cache_sharded(client, tenant_id, ns, cache, prefix,
                                                            retained, shards, offsets, count,
                                                            cancel, on_watch, (void *)call),
                           error);
}

FelixStatus felixgo_watch_next(const FelixCacheWatch *watch, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_cache_watch_next(watch, -1, cancel, on_watch_item, (void *)call),
                           error);
}

FelixStatus felixgo_read_retained(const FelixCacheWatch *watch, uint64_t *count, bool *has,
                                  felixgo_error *error) {
    return felixgo_started(felix_cache_watch_retained_count(watch, count, has), error);
}

FelixStatus felixgo_read_watch_positions(const FelixCacheWatch *watch, uint32_t *shards,
                                         uint64_t *offsets, size_t cap, size_t *count,
                                         felixgo_error *error) {
    return felixgo_started(felix_cache_watch_resume_offsets(watch, shards, offsets, cap, count),
                           error);
}
