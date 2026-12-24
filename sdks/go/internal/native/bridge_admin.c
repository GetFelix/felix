#include "_cgo_export.h"
#include "bridge.h"

static void on_page(void *call, FelixStatus status, const char *message,
                    const FelixStreamRecord *records, size_t count, uint64_t next_offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPage((uintptr_t)call, &error, (FelixStreamRecord *)records, count, next_offset);
}
static void on_time_offset(void *call, FelixStatus status, const char *message, bool has_offset,
                           uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPublish((uintptr_t)call, &error, has_offset, offset);
}
static void on_trim(void *call, FelixStatus status, const char *message,
                    const FelixTrimOutcome *outcome) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnTrim((uintptr_t)call, &error, (FelixTrimOutcome *)outcome);
}
static void on_subscriptions(void *call, FelixStatus status, const char *message, const char *json,
                             const char *next_cursor) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnJSON((uintptr_t)call, &error, (char *)json, (char *)next_cursor);
}
static void on_json(void *call, FelixStatus status, const char *message, const char *json) {
    on_subscriptions(call, status, message, json, NULL);
}
static void on_routing(void *call, FelixStatus status, const char *message, uint32_t shards,
                       FelixShardRouting routing) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnRouting((uintptr_t)call, &error, shards, routing);
}
static void on_shards(void *call, FelixStatus status, const char *message, uint32_t shards) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCount((uintptr_t)call, &error, shards);
}
static void on_count(void *call, FelixStatus status, const char *message, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCount((uintptr_t)call, &error, count);
}
static void on_supports(void *call, FelixStatus status, const char *message, uint32_t flags) {
    on_shards(call, status, message, flags);
}
static void on_connections(void *call, FelixStatus status, const char *message,
                           const char *const *addrs, const size_t *counts, size_t len) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnAddrs((uintptr_t)call, &error, (char **)addrs, (size_t *)counts, len);
}
static void on_endpoints(void *call, FelixStatus status, const char *message,
                         const char *const *addrs, size_t count) {
    on_connections(call, status, message, addrs, NULL, count);
}

FelixStatus felixgo_read_page(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, uint32_t shard, uint64_t from, bool has_end,
                              uint64_t end, uint32_t max_records, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_read(client, tenant_id, ns, stream, shard, from, has_end,
                                             end, max_records, cancel, on_page, (void *)call),
                           error);
}

FelixStatus felixgo_offset_for_time(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, uint32_t shard,
                                    uint64_t at_micros, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_offset_for_time(client, tenant_id, ns, stream, shard,
                                                        at_micros, cancel, on_time_offset,
                                                        (void *)call),
                           error);
}

FelixStatus felixgo_trim_before(const FelixClient *client, const char *tenant_id, const char *ns,
                                const char *stream, uint32_t shard, uint64_t before,
                                uint64_t expected_offset, const uint8_t *headers,
                                size_t headers_len, const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error) {
    return felixgo_started(felix_client_trim_before(client, tenant_id, ns, stream, shard, before,
                                                    expected_offset, headers, headers_len, cancel,
                                                    on_trim, (void *)call),
                           error);
}

FelixStatus felixgo_inspect_shard(const FelixClient *client, FelixShardKind kind,
                                  const char *tenant_id, const char *ns, const char *name,
                                  uint32_t shard, const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error) {
    return felixgo_started(felix_client_inspect_shard(client, kind, tenant_id, ns, name, shard,
                                                      cancel, on_json, (void *)call),
                           error);
}

FelixStatus felixgo_list_subscriptions(const FelixClient *client, FelixSubscriptionFilter filter,
                                       const char *tenant_id, const char *ns, const char *stream,
                                       const char *principal, uint32_t limit, const char *cursor,
                                       const FelixCancelToken *cancel, uintptr_t call,
                                       felixgo_error *error) {
    filter.size = sizeof filter;
    filter.tenant_id = tenant_id;
    filter.ns = ns;
    filter.stream = stream;
    filter.principal = principal;
    return felixgo_started(felix_client_list_subscriptions(client, &filter, limit, cursor, cancel,
                                                           on_subscriptions, (void *)call),
                           error);
}

FelixStatus felixgo_shard_owners(const FelixClient *client, FelixShardKind kind,
                                 const char *tenant_id, const char *ns, const char *name,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    return felixgo_started(felix_client_shard_owners(client, kind, tenant_id, ns, name, cancel,
                                                     on_json, (void *)call),
                           error);
}

FelixStatus felixgo_stream_shards(const FelixClient *client, const char *tenant_id, const char *ns,
                                  const char *stream, const FelixCancelToken *cancel,
                                  uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_stream_shards(client, tenant_id, ns, stream, cancel,
                                                      on_shards, (void *)call),
                           error);
}

FelixStatus felixgo_cache_shards(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    return felixgo_started(felix_client_cache_shards(client, tenant_id, ns, cache, cancel, on_count,
                                                     (void *)call),
                           error);
}

FelixStatus felixgo_stream_routing(const FelixClient *client, const char *tenant_id,
                                   const char *ns, const char *stream,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error) {
    return felixgo_started(felix_client_stream_routing(client, tenant_id, ns, stream, cancel,
                                                       on_routing, (void *)call),
                           error);
}

FelixStatus felixgo_topology(const FelixClient *client, const FelixCancelToken *cancel,
                             uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_topology(client, cancel, on_json, (void *)call), error);
}

FelixStatus felixgo_refresh_topology(const FelixClient *client, const FelixCancelToken *cancel,
                                     uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_refresh_topology(client, cancel, on_count, (void *)call),
                           error);
}

FelixStatus felixgo_endpoints(const FelixClient *client, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_endpoints(client, cancel, on_endpoints, (void *)call),
                           error);
}

FelixStatus felixgo_connections(const FelixClient *client, const FelixCancelToken *cancel,
                                uintptr_t call, felixgo_error *error) {
    return felixgo_started(
        felix_client_connections_per_node(client, cancel, on_connections, (void *)call), error);
}

FelixStatus felixgo_supports(const FelixClient *client, const FelixCancelToken *cancel,
                             uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_supports(client, cancel, on_supports, (void *)call), error);
}

FelixStatus felixgo_read_reconnects(const FelixCacheWatch *watch, uint64_t *out,
                                    felixgo_error *error) {
    return felixgo_started(felix_cache_watch_reconnects(watch, out), error);
}
