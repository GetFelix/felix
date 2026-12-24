#ifndef FELIXGO_BRIDGE_H
#define FELIXGO_BRIDGE_H

#include "felix.h"

/* Why a call failed. In a callback every pointer is borrowed until it returns.
   From a felixgo_* function that returned a failure, message is malloc'd. */
typedef struct {
    FelixStatus status;
    const char *message;
    bool has_cursor;
    bool has_broker;
    bool has_resume_from;
    bool write_cancelled;
    bool has_shard;
    uint32_t shard;
    FelixCursorError cursor;
    FelixBrokerError broker;
    uint64_t resume_from;
} felixgo_error;

/* Everything an event holds except its headers, borrowed from the event. */
typedef struct {
    const uint8_t *payload;
    size_t payload_len;
    const uint8_t *key;
    size_t key_len;
    const uint8_t *publisher;
    size_t publisher_len;
    size_t header_count;
    uint64_t offset;
    uint64_t skipped_before;
    uint64_t timestamp_micros;
    bool has_offset;
    bool has_timestamp;
    FelixSkipReason skip_reason;
} felixgo_event;

typedef struct {
    uint64_t start_offset;
    uint64_t live_offset;
    uint64_t moves;
    uint64_t reconnects;
    uint32_t queue_capacity;
    FelixCloseReason close_reason;
    bool has_start_offset;
    bool has_live_offset;
    bool has_queue_capacity;
} felixgo_subscription;

/* What every wrapper returns and every callback is given. */
FelixStatus felixgo_started(FelixStatus status, felixgo_error *error);
felixgo_error felixgo_finished(FelixStatus status, const char *message);

/* The functions below start the call of the same name. `call` comes back in
   the callback. It is an integer so that Go never makes a pointer of it. */

/* `tokens` is what felixgoOnTokenFetch is given, or 0 for a fixed token. */
FelixStatus felixgo_connect(const char *addrs, const char *tenant_id, const char *token,
                            const char *server_name, const char *ca_file,
                            const FelixConnectOptions *options, uintptr_t tokens,
                            const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error);

/* Makes a client that acts as someone else over the connections of `client`. */
FelixStatus felixgo_with_identity(const FelixClient *client, const char *tenant_id,
                                  const char *token, uintptr_t tokens,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error);

FelixStatus felixgo_publish(const FelixClient *client, const char *tenant_id, const char *ns,
                            const char *stream, const uint8_t *payload, size_t payload_len,
                            const uint8_t *key, size_t key_len, FelixAckMode ack,
                            FelixDelivery delivery, const FelixCancelToken *cancel,
                            uintptr_t call, felixgo_error *error);

FelixStatus felixgo_publish_batch(const FelixClient *client, const char *tenant_id,
                                  const char *ns, const char *stream, const uint8_t *data,
                                  const size_t *lens, size_t count, const uint8_t *key,
                                  size_t key_len, FelixAckMode ack,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error);

FelixStatus felixgo_publish_on_shard(const FelixClient *client, const char *tenant_id,
                                     const char *ns, const char *stream, uint32_t shard,
                                     const uint8_t *data, const size_t *lens, size_t count,
                                     FelixAckMode ack, const FelixCancelToken *cancel,
                                     uintptr_t call, felixgo_error *error);

FelixStatus felixgo_publish_with_headers(const FelixClient *client, const char *tenant_id,
                                         const char *ns, const char *stream,
                                         const FelixRecord *record, FelixAckMode ack,
                                         const FelixCancelToken *cancel, uintptr_t call,
                                         felixgo_error *error);

FelixStatus felixgo_publish_batch_with_headers(const FelixClient *client, const char *tenant_id,
                                               const char *ns, const char *stream,
                                               const FelixRecord *records, size_t count,
                                               FelixAckMode ack, const FelixCancelToken *cancel,
                                               uintptr_t call, felixgo_error *error);

FelixStatus felixgo_publish_records(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, const uint8_t *data,
                                    const size_t *lens, const uint8_t *keys,
                                    const size_t *key_lens, size_t count, FelixAckMode ack,
                                    FelixDelivery delivery, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error);

/* Publishes only at `expected`, to `shard` when it is not null and otherwise to
   the key's shard. */
FelixStatus felixgo_publish_if(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, const uint32_t *shard, const uint8_t *key,
                               size_t key_len, const uint8_t *data, const size_t *lens,
                               size_t count, uint64_t expected, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error);

/* Producers. A hand-off returns when the producer has the call, and the
   leader's answer is read from the handle it gives. */

FelixStatus felixgo_open_producer(const FelixClient *client, const FelixCancelToken *cancel,
                                  uintptr_t call, felixgo_error *error);

FelixStatus felixgo_producer_publish(bool hand_off, const FelixProducer *producer,
                                     const char *tenant_id, const char *ns, const char *stream,
                                     const uint8_t *data, const size_t *lens, size_t count,
                                     const uint8_t *key, size_t key_len,
                                     const FelixCancelToken *cancel, uintptr_t call,
                                     felixgo_error *error);

FelixStatus felixgo_producer_publish_batches(bool hand_off, const FelixProducer *producer,
                                             const char *tenant_id, const char *ns,
                                             const char *stream, const uint8_t *data,
                                             const size_t *lens, size_t count,
                                             const size_t *batch_sizes, size_t batch_count,
                                             const FelixCancelToken *cancel, uintptr_t call,
                                             felixgo_error *error);

FelixStatus felixgo_producer_abandon(bool hand_off, const FelixProducer *producer,
                                     const char *tenant_id, const char *ns, const char *stream,
                                     const FelixCancelToken *cancel, uintptr_t call,
                                     felixgo_error *error);

FelixStatus felixgo_producer_close(const FelixProducer *producer, int64_t timeout_ms,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error);

FelixStatus felixgo_handed_wait(bool offset, const FelixHanded *handed,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error);

/* The id of `stream`, or the producer's own when stream is null. Finishes
   before it returns. */
FelixStatus felixgo_producer_id(const FelixProducer *producer, const char *tenant_id,
                                const char *ns, const char *stream, uint64_t *out,
                                felixgo_error *error);

FelixStatus felixgo_flush(const FelixClient *client, const FelixCancelToken *cancel,
                          uintptr_t call, felixgo_error *error);

/* Subscribes to [start, end) when has_end is set. */
FelixStatus felixgo_subscribe(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, uint32_t shard, FelixStartKind start,
                              uint64_t start_offset, bool has_end, uint64_t end,
                              const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error);

FelixStatus felixgo_next(const FelixSubscription *subscription, const FelixCancelToken *cancel,
                         uintptr_t call, felixgo_error *error);

/* Subscribes to every shard. Each of the `count` shards listed begins at its
   offset, and the rest at `start`. */
FelixStatus felixgo_subscribe_all(const FelixClient *client, const char *tenant_id,
                                  const char *ns, const char *stream, const uint32_t *shards,
                                  const uint64_t *offsets, size_t count, FelixStartKind start,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error);

FelixStatus felixgo_next_of_all(const FelixShardedSubscription *subscription,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error);

/* Group calls on one shard. FELIXGO_NACK reads attempts and delay_ms. */
enum { FELIXGO_ACK, FELIXGO_NACK, FELIXGO_DEAD_LETTER, FELIXGO_DISCARD, FELIXGO_REDRIVE };

FelixStatus felixgo_group_settle(int how, const FelixClient *client, const char *tenant_id,
                                 const char *ns, const char *stream, uint32_t shard,
                                 const char *group, uint64_t offset, uint32_t attempts,
                                 uint64_t delay_ms, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_group_extend(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, uint32_t shard, const char *group,
                                 uint64_t offset, uint32_t attempts, uint64_t extend_ms,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_group_poll(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, uint32_t shard, const char *group,
                               uint32_t max_records, uint64_t wait_ms, uint64_t visibility_ms,
                               const char *consumer, bool reclaim, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error);

FelixStatus felixgo_group_dead_letters(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *stream, uint32_t shard,
                                       const char *group, const FelixCancelToken *cancel,
                                       uintptr_t call, felixgo_error *error);

/* Seeks the group when `seek` is set, and otherwise creates it. */
FelixStatus felixgo_group_place(bool seek, const FelixClient *client, const char *tenant_id,
                                const char *ns, const char *stream, uint32_t shard,
                                const char *group, FelixStartKind start, uint64_t start_offset,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error);

/* Group calls on every shard. */

FelixStatus felixgo_group_place_all(bool seek, const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, const char *group,
                                    FelixStartKind start, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error);

/* These two are for every shard when `shard` is null. */
FelixStatus felixgo_group_describe(const FelixClient *client, const char *tenant_id,
                                   const char *ns, const char *stream, const uint32_t *shard,
                                   const char *group,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error);

FelixStatus felixgo_group_delete(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, const uint32_t *shard, const char *group,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_group_open(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, const char *group,
                               const FelixCancelToken *cancel, uintptr_t call,
                               felixgo_error *error);

FelixStatus felixgo_group_poll_all(const FelixShardedGroup *group, uint32_t max_records,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error);

/* Commits, to `shard` when it is not null and otherwise where entity_key goes,
   and only at *expected when that is not null. */
FelixStatus felixgo_commit(const FelixClient *client, const char *tenant_id, const char *ns,
                           const uint32_t *shard, const uint8_t *entity_key, size_t entity_key_len,
                           const FelixCommitOp *ops, size_t count, const uint64_t *expected,
                           const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error);

FelixStatus felixgo_state_get(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, const uint32_t *shard, const uint8_t *entity_key,
                              size_t entity_key_len, const char *key,
                              const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error);

/* Caches and counters. */

enum { FELIXGO_GET, FELIXGO_GET_VERSIONED, FELIXGO_DELETE };

FelixStatus felixgo_cache_read(int how, const FelixClient *client, const char *tenant_id,
                               const char *ns, const char *cache, const char *key,
                               const FelixCancelToken *cancel, uintptr_t call,
                               felixgo_error *error);

FelixStatus felixgo_cache_put(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *cache, const char *key, const uint8_t *value, size_t len,
                              uint64_t ttl_ms, const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error);

FelixStatus felixgo_cache_put_if(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const char *key, const uint8_t *value,
                                 size_t len, uint64_t ttl_ms, FelixCacheCondition condition,
                                 uint64_t version, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_cache_put_if_lease(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *cache, const char *key,
                                       const uint8_t *value, size_t len, uint64_t ttl_ms,
                                       FelixCacheCondition condition, uint64_t version,
                                       const FelixCancelToken *cancel, uintptr_t call,
                                       felixgo_error *error);

FelixStatus felixgo_cache_delete_if(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *cache, const char *key,
                                    uint64_t version, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error);

/* Reads the counter when `delta` is null. */
FelixStatus felixgo_counter(const FelixClient *client, const char *tenant_id, const char *ns,
                            const char *cache, const char *key, const int64_t *delta,
                            const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error);

FelixStatus felixgo_watch_key(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *cache, const char *key, bool retained,
                              const uint64_t *from_offset, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error);

FelixStatus felixgo_watch_prefix(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const char *prefix, bool retained,
                                 const uint32_t *shards, const uint64_t *offsets, size_t count,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_watch_next(const FelixCacheWatch *watch, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error);

/* These finish before they return. */

FelixStatus felixgo_read_group(const FelixShardedGroup *group, uint32_t *shards,
                               felixgo_error *error);

FelixStatus felixgo_read_retained(const FelixCacheWatch *watch, uint64_t *count, bool *has,
                                  felixgo_error *error);

FelixStatus felixgo_read_watch_positions(const FelixCacheWatch *watch, uint32_t *shards,
                                         uint64_t *offsets, size_t cap, size_t *count,
                                         felixgo_error *error);

FelixStatus felixgo_read_shards(const FelixShardedSubscription *subscription, uint32_t *out,
                                felixgo_error *error);

FelixStatus felixgo_read_positions(const FelixShardedSubscription *subscription, uint32_t *shards,
                                   uint64_t *offsets, size_t cap, size_t *count,
                                   felixgo_error *error);

FelixStatus felixgo_read_event(const FelixEvent *event, felixgo_event *out,
                               felixgo_error *error);

FelixStatus felixgo_read_header(const FelixEvent *event, size_t index, FelixHeader *out,
                                felixgo_error *error);

FelixStatus felixgo_read_subscription(const FelixSubscription *subscription,
                                      felixgo_subscription *out, felixgo_error *error);

/* Reading without a subscription, and what brokers say about themselves. */

FelixStatus felixgo_read_page(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, uint32_t shard, uint64_t from, bool has_end,
                              uint64_t end, uint32_t max_records, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error);

FelixStatus felixgo_offset_for_time(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, uint32_t shard,
                                    uint64_t at_micros, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error);

FelixStatus felixgo_trim_before(const FelixClient *client, const char *tenant_id, const char *ns,
                                const char *stream, uint32_t shard, uint64_t before,
                                uint64_t expected_offset, const uint8_t *headers,
                                size_t headers_len, const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error);

FelixStatus felixgo_inspect_shard(const FelixClient *client, FelixShardKind kind,
                                  const char *tenant_id, const char *ns, const char *name,
                                  uint32_t shard, const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error);

/* `filter` has no strings yet: the null ones among the last four are for any. */
FelixStatus felixgo_list_subscriptions(const FelixClient *client, FelixSubscriptionFilter filter,
                                       const char *tenant_id, const char *ns, const char *stream,
                                       const char *principal, uint32_t limit, const char *cursor,
                                       const FelixCancelToken *cancel, uintptr_t call,
                                       felixgo_error *error);

FelixStatus felixgo_shard_owners(const FelixClient *client, FelixShardKind kind,
                                 const char *tenant_id, const char *ns, const char *name,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_stream_shards(const FelixClient *client, const char *tenant_id, const char *ns,
                                  const char *stream, const FelixCancelToken *cancel,
                                  uintptr_t call, felixgo_error *error);

FelixStatus felixgo_cache_shards(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *cache, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error);

FelixStatus felixgo_stream_routing(const FelixClient *client, const char *tenant_id,
                                   const char *ns, const char *stream,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error);

FelixStatus felixgo_topology(const FelixClient *client, const FelixCancelToken *cancel,
                             uintptr_t call, felixgo_error *error);

FelixStatus felixgo_refresh_topology(const FelixClient *client, const FelixCancelToken *cancel,
                                     uintptr_t call, felixgo_error *error);

FelixStatus felixgo_endpoints(const FelixClient *client, const FelixCancelToken *cancel,
                              uintptr_t call, felixgo_error *error);

FelixStatus felixgo_connections(const FelixClient *client, const FelixCancelToken *cancel,
                                uintptr_t call, felixgo_error *error);

FelixStatus felixgo_supports(const FelixClient *client, const FelixCancelToken *cancel,
                             uintptr_t call, felixgo_error *error);

FelixStatus felixgo_read_reconnects(const FelixCacheWatch *watch, uint64_t *out,
                                    felixgo_error *error);

#endif
