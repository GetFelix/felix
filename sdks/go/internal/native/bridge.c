#include "bridge.h"

#include <stdlib.h>
#include <string.h>

#include "_cgo_export.h"

/* The last error is this thread's, so it is copied before returning to Go. */
FelixStatus felixgo_started(FelixStatus status, felixgo_error *error) {
    if (status != FELIX_STATUS_OK) {
        const char *message = felix_last_error_message();
        error->status = status;
        error->message = NULL;
        if (message) {
            size_t size = strlen(message) + 1;
            char *copy = malloc(size);
            if (copy) error->message = memcpy(copy, message, size);
        }
    }
    return status;
}

felixgo_error felixgo_finished(FelixStatus status, const char *message) {
    felixgo_error error = {.status = status, .message = message};
    if (status != FELIX_STATUS_OK) {
        error.has_cursor = felix_last_cursor_error(&error.cursor);
        error.has_broker = felix_last_broker_error(&error.broker);
        error.has_resume_from = felix_last_lag_error(&error.resume_from);
    }
    return error;
}

static void on_connect(void *call, FelixStatus status, const char *message, FelixClient *client) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnConnect((uintptr_t)call, &error, client);
}

static void on_publish(void *call, FelixStatus status, const char *message, bool has_offset,
                       uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPublish((uintptr_t)call, &error, has_offset, offset);
}

static void on_batch(void *call, FelixStatus status, const char *message,
                     const FelixRecordResult *results, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnBatch((uintptr_t)call, &error, (FelixRecordResult *)results, count);
}

static void on_subscribe(void *call, FelixStatus status, const char *message,
                         FelixSubscription *subscription) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnSubscribe((uintptr_t)call, &error, subscription);
}

static void on_event(void *call, FelixStatus status, const char *message, FelixEvent *event) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnEvent((uintptr_t)call, &error, event);
}

static void on_done(void *call, FelixStatus status, const char *message) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDone((uintptr_t)call, &error);
}

static void on_subscribe_all(void *call, FelixStatus status, const char *message,
                             FelixShardedSubscription *subscription) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnSubscribeAll((uintptr_t)call, &error, subscription);
}

static void on_shard_item(void *call, FelixStatus status, const char *message,
                          FelixShardItemKind kind, uint32_t shard, FelixEvent *event) {
    /* A lost shard is an item, so its details come with an OK status. */
    FelixShardLoss loss = {.status = FELIX_STATUS_SHARD_UNAVAILABLE};
    bool lost = kind == FELIX_SHARD_LOST;
    if (lost) felix_last_shard_loss(&loss);
    felixgo_error error = felixgo_finished(lost ? loss.status : status, message);
    felixgoOnShardItem((uintptr_t)call, &error, kind, shard, event, lost ? &loss : NULL);
}

FelixStatus felixgo_connect(const char *addrs, const char *tenant_id, const char *token,
                            const char *server_name, const char *ca_file,
                            const FelixConnectOptions *options, const FelixCancelToken *cancel,
                            uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_connect_with(addrs, tenant_id, token, server_name, ca_file,
                                             options, cancel, on_connect, (void *)call),
                   error);
}

FelixStatus felixgo_publish(const FelixClient *client, const char *tenant_id, const char *ns,
                            const char *stream, const uint8_t *payload, size_t payload_len,
                            const uint8_t *key, size_t key_len, FelixAckMode ack,
                            FelixDelivery delivery, const FelixCancelToken *cancel,
                            uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_publish(client, tenant_id, ns, stream, payload, payload_len, key,
                                        key_len, ack, delivery, cancel, on_publish,
                                        (void *)call),
                   error);
}

FelixStatus felixgo_publish_batch(const FelixClient *client, const char *tenant_id,
                                  const char *ns, const char *stream, const uint8_t *data,
                                  const size_t *lens, size_t count, const uint8_t *key,
                                  size_t key_len, FelixAckMode ack,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error) {
    return felixgo_started(felix_client_publish_batch(client, tenant_id, ns, stream, data, lens, count,
                                              key, key_len, ack, cancel, on_batch, (void *)call),
                   error);
}

FelixStatus felixgo_publish_on_shard(const FelixClient *client, const char *tenant_id,
                                     const char *ns, const char *stream, uint32_t shard,
                                     const uint8_t *data, const size_t *lens, size_t count,
                                     FelixAckMode ack, const FelixCancelToken *cancel,
                                     uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_publish_on_shard(client, tenant_id, ns, stream, shard, data, lens,
                                                 count, ack, cancel, on_batch, (void *)call),
                   error);
}

FelixStatus felixgo_flush(const FelixClient *client, const FelixCancelToken *cancel,
                          uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_flush(client, cancel, on_done, (void *)call), error);
}

FelixStatus felixgo_subscribe(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, uint32_t shard, FelixStartKind start,
                              uint64_t start_offset, bool has_end, uint64_t end,
                              const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error) {
    FelixStatus status =
        has_end ? felix_client_subscribe_range(client, tenant_id, ns, stream, shard, start,
                                               start_offset, end, cancel, on_subscribe,
                                               (void *)call)
                : felix_client_subscribe(client, tenant_id, ns, stream, shard, start, start_offset,
                                         cancel, on_subscribe, (void *)call);
    return felixgo_started(status, error);
}

FelixStatus felixgo_next(const FelixSubscription *subscription, const FelixCancelToken *cancel,
                         uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_subscription_next(subscription, -1, cancel, on_event, (void *)call),
                   error);
}

FelixStatus felixgo_subscribe_all(const FelixClient *client, const char *tenant_id,
                                  const char *ns, const char *stream, const uint32_t *shards,
                                  const uint64_t *offsets, size_t count, FelixStartKind start,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error) {
    return felixgo_started(felix_client_subscribe_sharded_from(client, tenant_id, ns, stream, shards, offsets,
                                                    count, start, 0, cancel, on_subscribe_all,
                                                    (void *)call),
                   error);
}

FelixStatus felixgo_next_of_all(const FelixShardedSubscription *subscription,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error) {
    return felixgo_started(felix_sharded_next(subscription, -1, cancel, on_shard_item, (void *)call),
                   error);
}

#define TRY(call)                                                 \
    do {                                                          \
        FelixStatus status_ = (call);                             \
        if (status_ != FELIX_STATUS_OK) return felixgo_started(status_, error); \
    } while (0)

FelixStatus felixgo_read_event(const FelixEvent *event, felixgo_event *out,
                               felixgo_error *error) {
    TRY(felix_event_payload(event, &out->payload, &out->payload_len));
    TRY(felix_event_key(event, &out->key, &out->key_len));
    TRY(felix_event_publisher(event, &out->publisher, &out->publisher_len));
    TRY(felix_event_header_count(event, &out->header_count));
    TRY(felix_event_offset(event, &out->offset, &out->has_offset));
    TRY(felix_event_skipped_before(event, &out->skipped_before));
    TRY(felix_event_skip_reason(event, &out->skip_reason));
    TRY(felix_event_timestamp(event, &out->timestamp_micros, &out->has_timestamp));
    return FELIX_STATUS_OK;
}

FelixStatus felixgo_read_header(const FelixEvent *event, size_t index, FelixHeader *out,
                                felixgo_error *error) {
    TRY(felix_event_header(event, index, &out->name, &out->name_len, &out->value,
                           &out->value_len));
    return FELIX_STATUS_OK;
}

FelixStatus felixgo_read_subscription(const FelixSubscription *subscription,
                                      felixgo_subscription *out, felixgo_error *error) {
    TRY(felix_subscription_start_offset(subscription, &out->start_offset, &out->has_start_offset));
    TRY(felix_subscription_live_offset(subscription, &out->live_offset, &out->has_live_offset));
    TRY(felix_subscription_moves(subscription, &out->moves));
    TRY(felix_subscription_reconnects(subscription, &out->reconnects));
    TRY(felix_subscription_queue_capacity(subscription, &out->queue_capacity,
                                          &out->has_queue_capacity));
    TRY(felix_subscription_close_reason(subscription, &out->close_reason));
    return FELIX_STATUS_OK;
}

FelixStatus felixgo_read_shards(const FelixShardedSubscription *subscription, uint32_t *out,
                                felixgo_error *error) {
    return felixgo_started(felix_sharded_shards(subscription, out), error);
}

FelixStatus felixgo_read_positions(const FelixShardedSubscription *subscription, uint32_t *shards,
                                   uint64_t *offsets, size_t cap, size_t *count,
                                   felixgo_error *error) {
    return felixgo_started(
        felix_sharded_resume_offsets(subscription, shards, offsets, cap, count), error);
}
