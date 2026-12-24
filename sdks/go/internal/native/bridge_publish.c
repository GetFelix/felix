#include "_cgo_export.h"
#include "bridge.h"

static void on_offset(void *call, FelixStatus status, const char *message, bool has_offset,
                      uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPublish((uintptr_t)call, &error, has_offset, offset);
}
static void on_unit(void *call, FelixStatus status, const char *message,
                    const FelixRecordResult *results, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnBatch((uintptr_t)call, &error, (FelixRecordResult *)results, count);
}
static void on_records(void *call, FelixStatus status, const char *message,
                       const FelixRecordResult *results, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnRecords((uintptr_t)call, &error, (FelixRecordResult *)results, count);
}
static void on_publish_if(void *call, FelixStatus status, const char *message, bool written,
                          uint64_t offset) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnCommit((uintptr_t)call, &error, written, offset);
}

FelixStatus felixgo_publish_with_headers(const FelixClient *client, const char *tenant_id,
                                         const char *ns, const char *stream,
                                         const FelixRecord *record, FelixAckMode ack,
                                         const FelixCancelToken *cancel, uintptr_t call,
                                         felixgo_error *error) {
    return felixgo_started(felix_client_publish_with_headers(client, tenant_id, ns, stream, record,
                                                             ack, cancel, on_offset, (void *)call),
                           error);
}

FelixStatus felixgo_publish_batch_with_headers(const FelixClient *client, const char *tenant_id,
                                               const char *ns, const char *stream,
                                               const FelixRecord *records, size_t count,
                                               FelixAckMode ack, const FelixCancelToken *cancel,
                                               uintptr_t call, felixgo_error *error) {
    return felixgo_started(
        felix_client_publish_batch_with_headers(client, tenant_id, ns, stream, records, count, ack,
                                                cancel, on_unit, (void *)call),
        error);
}

FelixStatus felixgo_publish_records(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, const uint8_t *data,
                                    const size_t *lens, const uint8_t *keys,
                                    const size_t *key_lens, size_t count, FelixAckMode ack,
                                    FelixDelivery delivery, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_publish_records(client, tenant_id, ns, stream, data, lens,
                                                        keys, key_lens, count, ack, delivery,
                                                        cancel, on_records, (void *)call),
                           error);
}

FelixStatus felixgo_publish_if(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, const uint32_t *shard, const uint8_t *key,
                               size_t key_len, const uint8_t *data, const size_t *lens,
                               size_t count, uint64_t expected, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error) {
    FelixStatus status =
        shard ? felix_client_publish_if_on_shard(client, tenant_id, ns, stream, *shard, data, lens,
                                                 count, expected, cancel, on_publish_if,
                                                 (void *)call)
              : felix_client_publish_if(client, tenant_id, ns, stream, key, key_len, data, lens,
                                        count, expected, cancel, on_publish_if, (void *)call);
    return felixgo_started(status, error);
}

/* Producers. */

static void on_done(void *call, FelixStatus status, const char *message) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDone((uintptr_t)call, &error);
}
static void on_producer(void *call, FelixStatus status, const char *message,
                        FelixProducer *producer) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnProducer((uintptr_t)call, &error, producer);
}
static void on_handed(void *call, FelixStatus status, const char *message, FelixHanded *handed) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnHanded((uintptr_t)call, &error, handed);
}

FelixStatus felixgo_open_producer(const FelixClient *client, const FelixCancelToken *cancel,
                                  uintptr_t call, felixgo_error *error) {
    return felixgo_started(
        felix_client_idempotent_producer(client, cancel, on_producer, (void *)call), error);
}

FelixStatus felixgo_producer_publish(bool hand_off, const FelixProducer *producer,
                                     const char *tenant_id, const char *ns, const char *stream,
                                     const uint8_t *data, const size_t *lens, size_t count,
                                     const uint8_t *key, size_t key_len,
                                     const FelixCancelToken *cancel, uintptr_t call,
                                     felixgo_error *error) {
    FelixStatus status =
        hand_off ? felix_producer_hand_off_batch(producer, tenant_id, ns, stream, data, lens, count,
                                                 key, key_len, cancel, on_handed, (void *)call)
                 : felix_producer_publish(producer, tenant_id, ns, stream, data, lens, count, key,
                                          key_len, cancel, on_offset, (void *)call);
    return felixgo_started(status, error);
}

FelixStatus felixgo_producer_publish_batches(bool hand_off, const FelixProducer *producer,
                                             const char *tenant_id, const char *ns,
                                             const char *stream, const uint8_t *data,
                                             const size_t *lens, size_t count,
                                             const size_t *batch_sizes, size_t batch_count,
                                             const FelixCancelToken *cancel, uintptr_t call,
                                             felixgo_error *error) {
    FelixStatus status =
        hand_off
            ? felix_producer_hand_off_batches(producer, tenant_id, ns, stream, data, lens, count,
                                              batch_sizes, batch_count, cancel, on_handed,
                                              (void *)call)
            : felix_producer_publish_batches(producer, tenant_id, ns, stream, data, lens, count,
                                             batch_sizes, batch_count, cancel, on_done,
                                             (void *)call);
    return felixgo_started(status, error);
}

FelixStatus felixgo_producer_abandon(bool hand_off, const FelixProducer *producer,
                                     const char *tenant_id, const char *ns, const char *stream,
                                     const FelixCancelToken *cancel, uintptr_t call,
                                     felixgo_error *error) {
    FelixStatus status =
        hand_off ? felix_producer_hand_off_abandon(producer, tenant_id, ns, stream, cancel,
                                                   on_handed, (void *)call)
                 : felix_producer_abandon_in_doubt(producer, tenant_id, ns, stream, cancel, on_done,
                                                   (void *)call);
    return felixgo_started(status, error);
}

FelixStatus felixgo_producer_close(const FelixProducer *producer, int64_t timeout_ms,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error) {
    return felixgo_started(felix_producer_close(producer, timeout_ms, cancel, on_done, (void *)call), error);
}

FelixStatus felixgo_handed_wait(bool offset, const FelixHanded *handed,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error) {
    return felixgo_started(offset ? felix_handed_offset(handed, cancel, on_offset, (void *)call)
                                  : felix_handed_done(handed, cancel, on_done, (void *)call),
                           error);
}

FelixStatus felixgo_producer_id(const FelixProducer *producer, const char *tenant_id,
                                const char *ns, const char *stream, uint64_t *out,
                                felixgo_error *error) {
    return felixgo_started(stream ? felix_producer_id_for(producer, tenant_id, ns, stream, out)
                                  : felix_producer_id(producer, out),
                           error);
}
