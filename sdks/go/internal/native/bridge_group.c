#include "_cgo_export.h"
#include "bridge.h"

static void on_settled(void *call, FelixStatus status, const char *message) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDone((uintptr_t)call, &error);
}
static void on_extended(void *call, FelixStatus status, const char *message, uint64_t visible_ms) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnExtended((uintptr_t)call, &error, visible_ms);
}
static void on_polled(void *call, FelixStatus status, const char *message,
                      const FelixGroupRecord *records, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPolled((uintptr_t)call, &error, (FelixGroupRecord *)records, count);
}
static void on_polled_all(void *call, FelixStatus status, const char *message,
                          const FelixShardedGroupRecord *records, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPolledAll((uintptr_t)call, &error, (FelixShardedGroupRecord *)records, count);
}
static void on_offsets(void *call, FelixStatus status, const char *message, const uint64_t *offsets,
                       size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnOffsets((uintptr_t)call, &error, (uint64_t *)offsets, count);
}
static void on_placed(void *call, FelixStatus status, const char *message, uint64_t offset,
                      bool moved) {
    felixgo_error error = felixgo_finished(status, message);
    FelixGroupPosition position = {.offset = offset, .moved = moved};
    felixgoOnPlaced((uintptr_t)call, &error, &position, status == FELIX_STATUS_OK);
}
static void on_placed_all(void *call, FelixStatus status, const char *message,
                          const FelixGroupPosition *positions, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnPlaced((uintptr_t)call, &error, (FelixGroupPosition *)positions, count);
}
static void on_described(void *call, FelixStatus status, const char *message,
                         const FelixGroupInfo *infos, size_t count) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDescribed((uintptr_t)call, &error, (FelixGroupInfo *)infos, count);
}
static void on_described_shard(void *call, FelixStatus status, const char *message,
                               const FelixGroupInfo *info) {
    on_described(call, status, message, info, info != NULL);
}
static void on_deleted(void *call, FelixStatus status, const char *message, bool existed) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnDeleted((uintptr_t)call, &error, existed);
}
static void on_open(void *call, FelixStatus status, const char *message, FelixShardedGroup *group) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnGroupOpen((uintptr_t)call, &error, group);
}

FelixStatus felixgo_group_settle(int how, const FelixClient *client, const char *tenant_id,
                                 const char *ns, const char *stream, uint32_t shard,
                                 const char *group, uint64_t offset, uint32_t attempts,
                                 uint64_t delay_ms, const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    FelixStatus status = FELIX_STATUS_INVALID_ARGUMENT;
    void *data = (void *)call;
    switch (how) {
    case FELIXGO_ACK:
        status = felix_client_group_ack(client, tenant_id, ns, stream, shard, group, offset, cancel,
                                        on_settled, data);
        break;
    case FELIXGO_NACK:
        status = felix_client_group_nack(client, tenant_id, ns, stream, shard, group, offset,
                                         attempts, delay_ms, cancel, on_settled, data);
        break;
    case FELIXGO_DEAD_LETTER:
        status = felix_client_group_dead_letter(client, tenant_id, ns, stream, shard, group, offset,
                                                cancel, on_settled, data);
        break;
    case FELIXGO_DISCARD:
        status = felix_client_group_discard(client, tenant_id, ns, stream, shard, group, offset,
                                            cancel, on_settled, data);
        break;
    case FELIXGO_REDRIVE:
        status = felix_client_group_redrive(client, tenant_id, ns, stream, shard, group, offset,
                                            cancel, on_settled, data);
        break;
    }
    return felixgo_started(status, error);
}

FelixStatus felixgo_group_extend(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, uint32_t shard, const char *group,
                                 uint64_t offset, uint32_t attempts, uint64_t extend_ms,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    return felixgo_started(felix_client_group_extend(client, tenant_id, ns, stream, shard, group,
                                                     offset, attempts, extend_ms, cancel,
                                                     on_extended, (void *)call),
                           error);
}

FelixStatus felixgo_group_poll(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, uint32_t shard, const char *group,
                               uint32_t max_records, uint64_t wait_ms, uint64_t visibility_ms,
                               const char *consumer, bool reclaim, const FelixCancelToken *cancel,
                               uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_group_poll(client, tenant_id, ns, stream, shard, group,
                                                   max_records, wait_ms, visibility_ms, consumer,
                                                   reclaim, cancel, on_polled, (void *)call),
                           error);
}

FelixStatus felixgo_group_dead_letters(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *stream, uint32_t shard,
                                       const char *group, const FelixCancelToken *cancel,
                                       uintptr_t call, felixgo_error *error) {
    return felixgo_started(felix_client_group_dead_letters(client, tenant_id, ns, stream, shard,
                                                           group, cancel, on_offsets,
                                                           (void *)call),
                           error);
}

FelixStatus felixgo_group_place(bool seek, const FelixClient *client, const char *tenant_id,
                                const char *ns, const char *stream, uint32_t shard,
                                const char *group, FelixStartKind start, uint64_t start_offset,
                                const FelixCancelToken *cancel, uintptr_t call,
                                felixgo_error *error) {
    return felixgo_started((seek ? felix_client_group_seek : felix_client_group_create)(
                               client, tenant_id, ns, stream, shard, group, start, start_offset,
                               cancel, on_placed, (void *)call),
                           error);
}

FelixStatus felixgo_group_place_all(bool seek, const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, const char *group,
                                    FelixStartKind start, const FelixCancelToken *cancel,
                                    uintptr_t call, felixgo_error *error) {
    return felixgo_started(
        (seek ? felix_client_group_seek_stream : felix_client_group_create_stream)(
            client, tenant_id, ns, stream, group, start, 0, cancel, on_placed_all, (void *)call),
        error);
}

FelixStatus felixgo_group_describe(const FelixClient *client, const char *tenant_id,
                                   const char *ns, const char *stream, const uint32_t *shard,
                                   const char *group, const FelixCancelToken *cancel,
                                   uintptr_t call, felixgo_error *error) {
    if (shard)
        return felixgo_started(felix_client_group_describe(client, tenant_id, ns, stream, *shard,
                                                           group, cancel, on_described_shard,
                                                           (void *)call),
                               error);
    return felixgo_started(felix_client_group_describe_stream(client, tenant_id, ns, stream, group,
                                                              cancel, on_described, (void *)call),
                           error);
}

FelixStatus felixgo_group_delete(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, const uint32_t *shard, const char *group,
                                 const FelixCancelToken *cancel, uintptr_t call,
                                 felixgo_error *error) {
    if (shard)
        return felixgo_started(felix_client_group_delete(client, tenant_id, ns, stream, *shard,
                                                         group, cancel, on_deleted, (void *)call),
                               error);
    return felixgo_started(felix_client_group_delete_stream(client, tenant_id, ns, stream, group,
                                                            cancel, on_deleted, (void *)call),
                           error);
}

FelixStatus felixgo_group_open(const FelixClient *client, const char *tenant_id, const char *ns,
                               const char *stream, const char *group,
                               const FelixCancelToken *cancel, uintptr_t call,
                               felixgo_error *error) {
    return felixgo_started(felix_client_group_sharded(client, tenant_id, ns, stream, group, cancel,
                                                      on_open, (void *)call),
                           error);
}

FelixStatus felixgo_group_poll_all(const FelixShardedGroup *group, uint32_t max_records,
                                   const FelixCancelToken *cancel, uintptr_t call,
                                   felixgo_error *error) {
    return felixgo_started(
        felix_sharded_group_poll(group, max_records, cancel, on_polled_all, (void *)call), error);
}

FelixStatus felixgo_read_group(const FelixShardedGroup *group, uint32_t *shards,
                               felixgo_error *error) {
    return felixgo_started(felix_sharded_group_shards(group, shards), error);
}
