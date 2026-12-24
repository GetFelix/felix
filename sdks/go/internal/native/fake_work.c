//go:build felixfake

#include "fake_log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Consumer groups, on the streams of fake_stream.c. There is no visibility
   timeout: only a nack ends a claim. */

typedef struct {
    uint64_t offset;
    uint32_t attempts;
    enum { CLAIMED, OWED, SETTLED, DEAD } state;
} claim;
typedef struct {
    char stream[64], name[64];
    uint32_t shard;
    bool exists;
    uint64_t next;
    claim claims[256];
    size_t count;
} group;

static group groups[512];

/* The group on one shard, or NULL when it does not exist and `make` is false. */
static group *group_of(const char *stream, uint32_t shard, const char *name, bool make) {
    for (size_t i = 0; i < sizeof groups / sizeof *groups; i++) {
        group *g = &groups[i];
        bool same = g->exists && g->shard == shard && !strcmp(g->stream, stream) && !strcmp(g->name, name);
        if (same) return g;
        if (g->exists || !make) continue;
        *g = (group){.shard = shard, .exists = true};
        snprintf(g->stream, sizeof g->stream, "%s", stream);
        snprintf(g->name, sizeof g->name, "%s", name);
        return g;
    }
    return NULL;
}
static claim *claim_of(group *g, uint64_t offset) {
    for (size_t i = 0; g && i < g->count; i++)
        if (g->claims[i].offset == offset) return &g->claims[i];
    return NULL;
}

typedef enum { ACK, NACK, DEAD_LETTER, DISCARD, REDRIVE, EXTEND, POLL, POLL_ALL, OFFSETS, CREATE,
               SEEK, DESCRIBE, DELETE, OPEN } group_call;
typedef struct {
    fake_job job;
    group_call call;
    char group[64];
    uint32_t shard, max, attempts;
    bool every_shard;
    uint64_t offset, millis, wait;
    FelixStartKind start;
    void (*callback)(void);
} group_job;

#define CALL(type, ...) ((type)j->callback)(job->user_data, status, message, __VA_ARGS__)

struct FelixShardedGroup {
    fake_object o;
    char stream[64], group[64];
    atomic_uint turn;
};

static size_t poll(group_job *j, uint32_t shard, FelixGroupRecord *out) {
    group *g = group_of(j->job.name, shard, j->group, true);
    fake_log *log = fake_log_of(j->job.name, shard);
    size_t count = 0;
    while (count < j->max) {
        claim *c = NULL;
        for (size_t i = 0; i < g->count && !c; i++)
            if (g->claims[i].state == OWED) c = &g->claims[i];
        if (!c && g->next < log->len) {
            if (g->count == sizeof g->claims / sizeof *g->claims) fake_die("too many claims");
            c = &g->claims[g->count++];
            *c = (claim){.offset = g->next++};
        }
        if (!c) break;
        c->state = CLAIMED;
        c->attempts++;
        fake_record *r = &log->records[c->offset];
        out[count++] = (FelixGroupRecord){
            .offset = c->offset, .attempts = c->attempts, .skipped_before = 2,
            .payload = r->len ? r->data : NULL, .payload_len = r->len,
            .publisher = "alice", .publisher_len = 5, .has_timestamp = true,
            .timestamp_micros = 1700000000000001, .skipped_reason = FELIX_SKIP_LOST_IN_REFORM};
    }
    return count;
}

static FelixStatus settle(group_job *j, const char **message) {
    group *g = group_of(j->job.name, j->shard, j->group, false);
    claim *c = claim_of(g, j->offset);
    bool dead = j->call == DISCARD || j->call == REDRIVE;
    bool current = c && c->state == (dead ? DEAD : CLAIMED);
    if (j->call == NACK || j->call == EXTEND) current = current && c->attempts == j->attempts;
    if (!current) {
        *message = "stale_claim: the claim is over";
        return FELIX_STATUS_ERROR;
    }
    if (j->call == NACK || j->call == REDRIVE) c->state = OWED;
    if (j->call == ACK || j->call == DISCARD) c->state = SETTLED;
    if (j->call == DEAD_LETTER) c->state = DEAD;
    return FELIX_STATUS_OK;
}

static bool group_step(fake_job *job) {
    group_job *j = (group_job *)job;
    FelixStatus status;
    const char *message;
    bool write = j->call != POLL && j->call != POLL_ALL && j->call != OFFSETS && j->call != DESCRIBE &&
                 j->call != OPEN;
    if (!fake_outcome(job, write, &status, &message)) return false;
    uint32_t shards = fake_shards(job->name);
    if (status == FELIX_STATUS_OK && !j->every_shard && j->shard >= shards) {
        status = FELIX_STATUS_NOT_FOUND;
        message = "the stream has no such shard";
    }
    bool worked = status == FELIX_STATUS_OK;
    uint32_t from = j->every_shard ? 0 : j->shard, to = j->every_shard ? shards : j->shard + 1;
    size_t count = 0;
    fake_lock();
    switch (j->call) {
    case ACK: case NACK: case DEAD_LETTER: case DISCARD: case REDRIVE:
        if (worked) status = settle(j, &message);
        fake_unlock();
        ((FelixDoneCallback)j->callback)(job->user_data, status, message);
        return true;
    case EXTEND:
        if (worked) status = settle(j, &message);
        fake_unlock();
        CALL(FelixExtendCallback, status == FELIX_STATUS_OK ? j->millis : 0);
        return true;
    case POLL: {
        FelixGroupRecord *records = fake_alloc((j->max + 1) * sizeof *records);
        if (worked) count = poll(j, j->shard, records);
        fake_unlock();
        /* Without work, a poll with a wait is held until it is cancelled. */
        if (worked && !count && j->wait) {
            free(records);
            return false;
        }
        CALL(FelixGroupPollCallback, worked ? records : NULL, count);
        memset(records, 0xAA, j->max * sizeof *records);
        free(records);
        return true;
    }
    case POLL_ALL: {
        FelixGroupRecord *records = fake_alloc((j->max + 1) * sizeof *records);
        FelixShardedGroupRecord *out = fake_alloc((j->max + 1) * sizeof *out);
        uint32_t turn = worked ? atomic_fetch_add(&((FelixShardedGroup *)job->handle)->turn, 1) : 0;
        for (uint32_t i = 0; worked && i < shards && !count; i++) {
            uint32_t shard = (turn + i) % shards;
            count = poll(j, shard, records);
            for (size_t r = 0; r < count; r++)
                out[r] = (FelixShardedGroupRecord){.shard = shard, .record = records[r]};
        }
        fake_unlock();
        CALL(FelixShardedGroupPollCallback, worked ? out : NULL, count);
        memset(out, 0xAA, j->max * sizeof *out);
        free(out);
        free(records);
        return true;
    }
    case OFFSETS: {
        uint64_t offsets[256];
        group *g = worked ? group_of(job->name, j->shard, j->group, false) : NULL;
        for (size_t i = 0; g && i < g->count; i++)
            if (g->claims[i].state == DEAD) offsets[count++] = g->claims[i].offset;
        fake_unlock();
        CALL(FelixOffsetsCallback, count ? offsets : NULL, count);
        return true;
    }
    case CREATE: case SEEK: {
        FelixGroupPosition positions[8];
        for (uint32_t shard = from; worked && shard < to; shard++) {
            bool there = group_of(job->name, shard, j->group, false) != NULL;
            group *g = group_of(job->name, shard, j->group, true);
            if (!g) fake_die("too many groups");
            bool moved = j->call == SEEK || !there;
            if (moved) {
                g->count = 0;
                g->next = j->start == FELIX_START_LATEST ? fake_log_of(job->name, shard)->len
                          : j->start == FELIX_START_EARLIEST ? 0 : j->offset;
            }
            positions[count++] = (FelixGroupPosition){.offset = g->next, .moved = moved};
        }
        fake_unlock();
        if (j->every_shard)
            CALL(FelixGroupPositionsCallback, worked ? positions : NULL, count);
        else
            CALL(FelixGroupPositionCallback, worked ? positions[0].offset : 0, worked && positions[0].moved);
        return true;
    }
    case DESCRIBE: {
        FelixGroupInfo infos[8] = {0};
        for (uint32_t shard = from; worked && shard < to; shard++) {
            FelixGroupInfo *info = &infos[count++];
            info->tail = fake_log_of(job->name, shard)->len;
            group *g = group_of(job->name, shard, j->group, false);
            if (!g) continue;
            info->has_committed = true;
            info->committed = g->next;
            for (size_t i = g->count; i-- > 0;) {
                if (g->claims[i].state == CLAIMED || g->claims[i].state == OWED)
                    info->committed = g->claims[i].offset;
                info->in_flight += g->claims[i].state == CLAIMED;
                info->owed += g->claims[i].state == OWED;
                info->dead_letters += g->claims[i].state == DEAD;
            }
        }
        fake_unlock();
        if (j->every_shard)
            CALL(FelixGroupInfosCallback, worked ? infos : NULL, count);
        else
            CALL(FelixGroupInfoCallback, worked ? infos : NULL);
        memset(infos, 0xAA, sizeof infos);
        return true;
    }
    case DELETE:
        for (uint32_t shard = from; worked && shard < to; shard++) {
            group *g = group_of(job->name, shard, j->group, false);
            if (g) g->exists = false, count++;
        }
        fake_unlock();
        CALL(FelixDeletedCallback, count > 0);
        return true;
    case OPEN: {
        fake_unlock();
        FelixShardedGroup *g = NULL;
        if (worked) {
            g = fake_object_new(sizeof *g);
            snprintf(g->stream, sizeof g->stream, "%s", job->name);
            snprintf(g->group, sizeof g->group, "%s", j->group);
        }
        CALL(FelixShardedGroupCallback, g);
        return true;
    }
    }
    fake_die("no such group call");
    return true;
}

static group_job *group_call_new(group_call call, const FelixClient *client, const char *stream,
                                 const char *name, const FelixCancelToken *cancel, void *callback,
                                 void *user_data) {
    group_job *j = fake_job_new(sizeof *j, group_step, client, cancel, stream, user_data);
    j->call = call;
    snprintf(j->group, sizeof j->group, "%s", name);
    j->callback = (void (*)(void))callback;
    return j;
}
/* Runs BODY, which fills in `j`, and starts the call. */
#define GROUP_CALL(CALL_KIND, ...)                                                               \
    do {                                                                                         \
        (void)tenant_id, (void)ns;                                                               \
        fake_enter(client);                                                                      \
        group_job *j = group_call_new(CALL_KIND, client, stream, group, cancel, (void *)callback, \
                                      user_data);                                                \
        __VA_ARGS__;                                                                             \
        FelixStatus status = fake_start(j);                                                      \
        fake_leave(client);                                                                      \
        return status;                                                                           \
    } while (0)
#define ON const FelixClient *client, const char *tenant_id, const char *ns, const char *stream
#define THEN(type) const FelixCancelToken *cancel, type callback, void *user_data

FelixStatus felix_client_group_ack(ON, uint32_t shard, const char *group, uint64_t offset,
                                   THEN(FelixDoneCallback)) {
    GROUP_CALL(ACK, j->shard = shard, j->offset = offset);
}
FelixStatus felix_client_group_nack(ON, uint32_t shard, const char *group, uint64_t offset,
                                    uint32_t attempts, uint64_t delay_ms, THEN(FelixDoneCallback)) {
    GROUP_CALL(NACK, j->shard = shard, j->offset = offset, j->attempts = attempts, j->millis = delay_ms);
}
FelixStatus felix_client_group_dead_letter(ON, uint32_t shard, const char *group, uint64_t offset,
                                           THEN(FelixDoneCallback)) {
    GROUP_CALL(DEAD_LETTER, j->shard = shard, j->offset = offset);
}
FelixStatus felix_client_group_discard(ON, uint32_t shard, const char *group, uint64_t offset,
                                       THEN(FelixDoneCallback)) {
    GROUP_CALL(DISCARD, j->shard = shard, j->offset = offset);
}
FelixStatus felix_client_group_redrive(ON, uint32_t shard, const char *group, uint64_t offset,
                                       THEN(FelixDoneCallback)) {
    GROUP_CALL(REDRIVE, j->shard = shard, j->offset = offset);
}
FelixStatus felix_client_group_extend(ON, uint32_t shard, const char *group, uint64_t offset,
                                      uint32_t attempts, uint64_t extend_ms, THEN(FelixExtendCallback)) {
    if (!extend_ms) return fake_refuse("extend_ms must be at least one");
    GROUP_CALL(EXTEND, j->shard = shard, j->offset = offset, j->attempts = attempts, j->millis = extend_ms);
}
FelixStatus felix_client_group_poll(ON, uint32_t shard, const char *group, uint32_t max_records,
                                    uint64_t wait_ms, uint64_t visibility_ms, const char *consumer,
                                    bool reclaim, THEN(FelixGroupPollCallback)) {
    (void)visibility_ms;
    if (!max_records) return fake_refuse("max_records must be at least one");
    if (reclaim && !consumer) return fake_refuse("reclaim needs a consumer");
    GROUP_CALL(POLL, j->shard = shard, j->max = max_records, j->wait = wait_ms);
}
FelixStatus felix_client_group_dead_letters(ON, uint32_t shard, const char *group,
                                            THEN(FelixOffsetsCallback)) {
    GROUP_CALL(OFFSETS, j->shard = shard);
}
FelixStatus felix_client_group_create(ON, uint32_t shard, const char *group, FelixStartKind start,
                                      uint64_t start_offset, THEN(FelixGroupPositionCallback)) {
    GROUP_CALL(CREATE, j->shard = shard, j->start = start, j->offset = start_offset);
}
FelixStatus felix_client_group_seek(ON, uint32_t shard, const char *group, FelixStartKind start,
                                    uint64_t start_offset, THEN(FelixGroupPositionCallback)) {
    GROUP_CALL(SEEK, j->shard = shard, j->start = start, j->offset = start_offset);
}
FelixStatus felix_client_group_create_stream(ON, const char *group, FelixStartKind start,
                                             uint64_t start_offset, THEN(FelixGroupPositionsCallback)) {
    GROUP_CALL(CREATE, j->every_shard = true, j->start = start, j->offset = start_offset);
}
FelixStatus felix_client_group_seek_stream(ON, const char *group, FelixStartKind start,
                                           uint64_t start_offset, THEN(FelixGroupPositionsCallback)) {
    GROUP_CALL(SEEK, j->every_shard = true, j->start = start, j->offset = start_offset);
}
FelixStatus felix_client_group_describe(ON, uint32_t shard, const char *group,
                                        THEN(FelixGroupInfoCallback)) {
    GROUP_CALL(DESCRIBE, j->shard = shard);
}
FelixStatus felix_client_group_delete(ON, uint32_t shard, const char *group,
                                      THEN(FelixDeletedCallback)) {
    GROUP_CALL(DELETE, j->shard = shard);
}
FelixStatus felix_client_group_describe_stream(ON, const char *group, THEN(FelixGroupInfosCallback)) {
    GROUP_CALL(DESCRIBE, j->every_shard = true);
}
FelixStatus felix_client_group_delete_stream(ON, const char *group, THEN(FelixDeletedCallback)) {
    GROUP_CALL(DELETE, j->every_shard = true);
}
FelixStatus felix_client_group_sharded(ON, const char *group, THEN(FelixShardedGroupCallback)) {
    GROUP_CALL(OPEN, j->every_shard = true);
}

void felix_sharded_group_free(FelixShardedGroup *group) { fake_free_handle(group); }
FelixStatus felix_sharded_group_shards(const FelixShardedGroup *g, uint32_t *out) {
    fake_enter(g);
    *out = fake_shards(g->stream);
    fake_leave(g);
    return fake_ok();
}
FelixStatus felix_sharded_group_poll(const FelixShardedGroup *g, uint32_t max_records,
                                     THEN(FelixShardedGroupPollCallback)) {
    if (!max_records) return fake_refuse("max_records must be at least one");
    fake_enter(g);
    group_job *j = group_call_new(POLL_ALL, (const FelixClient *)g, g->stream, g->group, cancel,
                                  (void *)callback, user_data);
    j->every_shard = true, j->max = max_records;
    FelixStatus status = fake_start(j);
    fake_leave(g);
    return status;
}
