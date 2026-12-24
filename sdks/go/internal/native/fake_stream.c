//go:build felixfake

#include "fake_identity.h"
#include "fake_log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Streams by name, besides those in fake_outcome:
     hang      accepts a call and answers only when cancelled
     refused   refuses the call itself
     deleted   a subscription to it ends at once
     ended     the same, closed by the broker
     cut       loses its connection after the first event, and recovers
     lag       a subscription falls behind after its first event
     whoami    stores who published instead of the record
     renew     a subscription asks the token provider for a token
   A subscription to every shard of these loses the shard after its first event:
     trimmed   the next two records were removed
     no-access the broker refuses the token
     lag       carries on after the last event
     moved     another broker takes the shard over, as for mem-moved
   A subscription to every shard of a "wide-refused..." stream is refused when it
   starts shard 1 before offset 2.
   Names that start with "mem" are in memory: their events have no offsets, and
   "mem-cut" and "mem-drop" end for good after the first event.
   Every other stream stores what is published and delivers it. A publish with
   FELIX_ACK_NONE waits in the client for a flush, and is lost without one. */

static bool is(const char *a, const char *b) { return !strcmp(a, b); }
static bool in_memory(const char *stream) { return !strncmp(stream, "mem", 3); }

uint32_t fake_shards(const char *stream) { return strncmp(stream, "wide", 4) ? 1 : 3; }
uint32_t fake_shard_of(const char *stream, const uint8_t *key, size_t key_len) {
    uint32_t sum = 0;
    for (size_t i = 0; i < key_len; i++) sum += key[i];
    return sum % fake_shards(stream);
}

static struct { char name[64]; uint32_t shard; fake_log log; } logs[1024];

fake_log *fake_log_of(const char *stream, uint32_t shard) {
    for (size_t i = 0; i < sizeof logs / sizeof *logs; i++) {
        if (!logs[i].name[0]) {
            snprintf(logs[i].name, sizeof logs[i].name, "%s", stream);
            logs[i].shard = shard;
        }
        if (is(logs[i].name, stream) && logs[i].shard == shard) return &logs[i].log;
    }
    fake_die("too many streams");
    return NULL;
}
uint64_t fake_append(fake_log *log, const void *data, size_t len) {
    if (log->len == log->cap) {
        log->cap = log->cap ? log->cap * 2 : 64;
        log->records = realloc(log->records, log->cap * sizeof *log->records);
        if (!log->records) fake_die("out of memory");
    }
    log->records[log->len] = (fake_record){fake_copy(data, len), len};
    return log->len++;
}

/* Clients. */

typedef struct queued {
    char stream[64];
    uint32_t shard;
    fake_record record;
    struct queued *next;
} queued;

struct FelixClient {
    fake_object o;
    queued *queue; /* Published with FELIX_ACK_NONE, newest first. */
    bool finished;
    char who[128];
    fake_tokens *own, *shared; /* An identity shares its parent's connections. */
};
FelixClient *fake_client_new(const char *who, fake_tokens *own, fake_tokens *shared) {
    FelixClient *c = fake_object_new(sizeof *c);
    snprintf(c->who, sizeof c->who, "%s", who);
    /* What a connected client opens keeps its provider, an identity's does not. */
    c->own = shared ? own : NULL, c->shared = shared ? shared : own;
    return c;
}
fake_tokens *fake_client_tokens(const FelixClient *client, bool own) {
    return own && client->own ? client->own : client->shared;
}

void felix_client_free(FelixClient *client) {
    fake_free_handle(client);
    fake_tokens_drop(client->own);
    fake_tokens_drop(client->shared);
}

typedef struct { fake_job job; FelixDoneCallback callback; } flush_job;

static void write_queue(queued *q) {
    if (!q) return;
    write_queue(q->next);
    fake_append(fake_log_of(q->stream, q->shard), q->record.data, q->record.len);
}
static bool flush_step(fake_job *job) {
    FelixClient *client = (FelixClient *)job->handle;
    FelixStatus status = fake_cancelled(job) ? FELIX_STATUS_CANCELLED : FELIX_STATUS_OK;
    if (status == FELIX_STATUS_OK) {
        fake_lock();
        write_queue(client->queue);
        client->queue = NULL;
        client->finished = true;
        fake_unlock();
    }
    ((flush_job *)job)->callback(job->user_data, status, NULL);
    return true;
}
FelixStatus felix_client_flush(const FelixClient *client, const FelixCancelToken *cancel,
                               FelixDoneCallback callback, void *user_data) {
    fake_enter(client);
    flush_job *j = fake_job_new(sizeof *j, flush_step, client, cancel, "", user_data);
    j->callback = callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}

/* Publishing. */

typedef struct {
    fake_job job;
    uint32_t shard;
    FelixAckMode ack;
    uint8_t *data;
    size_t *lens, count;
    FelixPublishCallback one;
    FelixBatchCallback many;
} publish_job;

static bool publish_step(fake_job *job) {
    publish_job *j = (publish_job *)job;
    FelixClient *client = (FelixClient *)job->handle;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, true, &status, &message)) return false;
    FelixRecordResult *results = fake_alloc(sizeof *results * (j->count + 1));
    if (status == FELIX_STATUS_OK && j->shard >= fake_shards(job->name)) {
        status = FELIX_STATUS_NOT_FOUND;
        message = "the stream has no such shard";
    }
    fake_lock();
    if (status == FELIX_STATUS_OK && client->finished) {
        status = FELIX_STATUS_ERROR;
        message = "this client has finished publishing";
    }
    const uint8_t *at = j->data;
    for (size_t i = 0; status == FELIX_STATUS_OK && i < j->count; at += j->lens[i++]) {
        if (j->ack == FELIX_ACK_NONE) {
            queued *q = fake_alloc(sizeof *q);
            *q = (queued){.shard = j->shard, .record = {fake_copy(at, j->lens[i]), j->lens[i]},
                          .next = client->queue};
            snprintf(q->stream, sizeof q->stream, "%s", job->name);
            client->queue = q;
        } else {
            bool who = is(job->name, "whoami");
            results[i].offset = fake_append(fake_log_of(job->name, j->shard), who ? client->who : (void *)at,
                                            who ? strlen(client->who) : j->lens[i]);
            results[i].has_offset = !in_memory(job->name);
        }
    }
    fake_unlock();
    bool worked = status == FELIX_STATUS_OK;
    if (j->one)
        j->one(job->user_data, status, message, results[0].has_offset, results[0].offset);
    else
        j->many(job->user_data, status, message, worked ? results : NULL, worked ? j->count : 0);
    memset(results, 0xAA, sizeof *results * (j->count + 1));
    free(results);
    free(j->data);
    free(j->lens);
    return true;
}
static FelixStatus publish(const FelixClient *client, const char *stream, uint32_t shard,
                           const uint8_t *data, const size_t *lens, size_t count, FelixAckMode ack,
                           const FelixCancelToken *cancel, FelixPublishCallback one,
                           FelixBatchCallback many, void *user_data) {
    fake_enter(client);
    FelixStatus status;
    if (is(stream, "refused")) {
        status = fake_refuse("the fake refuses this stream");
    } else {
        size_t len = 0;
        for (size_t i = 0; i < count; i++) len += lens[i];
        publish_job *j = fake_job_new(sizeof *j, publish_step, client, cancel, stream, user_data);
        j->shard = shard, j->ack = ack, j->count = count, j->one = one, j->many = many;
        j->data = fake_copy(data, len);
        j->lens = fake_copy(lens, count * sizeof *lens);
        status = fake_start(j);
    }
    fake_leave(client);
    return status;
}
FelixStatus felix_client_publish(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, const uint8_t *payload, size_t payload_len,
                                 const uint8_t *key, size_t key_len, FelixAckMode ack,
                                 FelixDelivery delivery, const FelixCancelToken *cancel,
                                 FelixPublishCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)delivery;
    return publish(client, stream, fake_shard_of(stream, key, key_len), payload, &payload_len, 1, ack,
                   cancel, callback, NULL, user_data);
}
FelixStatus felix_client_publish_batch(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *stream, const uint8_t *data,
                                       const size_t *lens, size_t count, const uint8_t *key,
                                       size_t key_len, FelixAckMode ack,
                                       const FelixCancelToken *cancel, FelixBatchCallback callback,
                                       void *user_data) {
    (void)tenant_id, (void)ns;
    return publish(client, stream, fake_shard_of(stream, key, key_len), data, lens, count, ack, cancel,
                   NULL, callback, user_data);
}
FelixStatus felix_client_publish_on_shard(const FelixClient *client, const char *tenant_id,
                                          const char *ns, const char *stream, uint32_t shard,
                                          const uint8_t *data, const size_t *lens, size_t count,
                                          FelixAckMode ack, const FelixCancelToken *cancel,
                                          FelixBatchCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return publish(client, stream, shard, data, lens, count, ack, cancel, NULL, callback, user_data);
}

/* Events. Every one has the same key, publisher, headers and time. */

struct FelixEvent {
    fake_object o;
    fake_record record;
    uint64_t offset;
    bool has_offset;
};

/* The record at *next of a shard, or NULL. */
static FelixEvent *take(const char *stream, uint32_t shard, uint64_t *next) {
    FelixEvent *event = NULL;
    fake_lock();
    fake_log *log = fake_log_of(stream, shard);
    if (*next < log->len) {
        event = fake_object_new(sizeof *event);
        event->record = log->records[*next];
        event->offset = (*next)++;
        event->has_offset = !in_memory(stream);
    }
    fake_unlock();
    return event;
}
static uint64_t tail_of(const char *stream, uint32_t shard) {
    fake_lock();
    uint64_t tail = fake_log_of(stream, shard)->len;
    fake_unlock();
    return tail;
}
static uint64_t start_of(const char *stream, uint32_t shard, FelixStartKind kind, uint64_t offset) {
    return kind == FELIX_START_LATEST ? tail_of(stream, shard)
           : kind == FELIX_START_EARLIEST ? 0 : offset;
}

static void bytes(const char *text, const uint8_t **out, size_t *len) {
    *len = strlen(text);
    *out = *len ? (const uint8_t *)text : NULL;
}
FelixStatus felix_event_payload(const FelixEvent *e, const uint8_t **out, size_t *len) {
    fake_enter(e);
    *out = e->record.len ? e->record.data : NULL, *len = e->record.len;
    fake_leave(e);
    return fake_ok();
}
FelixStatus felix_event_offset(const FelixEvent *e, uint64_t *out, bool *has) {
    *out = e->has_offset ? e->offset : 0, *has = e->has_offset;
    return fake_ok();
}
FelixStatus felix_event_skipped_before(const FelixEvent *e, uint64_t *out) {
    (void)e;
    *out = 4;
    return fake_ok();
}
FelixStatus felix_event_skip_reason(const FelixEvent *e, FelixSkipReason *out) {
    (void)e;
    *out = FELIX_SKIP_LOST_IN_REFORM;
    return fake_ok();
}
FelixStatus felix_event_publisher(const FelixEvent *e, const uint8_t **out, size_t *len) {
    (void)e;
    bytes("alice", out, len);
    return fake_ok();
}
FelixStatus felix_event_timestamp(const FelixEvent *e, uint64_t *out, bool *has) {
    (void)e;
    *out = 1700000000000001, *has = true;
    return fake_ok();
}
FelixStatus felix_event_key(const FelixEvent *e, const uint8_t **out, size_t *len) {
    (void)e;
    bytes("order-17", out, len);
    return fake_ok();
}
FelixStatus felix_event_header_count(const FelixEvent *e, size_t *out) {
    (void)e;
    *out = 2;
    return fake_ok();
}
FelixStatus felix_event_header(const FelixEvent *e, size_t index, const uint8_t **name,
                               size_t *name_len, const uint8_t **value, size_t *value_len) {
    (void)e;
    bytes(index ? "empty" : "trace", name, name_len);
    bytes(index ? "" : "abc", value, value_len);
    return fake_ok();
}
void felix_event_free(FelixEvent *event) { fake_free_handle(event); }

/* A subscription to one shard. */

struct FelixSubscription {
    fake_object o;
    char stream[64];
    uint32_t shard;
    uint64_t next, start, end;
    bool has_end, failed;
    atomic_bool reading;
    atomic_int reason;
    fake_tokens *tokens;
};

typedef struct {
    fake_job job;
    FelixSubscription *sub;
    FelixStartKind start;
    FelixSubscribeCallback callback;
    const FelixTokenReply *reply;
} subscribe_job;

static bool subscribe_step(fake_job *job) {
    subscribe_job *j = (subscribe_job *)job;
    FelixSubscription *s = j->sub;
    FelixStatus status;
    const char *message;
    char text[64];
    static const uint8_t trim[] = "trimmed-by";
    if (!fake_outcome(job, false, &status, &message)) return false;
    if (status == FELIX_STATUS_OK && is(s->stream, "renew") &&
        !fake_token(fake_client_tokens((FelixClient *)job->handle, true), &j->reply, &status, &message))
        return false;
    if (status == FELIX_STATUS_OK) {
        uint64_t tail = tail_of(s->stream, s->shard);
        s->start = s->next = start_of(s->stream, s->shard, j->start, s->next);
        if (s->next > tail) {
            status = FELIX_STATUS_CURSOR;
            snprintf(text, sizeof text, "offset %llu is past the end", (unsigned long long)s->next);
            message = text;
            fake_set_cursor(&(FelixCursorError){
                .reason = FELIX_CURSOR_IN_FUTURE, .requested = s->next, .available = tail,
                .has_trim_headers = true, .trim_headers = trim, .trim_headers_len = sizeof trim - 1});
        }
    }
    if (status != FELIX_STATUS_OK) {
        fake_tokens_drop(s->tokens);
        fake_release(s);
        s = NULL;
    }
    j->callback(job->user_data, status, message, s);
    return true;
}
FelixStatus felix_client_subscribe_range(const FelixClient *client, const char *tenant_id,
                                         const char *ns, const char *stream, uint32_t shard,
                                         FelixStartKind start_kind, uint64_t start_offset,
                                         uint64_t end, const FelixCancelToken *cancel,
                                         FelixSubscribeCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    fake_enter(client);
    FelixSubscription *s = fake_object_new(sizeof *s);
    snprintf(s->stream, sizeof s->stream, "%s", stream);
    s->shard = shard, s->next = start_offset, s->end = end, s->has_end = end != UINT64_MAX;
    s->tokens = fake_tokens_hold(client->shared);
    subscribe_job *j = fake_job_new(sizeof *j, subscribe_step, client, cancel, stream, user_data);
    j->sub = s, j->start = start_kind, j->callback = callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
FelixStatus felix_client_subscribe(const FelixClient *client, const char *tenant_id, const char *ns,
                                   const char *stream, uint32_t shard, FelixStartKind start_kind,
                                   uint64_t start_offset, const FelixCancelToken *cancel,
                                   FelixSubscribeCallback callback, void *user_data) {
    return felix_client_subscribe_range(client, tenant_id, ns, stream, shard, start_kind, start_offset,
                                        UINT64_MAX, cancel, callback, user_data);
}
void felix_subscription_free(FelixSubscription *subscription) {
    fake_free_handle(subscription);
    fake_tokens_drop(subscription->tokens);
}

typedef struct { fake_job job; FelixEventCallback callback; } next_job;

/* What a read ends with instead of an event. Like the library, a read that ends
   the subscription reports why once, and later reads say it is closed. */
static FelixStatus interrupted(FelixSubscription *s, const char **message) {
    int reason = atomic_load(&s->reason);
    if (reason != FELIX_CLOSE_OPEN) return FELIX_STATUS_CLOSED;
    if (is(s->stream, "deleted")) reason = FELIX_CLOSE_STREAM_DELETED;
    if (is(s->stream, "ended")) reason = FELIX_CLOSE_ENDED;
    if (s->has_end && s->next >= s->end) reason = FELIX_CLOSE_REACHED_END;
    if (reason != FELIX_CLOSE_OPEN) {
        atomic_store(&s->reason, reason);
        return FELIX_STATUS_CLOSED;
    }
    if (s->next == s->start || s->failed) return FELIX_STATUS_OK;
    FelixStatus status = FELIX_STATUS_OK;
    if (is(s->stream, "cut") || is(s->stream, "mem-cut")) {
        status = FELIX_STATUS_CONNECTION;
        *message = "connection lost";
    } else if (is(s->stream, "mem-drop")) {
        status = FELIX_STATUS_DROPPED;
        *message = "the subscription fell behind";
    } else if (is(s->stream, "lag")) {
        status = FELIX_STATUS_LAGGED;
        *message = "the subscription fell behind";
        fake_set_lag(s->next);
    }
    s->failed = status != FELIX_STATUS_OK;
    if (s->failed && !is(s->stream, "cut")) atomic_store(&s->reason, FELIX_CLOSE_FAILED);
    return status;
}
static bool next_step(fake_job *job) {
    FelixSubscription *s = (FelixSubscription *)job->handle;
    const char *message = NULL;
    FelixEvent *event = NULL;
    FelixStatus status = FELIX_STATUS_CANCELLED;
    if (!fake_cancelled(job)) {
        status = interrupted(s, &message);
        if (status == FELIX_STATUS_OK && !(event = take(s->stream, s->shard, &s->next))) return false;
    }
    atomic_store(&s->reading, false);
    ((next_job *)job)->callback(job->user_data, status, message, event);
    return true;
}
FelixStatus felix_subscription_next(const FelixSubscription *subscription, int64_t timeout_ms,
                                    const FelixCancelToken *cancel, FelixEventCallback callback,
                                    void *user_data) {
    if (timeout_ms >= 0) fake_die("the binding never bounds a read by time");
    fake_enter(subscription);
    FelixSubscription *s = (FelixSubscription *)subscription;
    FelixStatus status;
    if (atomic_exchange(&s->reading, true)) {
        status = fake_refuse("a read is already pending on this subscription");
    } else {
        next_job *j = fake_job_new(sizeof *j, next_step, s, cancel, s->stream, user_data);
        j->callback = callback;
        status = fake_start(j);
    }
    fake_leave(subscription);
    return status;
}

FelixStatus felix_subscription_start_offset(const FelixSubscription *s, uint64_t *out, bool *has) {
    fake_enter(s);
    *has = !in_memory(s->stream);
    *out = *has ? s->start : 0;
    fake_leave(s);
    return fake_ok();
}
FelixStatus felix_subscription_live_offset(const FelixSubscription *s, uint64_t *out, bool *has) {
    return felix_subscription_start_offset(s, out, has);
}
FelixStatus felix_subscription_moves(const FelixSubscription *s, uint64_t *out) {
    (void)s;
    *out = 1;
    return fake_ok();
}
FelixStatus felix_subscription_reconnects(const FelixSubscription *s, uint64_t *out) {
    (void)s;
    *out = 2;
    return fake_ok();
}
FelixStatus felix_subscription_queue_capacity(const FelixSubscription *s, uint32_t *out, bool *has) {
    (void)s;
    *out = 3, *has = true;
    return fake_ok();
}
FelixStatus felix_subscription_close_reason(const FelixSubscription *s, FelixCloseReason *out) {
    fake_enter(s);
    *out = atomic_load(&((FelixSubscription *)s)->reason);
    fake_leave(s);
    return fake_ok();
}

/* A subscription to every shard. */

#define MAX_SHARDS 3

struct FelixShardedSubscription {
    fake_object o;
    char stream[64];
    uint32_t turn, deleted;
    int trouble; /* 0 before shard 0 is lost or moves, 1 while lost, 2 after. */
    uint64_t next[MAX_SHARDS];
    atomic_bool reading;
};

typedef struct {
    fake_job job;
    FelixShardedSubscription *sub;
    FelixShardedSubscribeCallback callback;
} subscribe_all_job;

static bool subscribe_all_step(fake_job *job) {
    subscribe_all_job *j = (subscribe_all_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, false, &status, &message)) return false;
    if (status == FELIX_STATUS_OK && !strncmp(j->sub->stream, "wide-refused", 12) && j->sub->next[1] < 2) {
        status = FELIX_STATUS_CURSOR;
        message = "records were removed";
        fake_set_cursor(&(FelixCursorError){.reason = FELIX_CURSOR_TOO_OLD,
                                            .requested = j->sub->next[1], .available = 2});
        fake_set_shard(1);
    }
    if (status != FELIX_STATUS_OK) {
        fake_release(j->sub);
        j->sub = NULL;
    }
    j->callback(job->user_data, status, message, j->sub);
    return true;
}
FelixStatus felix_client_subscribe_sharded_from(const FelixClient *client, const char *tenant_id,
                                             const char *ns, const char *stream,
                                             const uint32_t *shards, const uint64_t *offsets,
                                             size_t count, FelixStartKind start, uint64_t start_offset,
                                             const FelixCancelToken *cancel,
                                             FelixShardedSubscribeCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    fake_enter(client);
    FelixShardedSubscription *s = fake_object_new(sizeof *s);
    snprintf(s->stream, sizeof s->stream, "%s", stream);
    for (uint32_t i = 0; i < fake_shards(stream); i++) s->next[i] = start_of(stream, i, start, start_offset);
    for (size_t i = 0; i < count; i++)
        if (shards[i] < MAX_SHARDS) s->next[shards[i]] = offsets[i];
    subscribe_all_job *j = fake_job_new(sizeof *j, subscribe_all_step, client, cancel, stream, user_data);
    j->sub = s, j->callback = callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
void felix_sharded_subscription_free(FelixShardedSubscription *subscription) {
    fake_free_handle(subscription);
}
FelixStatus felix_sharded_shards(const FelixShardedSubscription *s, uint32_t *out) {
    fake_enter(s);
    *out = fake_shards(s->stream);
    fake_leave(s);
    return fake_ok();
}

FelixStatus felix_sharded_resume_offsets(const FelixShardedSubscription *s, uint32_t *shards,
                                         uint64_t *offsets, size_t cap, size_t *count) {
    fake_enter(s);
    *count = in_memory(s->stream) ? 0 : fake_shards(s->stream);
    for (uint32_t i = 0; i < *count && i < cap; i++) shards[i] = i, offsets[i] = s->next[i];
    fake_leave(s);
    return fake_ok();
}

typedef struct { fake_job job; FelixShardItemCallback callback; } next_of_all_job;

/* Loses shard 0, for a stream that does. */
static const char *lose_shard(FelixShardedSubscription *s) {
    FelixShardLoss loss = {.status = FELIX_STATUS_CONNECTION};
    const char *message = "connection lost";
    if (is(s->stream, "trimmed")) {
        loss = (FelixShardLoss){.status = FELIX_STATUS_CURSOR, .missed = true, .has_range = true,
                                .first = s->next[0], .end = s->next[0] + 2};
        s->next[0] = loss.end;
        message = "records were removed";
        fake_set_cursor(&(FelixCursorError){.reason = FELIX_CURSOR_TOO_OLD,
                                            .requested = loss.first, .available = loss.end});
    } else if (is(s->stream, "no-access")) {
        loss.status = FELIX_STATUS_AUTH;
        message = "refused";
        fake_set_broker(&(FelixBrokerError){.code = "forbidden", .retry = FELIX_RETRY_FATAL});
    } else if (is(s->stream, "lag")) {
        loss.status = FELIX_STATUS_LAGGED;
        message = "fell behind";
        fake_set_lag(s->next[0]);
    } else if (in_memory(s->stream)) {
        loss.missed = true;
        if (is(s->stream, "mem-drop")) loss.status = FELIX_STATUS_DROPPED;
        /* The broker says to try again, which does not bring the records back. */
        else fake_set_broker(&(FelixBrokerError){.code = "draining", .retry = FELIX_RETRY_NOW});
    } else if (!is(s->stream, "cut")) {
        return NULL;
    }
    fake_set_loss(&loss);
    return message;
}

static bool next_of_all_step(fake_job *job) {
    FelixShardedSubscription *s = (FelixShardedSubscription *)job->handle;
    FelixStatus status = FELIX_STATUS_OK;
    FelixShardItemKind kind = FELIX_SHARD_NONE;
    FelixEvent *event = NULL;
    const char *message = NULL;
    uint32_t shards = fake_shards(s->stream), shard = 0;
    if (fake_cancelled(job)) {
        status = FELIX_STATUS_CANCELLED;
    } else if (is(s->stream, "ended") || (is(s->stream, "wide-deleted") && s->deleted == shards)) {
        status = FELIX_STATUS_CLOSED;
    } else if (s->turn > 0 && s->trouble == 0 && (is(s->stream, "moved") || is(s->stream, "mem-moved"))) {
        kind = FELIX_SHARD_MOVED;
        s->trouble = 2;
    } else if (s->turn > 0 && s->trouble == 0 && (message = lose_shard(s))) {
        kind = FELIX_SHARD_LOST;
        s->trouble = 1;
    } else if (s->trouble == 1) {
        kind = FELIX_SHARD_RECOVERED;
        s->trouble = 2;
    } else {
        for (uint32_t i = 0; i < shards && !event; i++) {
            shard = (s->turn + i) % shards;
            event = take(s->stream, shard, &s->next[shard]);
        }
        if (event) {
            kind = FELIX_SHARD_RECORD;
            s->turn++;
        } else if (is(s->stream, "wide-deleted")) {
            kind = FELIX_SHARD_STREAM_DELETED;
            shard = s->deleted++;
        } else {
            return false;
        }
    }
    atomic_store(&s->reading, false);
    ((next_of_all_job *)job)->callback(job->user_data, status,
                                       message, kind,
                                       shard, event);
    return true;
}
FelixStatus felix_sharded_next(const FelixShardedSubscription *subscription, int64_t timeout_ms,
                               const FelixCancelToken *cancel, FelixShardItemCallback callback,
                               void *user_data) {
    if (timeout_ms >= 0) fake_die("the binding never bounds a read by time");
    fake_enter(subscription);
    FelixShardedSubscription *s = (FelixShardedSubscription *)subscription;
    FelixStatus status;
    if (atomic_exchange(&s->reading, true)) {
        status = fake_refuse("a read is already pending on this subscription");
    } else {
        next_of_all_job *j = fake_job_new(sizeof *j, next_of_all_step, s, cancel, s->stream, user_data);
        j->callback = callback;
        status = fake_start(j);
    }
    fake_leave(subscription);
    return status;
}
