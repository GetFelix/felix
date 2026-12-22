//go:build felixfake

#include "fake.h"

#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "felix.h"

/* Streams by name:
     echo      stores what is published and delivers it from the start offset
     hang      accepts a publish or subscribe and answers only when cancelled
     missing   fails with FELIX_STATUS_NOT_FOUND
     refused   refuses the call itself
     deleted   a subscription to it ends at once
   Addresses: "down" fails to connect and "hang" waits to be cancelled. */

static atomic_int live;

int felixfake_live(void) { return atomic_load(&live); }

static void die(const char *what) {
    fprintf(stderr, "felixfake: %s\n", what);
    abort();
}

static void nap(long micros) {
    struct timespec t = {.tv_sec = 0, .tv_nsec = micros * 1000};
    nanosleep(&t, NULL);
}

static void *make(size_t size) {
    void *p = calloc(1, size);
    if (!p) die("out of memory");
    return p;
}

/* Objects are reference counted and their memory is never returned, so that a
   use after free is caught here rather than being undefined. */
typedef struct {
    atomic_int refs, inside;
    atomic_bool freed, cancelled;
} object;

static object *object_init(object *o) {
    atomic_store(&o->refs, 1);
    atomic_fetch_add(&live, 1);
    return o;
}
static object *retain(object *o) {
    if (o) atomic_fetch_add(&o->refs, 1);
    return o;
}
static void release(object *o) {
    if (o && atomic_fetch_sub(&o->refs, 1) == 1) atomic_fetch_sub(&live, 1);
}
/* Every entry point brackets its use of a handle, with a pause that gives a
   racing free a chance to land in the middle. */
static void enter(const void *handle) {
    object *o = (object *)handle;
    if (atomic_load(&o->freed)) die("a freed handle was used");
    atomic_fetch_add(&o->inside, 1);
    nap(5);
}
static void leave(const void *handle) {
    object *o = (object *)handle;
    if (atomic_load(&o->freed)) die("a handle was freed during a call on it");
    atomic_fetch_sub(&o->inside, 1);
}
static void free_handle(void *handle) {
    object *o = handle;
    if (!o) return;
    if (atomic_exchange(&o->freed, true)) die("a handle was freed twice");
    if (atomic_load(&o->inside)) die("a handle was freed during a call on it");
    atomic_store(&o->cancelled, true);
    release(o);
}

struct FelixCancelToken { object o; };
struct FelixClient { object o; };
struct FelixSubscription {
    object o;
    uint64_t next, start, end;
    bool has_end, deleted;
    atomic_bool reading;
    atomic_int reason;
};
struct FelixEvent {
    object o;
    uint64_t offset;
    uint8_t *data;
    size_t len;
};

static _Thread_local char last_error[256];
static _Thread_local bool has_error, has_cursor;
static _Thread_local FelixCursorError last_cursor;

static FelixStatus ok(void) {
    has_error = false;
    return FELIX_STATUS_OK;
}
static FelixStatus refuse(const char *message) {
    snprintf(last_error, sizeof last_error, "%s", message);
    has_error = true;
    return FELIX_STATUS_INVALID_ARGUMENT;
}
const char *felix_last_error_message(void) { return has_error ? last_error : NULL; }
bool felix_last_cursor_error(FelixCursorError *out) {
    if (has_cursor) *out = last_cursor;
    return has_cursor;
}

FelixCancelToken *felix_cancel_token_new(void) {
    FelixCancelToken *t = make(sizeof *t);
    object_init(&t->o);
    return t;
}
void felix_cancel_token_cancel(const FelixCancelToken *token) {
    enter(token);
    atomic_store(&((FelixCancelToken *)token)->o.cancelled, true);
    leave(token);
}
/* Freeing a token does not cancel the calls that hold it. */
void felix_cancel_token_free(FelixCancelToken *token) {
    if (!token) return;
    if (atomic_exchange(&token->o.freed, true)) die("a token was freed twice");
    if (atomic_load(&token->o.inside)) die("a token was freed during a cancel");
    release(&token->o);
}

/* The log every stream shares. */
#define LOG_MAX 65536
static pthread_mutex_t log_mu = PTHREAD_MUTEX_INITIALIZER;
static struct { uint8_t *data; size_t len; } records[LOG_MAX];
static uint64_t log_len;

typedef enum { CONNECT, PUBLISH, BATCH, SUBSCRIBE, NEXT } kind;
typedef struct {
    kind kind;
    void *user_data;
    object *handle, *token;
    char name[64];
    uint8_t *data;
    size_t len, *lens, count;
    FelixSubscription *sub;
    FelixConnectCallback on_connect;
    FelixPublishCallback on_publish;
    FelixBatchCallback on_batch;
    FelixSubscribeCallback on_subscribe;
    FelixEventCallback on_event;
} job;

static bool cancelled(const job *j) {
    return (j->handle && atomic_load(&j->handle->cancelled)) ||
           (j->token && atomic_load(&j->token->cancelled));
}
static uint64_t append(const uint8_t *data, size_t len) {
    if (log_len == LOG_MAX) die("the log is full");
    records[log_len].data = make(len + 1);
    if (len) memcpy(records[log_len].data, data, len);
    records[log_len].len = len;
    return log_len++;
}

/* Has the outcome of a call by the name it was made on, or OK. */
static FelixStatus outcome(const job *j, FelixStatus when_cancelled, const char **message) {
    if (cancelled(j)) return FELIX_STATUS_CANCELLED;
    if (!strcmp(j->name, "hang")) {
        while (!cancelled(j)) nap(200);
        if (when_cancelled != FELIX_STATUS_CANCELLED) *message = "it may have been sent";
        return when_cancelled;
    }
    if (!strcmp(j->name, "missing")) {
        *message = "no such stream";
        return FELIX_STATUS_NOT_FOUND;
    }
    if (!strcmp(j->name, "down")) {
        *message = "no broker answered";
        return FELIX_STATUS_CONNECTION;
    }
    return FELIX_STATUS_OK;
}

static void run_publish(job *j) {
    const char *message = NULL;
    FelixStatus status = outcome(j, FELIX_STATUS_OUTCOME_UNKNOWN, &message);
    FelixRecordResult *results = make(sizeof *results * (j->count + 1));
    size_t at = 0;
    if (status == FELIX_STATUS_OK) {
        pthread_mutex_lock(&log_mu);
        for (size_t i = 0; i < j->count; at += j->lens[i++])
            results[i] = (FelixRecordResult){.has_offset = true, .offset = append(j->data + at, j->lens[i])};
        pthread_mutex_unlock(&log_mu);
    }
    if (j->kind == PUBLISH)
        j->on_publish(j->user_data, status, message, results[0].has_offset, results[0].offset);
    else if (status == FELIX_STATUS_OK)
        j->on_batch(j->user_data, status, message, results, j->count);
    else
        j->on_batch(j->user_data, status, message, NULL, 0);
    memset(results, 0xAA, sizeof *results * (j->count + 1));
    free(results);
}

static void run_subscribe(job *j) {
    const char *message = NULL;
    FelixStatus status = outcome(j, FELIX_STATUS_CANCELLED, &message);
    char text[64];
    static const uint8_t trim[] = "trimmed-by";
    if (status == FELIX_STATUS_OK) {
        pthread_mutex_lock(&log_mu);
        uint64_t tail = log_len;
        pthread_mutex_unlock(&log_mu);
        if (j->sub->next == UINT64_MAX) j->sub->next = tail;
        if (j->sub->next > tail) {
            status = FELIX_STATUS_CURSOR;
            snprintf(text, sizeof text, "offset %llu is past the end", (unsigned long long)j->sub->next);
            message = text;
            has_cursor = true;
            last_cursor = (FelixCursorError){.reason = FELIX_CURSOR_IN_FUTURE, .requested = j->sub->next,
                                             .available = tail, .has_trim_headers = true,
                                             .trim_headers = trim, .trim_headers_len = sizeof trim - 1};
        }
        j->sub->start = j->sub->next;
    }
    if (status != FELIX_STATUS_OK) {
        atomic_store(&j->sub->o.freed, true);
        release(&j->sub->o);
        j->sub = NULL;
    }
    j->on_subscribe(j->user_data, status, message, j->sub);
    has_cursor = false;
}

static void run_next(job *j) {
    FelixSubscription *s = j->sub;
    FelixStatus status = FELIX_STATUS_CANCELLED;
    FelixEvent *event = NULL;
    while (!cancelled(j)) {
        if (s->deleted || (s->has_end && s->next >= s->end)) {
            atomic_store(&s->reason, s->deleted ? FELIX_CLOSE_STREAM_DELETED : FELIX_CLOSE_REACHED_END);
            status = FELIX_STATUS_CLOSED;
            break;
        }
        pthread_mutex_lock(&log_mu);
        if (s->next < log_len) {
            event = make(sizeof *event);
            object_init(&event->o);
            event->offset = s->next;
            event->data = records[s->next].data;
            event->len = records[s->next].len;
            s->next++;
            status = FELIX_STATUS_OK;
        }
        pthread_mutex_unlock(&log_mu);
        if (event) break;
        nap(100);
    }
    atomic_store(&s->reading, false);
    j->on_event(j->user_data, status, NULL, event);
}

static void *run(void *arg) {
    job *j = arg;
    const char *message = NULL;
    FelixClient *client = NULL;
    switch (j->kind) {
    case CONNECT: {
        FelixStatus status = outcome(j, FELIX_STATUS_CANCELLED, &message);
        if (status == FELIX_STATUS_OK) object_init(&(client = make(sizeof *client))->o);
        j->on_connect(j->user_data, status, message, client);
        break;
    }
    case PUBLISH:
    case BATCH: run_publish(j); break;
    case SUBSCRIBE: run_subscribe(j); break;
    case NEXT: run_next(j); break;
    }
    release(j->handle);
    release(j->token);
    free(j->data);
    free(j->lens);
    free(j);
    atomic_fetch_sub(&live, 1);
    return NULL;
}

static FelixStatus start(job j) {
    job *copy = make(sizeof *copy);
    *copy = j;
    atomic_fetch_add(&live, 1);
    pthread_t thread;
    if (pthread_create(&thread, NULL, run, copy)) die("no thread");
    pthread_detach(thread);
    return ok();
}

FelixStatus felix_client_connect_with(const char *addrs, const char *tenant_id, const char *token,
                                      const char *server_name, const char *ca_file,
                                      const FelixConnectOptions *options,
                                      const FelixCancelToken *cancel, FelixConnectCallback callback,
                                      void *user_data) {
    (void)server_name;
    (void)ca_file;
    if (!addrs || !tenant_id || !token) return refuse("an argument is null");
    if (options->size != sizeof *options) return refuse("options.size is wrong");
    job j = {.kind = CONNECT, .user_data = user_data, .on_connect = callback,
             .token = retain((object *)cancel)};
    snprintf(j.name, sizeof j.name, "%s", addrs);
    return start(j);
}
void felix_client_free(FelixClient *client) { free_handle(client); }

static FelixStatus publish(kind kind, const FelixClient *client, const char *stream,
                           const uint8_t *data, const size_t *lens, size_t count,
                           const FelixCancelToken *cancel, FelixPublishCallback one,
                           FelixBatchCallback many, void *user_data) {
    enter(client);
    FelixStatus status;
    if (!strcmp(stream, "refused")) {
        status = refuse("the fake refuses this stream");
    } else {
        job j = {.kind = kind, .user_data = user_data, .count = count, .on_publish = one,
                 .on_batch = many, .handle = retain((object *)client),
                 .token = retain((object *)cancel)};
        snprintf(j.name, sizeof j.name, "%s", stream);
        j.lens = make(sizeof *lens * (count + 1));
        if (count) memcpy(j.lens, lens, sizeof *lens * count);
        for (size_t i = 0; i < count; i++) j.len += lens[i];
        j.data = make(j.len + 1);
        if (j.len) memcpy(j.data, data, j.len);
        status = start(j);
    }
    leave(client);
    return status;
}

FelixStatus felix_client_publish(const FelixClient *client, const char *tenant_id, const char *ns,
                                 const char *stream, const uint8_t *payload, size_t payload_len,
                                 const uint8_t *key, size_t key_len, FelixAckMode ack,
                                 FelixDelivery delivery, const FelixCancelToken *cancel,
                                 FelixPublishCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)key, (void)key_len, (void)ack, (void)delivery;
    return publish(PUBLISH, client, stream, payload, &payload_len, 1, cancel, callback, NULL, user_data);
}
FelixStatus felix_client_publish_batch(const FelixClient *client, const char *tenant_id,
                                       const char *ns, const char *stream, const uint8_t *data,
                                       const size_t *lens, size_t count, const uint8_t *key,
                                       size_t key_len, FelixAckMode ack,
                                       const FelixCancelToken *cancel, FelixBatchCallback callback,
                                       void *user_data) {
    (void)tenant_id, (void)ns, (void)key, (void)key_len, (void)ack;
    return publish(BATCH, client, stream, data, lens, count, cancel, NULL, callback, user_data);
}
FelixStatus felix_client_publish_on_shard(const FelixClient *client, const char *tenant_id,
                                          const char *ns, const char *stream, uint32_t shard,
                                          const uint8_t *data, const size_t *lens, size_t count,
                                          FelixAckMode ack, const FelixCancelToken *cancel,
                                          FelixBatchCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)ack;
    if (shard > 0) stream = "missing";
    return publish(BATCH, client, stream, data, lens, count, cancel, NULL, callback, user_data);
}

FelixStatus felix_client_subscribe_range(const FelixClient *client, const char *tenant_id,
                                         const char *ns, const char *stream, uint32_t shard,
                                         FelixStartKind start_kind, uint64_t start_offset,
                                         uint64_t end, const FelixCancelToken *cancel,
                                         FelixSubscribeCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)shard;
    enter(client);
    FelixSubscription *s = make(sizeof *s);
    object_init(&s->o);
    s->next = start_kind == FELIX_START_LATEST ? UINT64_MAX
              : start_kind == FELIX_START_EARLIEST ? 0 : start_offset;
    s->end = end;
    s->has_end = end != UINT64_MAX;
    s->deleted = !strcmp(stream, "deleted");
    job j = {.kind = SUBSCRIBE, .user_data = user_data, .sub = s, .on_subscribe = callback,
             .handle = retain((object *)client), .token = retain((object *)cancel)};
    snprintf(j.name, sizeof j.name, "%s", stream);
    FelixStatus status = start(j);
    leave(client);
    return status;
}
FelixStatus felix_client_subscribe(const FelixClient *client, const char *tenant_id, const char *ns,
                                   const char *stream, uint32_t shard, FelixStartKind start_kind,
                                   uint64_t start_offset, const FelixCancelToken *cancel,
                                   FelixSubscribeCallback callback, void *user_data) {
    return felix_client_subscribe_range(client, tenant_id, ns, stream, shard, start_kind, start_offset,
                                        UINT64_MAX, cancel, callback, user_data);
}
void felix_subscription_free(FelixSubscription *subscription) { free_handle(subscription); }

FelixStatus felix_subscription_next(const FelixSubscription *subscription, int64_t timeout_ms,
                                    const FelixCancelToken *cancel, FelixEventCallback callback,
                                    void *user_data) {
    if (timeout_ms >= 0) die("the binding never bounds a read by time");
    enter(subscription);
    FelixSubscription *s = (FelixSubscription *)subscription;
    FelixStatus status;
    if (atomic_exchange(&s->reading, true)) {
        status = refuse("a read is already pending on this subscription");
    } else {
        status = start((job){.kind = NEXT, .user_data = user_data, .sub = s, .on_event = callback,
                             .handle = retain(&s->o), .token = retain((object *)cancel)});
    }
    leave(subscription);
    return status;
}

/* Subscription getters. */
FelixStatus felix_subscription_start_offset(const FelixSubscription *s, uint64_t *out, bool *has) {
    enter(s);
    *out = s->start, *has = true;
    leave(s);
    return ok();
}
FelixStatus felix_subscription_live_offset(const FelixSubscription *s, uint64_t *out, bool *has) {
    return felix_subscription_start_offset(s, out, has);
}
FelixStatus felix_subscription_moves(const FelixSubscription *s, uint64_t *out) {
    (void)s;
    *out = 1;
    return ok();
}
FelixStatus felix_subscription_reconnects(const FelixSubscription *s, uint64_t *out) {
    (void)s;
    *out = 2;
    return ok();
}
FelixStatus felix_subscription_queue_capacity(const FelixSubscription *s, uint32_t *out, bool *has) {
    (void)s;
    *out = 3, *has = true;
    return ok();
}
FelixStatus felix_subscription_close_reason(const FelixSubscription *s, FelixCloseReason *out) {
    enter(s);
    *out = atomic_load(&((FelixSubscription *)s)->reason);
    leave(s);
    return ok();
}

/* Every event has the same key, publisher, headers and time. */
static void bytes(const char *text, const uint8_t **out, size_t *len) {
    *len = strlen(text);
    *out = *len ? (const uint8_t *)text : NULL;
}
FelixStatus felix_event_payload(const FelixEvent *e, const uint8_t **out, size_t *len) {
    enter(e);
    *out = e->len ? e->data : NULL, *len = e->len;
    leave(e);
    return ok();
}
FelixStatus felix_event_offset(const FelixEvent *e, uint64_t *out, bool *has) {
    *out = e->offset, *has = true;
    return ok();
}
FelixStatus felix_event_skipped_before(const FelixEvent *e, uint64_t *out) {
    (void)e;
    *out = 4;
    return ok();
}
FelixStatus felix_event_skip_reason(const FelixEvent *e, FelixSkipReason *out) {
    (void)e;
    *out = FELIX_SKIP_LOST_IN_REFORM;
    return ok();
}
FelixStatus felix_event_publisher(const FelixEvent *e, const uint8_t **out, size_t *len) {
    (void)e;
    bytes("alice", out, len);
    return ok();
}
FelixStatus felix_event_timestamp(const FelixEvent *e, uint64_t *out, bool *has) {
    (void)e;
    *out = 1700000000000001, *has = true;
    return ok();
}
FelixStatus felix_event_key(const FelixEvent *e, const uint8_t **out, size_t *len) {
    (void)e;
    bytes("order-17", out, len);
    return ok();
}
FelixStatus felix_event_header_count(const FelixEvent *e, size_t *out) {
    (void)e;
    *out = 2;
    return ok();
}
FelixStatus felix_event_header(const FelixEvent *e, size_t index, const uint8_t **name,
                               size_t *name_len, const uint8_t **value, size_t *value_len) {
    (void)e;
    bytes(index ? "empty" : "trace", name, name_len);
    bytes(index ? "" : "abc", value, value_len);
    return ok();
}
void felix_event_free(FelixEvent *event) { free_handle(event); }
