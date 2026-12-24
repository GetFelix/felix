//go:build felixfake

#include "fake.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static atomic_int live;

int felixfake_live(void) { return atomic_load(&live); }

void fake_die(const char *what) {
    fprintf(stderr, "felixfake: %s\n", what);
    abort();
}

static void nap(long micros) {
    struct timespec t = {.tv_sec = 0, .tv_nsec = micros * 1000};
    nanosleep(&t, NULL);
}

int64_t fake_now_us(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000000 + now.tv_nsec / 1000;
}

void *fake_alloc(size_t size) {
    void *p = calloc(1, size);
    if (!p) fake_die("out of memory");
    return p;
}
void *fake_copy(const void *data, size_t len) {
    void *p = fake_alloc(len + 1);
    if (len) memcpy(p, data, len);
    return p;
}

void *fake_object_new(size_t size) {
    fake_object *o = fake_alloc(size);
    atomic_store(&o->refs, 1);
    atomic_fetch_add(&live, 1);
    return o;
}
static fake_object *retain(const void *object) {
    fake_object *o = (fake_object *)object;
    if (o) atomic_fetch_add(&o->refs, 1);
    return o;
}
void fake_release(void *object) {
    fake_object *o = object;
    if (o && atomic_fetch_sub(&o->refs, 1) == 1) atomic_fetch_sub(&live, 1);
}
void fake_enter(const void *handle) {
    fake_object *o = (fake_object *)handle;
    if (atomic_load(&o->freed)) fake_die("a freed handle was used");
    atomic_fetch_add(&o->inside, 1);
    nap(5); /* Gives a racing free a chance to land in the middle. */
}
void fake_leave(const void *handle) {
    fake_object *o = (fake_object *)handle;
    if (atomic_load(&o->freed)) fake_die("a handle was freed during a call on it");
    atomic_fetch_sub(&o->inside, 1);
}
void fake_free_handle(void *handle) {
    fake_object *o = handle;
    if (!o) return;
    if (atomic_exchange(&o->freed, true)) fake_die("a handle was freed twice");
    if (atomic_load(&o->inside)) fake_die("a handle was freed during a call on it");
    atomic_store(&o->cancelled, true);
    fake_release(o);
}

static pthread_mutex_t state_mu = PTHREAD_MUTEX_INITIALIZER;
void fake_lock(void) { pthread_mutex_lock(&state_mu); }
void fake_unlock(void) { pthread_mutex_unlock(&state_mu); }

/* Errors, kept per thread as the library does. */
static _Thread_local char last_message[256];
static _Thread_local bool has_message, has_cursor, has_broker, has_lag, has_loss;
static _Thread_local bool write_cancelled, has_shard;
static _Thread_local uint32_t last_shard;
static _Thread_local FelixCursorError last_cursor;
static _Thread_local FelixBrokerError last_broker;
static _Thread_local uint64_t last_lag;
static _Thread_local FelixShardLoss last_loss;

FelixStatus fake_ok(void) {
    has_message = false;
    fake_clear();
    return FELIX_STATUS_OK;
}
FelixStatus fake_refuse(const char *message) {
    fake_clear();
    snprintf(last_message, sizeof last_message, "%s", message);
    has_message = true;
    return FELIX_STATUS_INVALID_ARGUMENT;
}
static _Thread_local const FelixBrokerError *last_records;
static _Thread_local size_t last_records_count;

void fake_clear(void) {
    has_cursor = has_broker = has_lag = has_loss = write_cancelled = has_shard = false;
    last_records = NULL, last_records_count = 0;
}
void fake_set_records(const FelixBrokerError *records, size_t count) {
    last_records = records, last_records_count = count;
}
void fake_set_lag(uint64_t resume_from) { last_lag = resume_from, has_lag = true; }
void fake_set_loss(const FelixShardLoss *loss) { last_loss = *loss, has_loss = true; }
void fake_set_broker(const FelixBrokerError *broker) { last_broker = *broker, has_broker = true; }
void fake_set_cursor(const FelixCursorError *cursor) { last_cursor = *cursor, has_cursor = true; }
void fake_set_shard(uint32_t shard) { last_shard = shard, has_shard = true; }
void fake_set_write_cancelled(void) { write_cancelled = true; }

static char version[32];
void felixfake_set_version(const char *given) { snprintf(version, sizeof version, "%s", given); }
const char *felix_version(void) { return version; }

const char *felix_last_error_message(void) { return has_message ? last_message : NULL; }
bool felix_last_cursor_error(FelixCursorError *out) {
    if (has_cursor) *out = last_cursor;
    return has_cursor;
}
bool felix_last_broker_error(FelixBrokerError *out) {
    if (has_broker) *out = last_broker;
    return has_broker;
}
bool felix_last_record_broker_error(size_t record, FelixBrokerError *out) {
    if (record >= last_records_count || !last_records[record].code) return false;
    *out = last_records[record];
    return true;
}
bool felix_last_lag_error(uint64_t *out) {
    if (has_lag) *out = last_lag;
    return has_lag;
}
bool felix_last_write_was_cancelled(void) { return write_cancelled; }
bool felix_last_error_shard(uint32_t *out) {
    if (has_shard) *out = last_shard;
    return has_shard;
}

bool felix_last_shard_loss(FelixShardLoss *out) {
    if (has_loss) *out = last_loss;
    return has_loss;
}

struct FelixCancelToken { fake_object o; };

FelixCancelToken *felix_cancel_token_new(void) { return fake_object_new(sizeof(FelixCancelToken)); }
void felix_cancel_token_cancel(const FelixCancelToken *token) {
    fake_enter(token);
    atomic_store(&((FelixCancelToken *)token)->o.cancelled, true);
    fake_leave(token);
}
/* Freeing a token does not cancel the calls that hold it. */
void felix_cancel_token_free(FelixCancelToken *token) {
    if (!token) return;
    if (atomic_exchange(&token->o.freed, true)) fake_die("a token was freed twice");
    if (atomic_load(&token->o.inside)) fake_die("a token was freed during a cancel");
    fake_release(token);
}

/* The library's two threads, and the calls they share. They stop when nothing
   is left that could need them, as the library's do. */
static pthread_mutex_t jobs_mu = PTHREAD_MUTEX_INITIALIZER;
static fake_job *first_job, **last_job = &first_job;
static int threads;

static void push(fake_job *j) { /* With jobs_mu held. */
    j->next = NULL;
    *last_job = j;
    last_job = &j->next;
}
static void *work(void *unused) {
    (void)unused;
    for (;;) {
        pthread_mutex_lock(&jobs_mu);
        fake_job *j = first_job;
        if (j) {
            if (!(first_job = j->next)) last_job = &first_job;
        } else if (!atomic_load(&live)) {
            threads--;
            pthread_mutex_unlock(&jobs_mu);
            return NULL;
        }
        pthread_mutex_unlock(&jobs_mu);
        if (j && j->step(j)) {
            fake_clear();
            fake_release(j->handle);
            fake_release(j->token);
            free(j);
            atomic_fetch_sub(&live, 1);
            continue;
        }
        if (j) {
            pthread_mutex_lock(&jobs_mu);
            push(j);
            pthread_mutex_unlock(&jobs_mu);
        }
        nap(20);
    }
}

void *fake_job_new(size_t size, bool (*step)(fake_job *), const void *handle,
                   const FelixCancelToken *cancel, const char *name, void *user_data) {
    fake_job *j = fake_alloc(size);
    j->step = step;
    j->handle = retain(handle);
    j->token = retain(cancel);
    j->user_data = user_data;
    snprintf(j->name, sizeof j->name, "%s", name);
    return j;
}
FelixStatus fake_start(void *job) {
    atomic_fetch_add(&live, 1);
    pthread_mutex_lock(&jobs_mu);
    push(job);
    for (; threads < 2; threads++) {
        pthread_t thread;
        if (pthread_create(&thread, NULL, work, NULL)) fake_die("no thread");
        pthread_detach(thread);
    }
    pthread_mutex_unlock(&jobs_mu);
    return fake_ok();
}
bool fake_cancelled(const fake_job *j) {
    return (j->handle && atomic_load(&j->handle->cancelled)) ||
           (j->token && atomic_load(&j->token->cancelled));
}

/* Names that fail, whatever the call. */
bool fake_outcome(const fake_job *j, bool write, FelixStatus *status, const char **message) {
    static const struct {
        const char *name;
        FelixStatus status;
        const char *message;
        FelixBrokerError broker; /* When it has a code. */
    } failures[] = {
        {.name = "missing", .status = FELIX_STATUS_NOT_FOUND, .message = "no such stream",
         .broker = {.code = "not_found", .retry = FELIX_RETRY_FATAL}},
        {.name = "down", .status = FELIX_STATUS_CONNECTION, .message = "no broker answered"},
        {.name = "ack-lost", .status = FELIX_STATUS_OUTCOME_UNKNOWN,
         .message = "the connection was lost before the acknowledgement"},
        {.name = "busy", .status = FELIX_STATUS_OVERLOADED, .message = "slow down",
         .broker = {.code = "overloaded", .retry = FELIX_RETRY_AFTER, .has_retry_after = true,
                    .retry_after_ms = 250, .reason = "tenant_rate"}},
        {.name = "too-big", .status = FELIX_STATUS_ERROR, .message = "the record is too big",
         .broker = {.code = "limit_exceeded", .retry = FELIX_RETRY_FATAL, .has_limit = true,
                    .limit_bytes = 1024}},
        /* A status that reads as "try now", from a broker that says not to. */
        {.name = "gone", .status = FELIX_STATUS_SHARD_UNAVAILABLE, .message = "no replica is left",
         .broker = {.code = "shard_unavailable", .retry = FELIX_RETRY_FATAL}},
    };
    *status = FELIX_STATUS_OK;
    *message = NULL;
    if (!strcmp(j->name, "hang")) {
        if (!fake_cancelled(j)) return false;
        *status = write ? FELIX_STATUS_OUTCOME_UNKNOWN : FELIX_STATUS_CANCELLED;
        if (write) {
            *message = "it may have been sent";
            fake_set_write_cancelled();
        }
        return true;
    }
    if (fake_cancelled(j)) {
        *status = FELIX_STATUS_CANCELLED;
        return true;
    }
    for (size_t i = 0; i < sizeof failures / sizeof *failures; i++) {
        if (strcmp(j->name, failures[i].name)) continue;
        *status = failures[i].status;
        *message = failures[i].message;
        if (failures[i].broker.code) last_broker = failures[i].broker, has_broker = true;
    }
    return true;
}
