//go:build felixfake

#include "fake_log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Values under keys, for caches, counters and the state of commits. A map's
   history is kept per shard, so that a watch can read it from any offset. */

typedef struct {
    char key[64];
    bool has_value;
    fake_record value;
    int64_t number;
    uint64_t offset, expires;
} entry;
typedef struct {
    char name[64];
    uint32_t shard;
    entry *entries; /* Every change, oldest first. */
    uint64_t len, cap;
} map;

static map maps[512];

static map *map_of(const char *name, uint32_t shard) {
    for (size_t i = 0; i < sizeof maps / sizeof *maps; i++) {
        if (!maps[i].name[0]) {
            snprintf(maps[i].name, sizeof maps[i].name, "%s", name);
            maps[i].shard = shard;
        }
        if (!strcmp(maps[i].name, name) && maps[i].shard == shard) return &maps[i];
    }
    fake_die("too many caches");
    return NULL;
}
/* The newest change to a key. Deleting is a change too. */
static entry *newest(map *m, const char *key) {
    for (uint64_t i = m->len; i-- > 0;)
        if (!strcmp(m->entries[i].key, key)) return &m->entries[i];
    return NULL;
}
static entry *lookup(map *m, const char *key) {
    entry *e = newest(m, key);
    return e && e->has_value ? e : NULL;
}
static entry *change(map *m, const char *key, const uint8_t *value, size_t len) {
    if (m->len == m->cap) {
        m->cap = m->cap ? m->cap * 2 : 16;
        m->entries = realloc(m->entries, m->cap * sizeof *m->entries);
        if (!m->entries) fake_die("out of memory");
    }
    entry *e = &m->entries[m->len];
    *e = (entry){.offset = m->len, .value = {fake_copy(value, len), len}};
    snprintf(e->key, sizeof e->key, "%s", key);
    m->len++;
    return e;
}
static uint32_t shard_of(const char *name, const char *key) {
    return fake_shard_of(name, (const uint8_t *)key, strlen(key));
}

typedef enum { GET, GET_VERSIONED, DELETE, PUT, PUT_IF, PUT_LEASE, DELETE_IF, ADD, COUNT } cache_call;
typedef struct {
    fake_job job;
    cache_call call;
    char key[64];
    fake_record value;
    uint64_t ttl, version;
    FelixCacheCondition condition;
    int64_t delta;
    void (*callback)(void);
} cache_job;

#define CALL(type, ...) ((type)j->callback)(job->user_data, status, message, __VA_ARGS__)

static bool cache_step(fake_job *job) {
    cache_job *j = (cache_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, j->call > GET_VERSIONED && j->call != COUNT, &status, &message)) return false;
    bool worked = status == FELIX_STATUS_OK;
    fake_lock();
    map *m = map_of(job->name, shard_of(job->name, j->key));
    entry *e = worked ? lookup(m, j->key) : NULL;
    entry before = e ? *e : (entry){0};
    bool applied = worked;
    if (j->call == PUT_IF || j->call == PUT_LEASE) applied = worked && (j->condition == FELIX_IF_ABSENT ? !e : e && e->offset == j->version);
    if (j->call == DELETE_IF) applied = worked && e && e->offset == j->version;
    if (j->call == DELETE) applied = e != NULL;
    if (applied && j->call != GET && j->call != GET_VERSIONED && j->call != COUNT) {
        e = change(m, j->key, j->value.data, j->value.len);
        e->has_value = j->call != DELETE && j->call != DELETE_IF;
        e->number = before.number + j->delta;
        e->expires = j->ttl ? 1700000000000 + j->ttl : 0;
    }
    entry after = e ? *e : (entry){0};
    fake_unlock();
    const uint8_t *value = before.value.len ? before.value.data : NULL;
    switch (j->call) {
    case GET: case DELETE:
        CALL(FelixValueCallback, before.has_value, value, before.value.len);
        break;
    case GET_VERSIONED:
        CALL(FelixVersionedCallback, before.has_value, value, before.value.len, before.offset);
        break;
    case PUT:
        ((FelixDoneCallback)j->callback)(job->user_data, status, message);
        break;
    case PUT_IF: case DELETE_IF:
        CALL(FelixConditionCallback, applied, after.has_value, after.offset);
        break;
    case PUT_LEASE: {
        bool minted = applied && strcmp(j->key, "no-lease");
        CALL(FelixLeaseCallback, applied, after.has_value, after.offset, minted ? "lease-token" : NULL,
             minted ? 1700000060 : 0, applied && !minted ? "no template names this key" : NULL);
        break;
    }
    case ADD: case COUNT:
        CALL(FelixCounterCallback, after.has_value, after.number);
        break;
    }
    free(j->value.data);
    return true;
}
static FelixStatus start_cache(cache_job job, const FelixClient *client, const char *cache,
                               const char *key, const FelixCancelToken *cancel, void *callback,
                               void *user_data) {
    fake_enter(client);
    cache_job *j = fake_job_new(sizeof *j, cache_step, client, cancel, cache, user_data);
    job.job = j->job;
    *j = job;
    snprintf(j->key, sizeof j->key, "%s", key);
    j->value.data = fake_copy(job.value.data, job.value.len);
    j->callback = (void (*)(void))callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
#define ON const FelixClient *client, const char *tenant_id, const char *ns, const char *cache, const char *key
#define THEN(type) const FelixCancelToken *cancel, type callback, void *user_data
#define CACHE_CALL(...)                                                                        \
    (void)tenant_id, (void)ns;                                                                 \
    return start_cache((cache_job){__VA_ARGS__}, client, cache, key, cancel, (void *)callback, \
                       user_data)
#define VALUE .value = {(uint8_t *)value, len}

FelixStatus felix_client_cache_get(ON, THEN(FelixValueCallback)) { CACHE_CALL(.call = GET); }
FelixStatus felix_client_cache_get_versioned(ON, THEN(FelixVersionedCallback)) {
    CACHE_CALL(.call = GET_VERSIONED);
}
FelixStatus felix_client_cache_delete(ON, THEN(FelixValueCallback)) { CACHE_CALL(.call = DELETE); }
FelixStatus felix_client_cache_put(ON, const uint8_t *value, size_t len, uint64_t ttl_ms,
                                   THEN(FelixDoneCallback)) {
    CACHE_CALL(.call = PUT, VALUE, .ttl = ttl_ms);
}
FelixStatus felix_client_cache_put_if(ON, const uint8_t *value, size_t len, uint64_t ttl_ms,
                                      FelixCacheCondition kind, uint64_t version,
                                      THEN(FelixConditionCallback)) {
    CACHE_CALL(.call = PUT_IF, VALUE, .ttl = ttl_ms, .condition = kind, .version = version);
}
/* The broker makes no token for the key "no-lease". */
FelixStatus felix_client_cache_put_if_lease(ON, const uint8_t *value, size_t len, uint64_t ttl_ms,
                                            FelixCacheCondition kind, uint64_t version,
                                            THEN(FelixLeaseCallback)) {
    CACHE_CALL(.call = PUT_LEASE, VALUE, .ttl = ttl_ms, .condition = kind, .version = version);
}
FelixStatus felix_client_cache_delete_if(ON, uint64_t version, THEN(FelixConditionCallback)) {
    CACHE_CALL(.call = DELETE_IF, .version = version);
}
FelixStatus felix_client_counter_add(ON, int64_t delta, THEN(FelixCounterCallback)) {
    CACHE_CALL(.call = ADD, .delta = delta);
}
FelixStatus felix_client_counter_get(ON, THEN(FelixCounterCallback)) { CACHE_CALL(.call = COUNT); }

/* Watches. On the caches "lag" and "wide-lag" a watch falls behind after its
   first change, and "cut" and "wide-cut" cannot be followed to another broker. */

#define MAX_SHARDS 3

struct FelixCacheWatch {
    fake_object o;
    char cache[64], filter[64];
    bool sharded, prefix, retained, told_complete, ended;
    uint32_t from, to, delivered;
    uint64_t next[MAX_SHARDS], live[MAX_SHARDS], count;
    atomic_bool reading;
};

typedef struct {
    fake_job job;
    FelixCacheWatch *watch;
    FelixCacheWatchCallback callback;
} watch_job;

static bool matches(const FelixCacheWatch *w, const char *key) {
    return w->prefix ? !strncmp(key, w->filter, strlen(w->filter)) : !strcmp(key, w->filter);
}
static bool watch_step(fake_job *job) {
    watch_job *j = (watch_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, false, &status, &message)) return false;
    if (status != FELIX_STATUS_OK) {
        fake_release(j->watch);
        j->watch = NULL;
    }
    j->callback(job->user_data, status, message, j->watch);
    return true;
}
static FelixStatus start_watch(FelixCacheWatch watch, const FelixClient *client, const char *cache,
                               const char *filter, const uint64_t *offsets, const uint32_t *shards,
                               size_t count, const FelixCancelToken *cancel,
                               FelixCacheWatchCallback callback, void *user_data) {
    if (watch.retained && count) return fake_refuse("retained cannot be combined with an offset");
    fake_enter(client);
    FelixCacheWatch *w = fake_object_new(sizeof *w);
    w->sharded = watch.sharded, w->prefix = watch.prefix, w->retained = watch.retained;
    w->from = watch.from, w->to = watch.to;
    snprintf(w->cache, sizeof w->cache, "%s", cache);
    snprintf(w->filter, sizeof w->filter, "%s", filter);
    fake_lock();
    for (uint32_t s = w->from; s < w->to; s++) {
        map *m = map_of(cache, s);
        w->live[s] = m->len;
        w->next[s] = w->retained ? 0 : m->len;
        for (uint64_t i = 0; i < m->len; i++)
            if (w->retained && matches(w, m->entries[i].key) && lookup(m, m->entries[i].key) == &m->entries[i])
                w->count++;
    }
    fake_unlock();
    for (size_t i = 0; i < count; i++) w->next[shards ? shards[i] : w->from] = offsets[i];
    watch_job *j = fake_job_new(sizeof *j, watch_step, client, cancel, cache, user_data);
    j->watch = w, j->callback = callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
FelixStatus felix_client_watch_cache(const FelixClient *client, const char *tenant_id, const char *ns,
                                     const char *cache, FelixWatchFilter kind, const char *filter,
                                     bool retained, bool has_from_offset, uint64_t from_offset,
                                     THEN(FelixCacheWatchCallback)) {
    (void)tenant_id, (void)ns;
    uint32_t shard = shard_of(cache, filter);
    return start_watch((FelixCacheWatch){.prefix = kind == FELIX_WATCH_PREFIX, .retained = retained,
                                         .from = shard, .to = shard + 1},
                       client, cache, filter, &from_offset, NULL, has_from_offset, cancel, callback,
                       user_data);
}
FelixStatus felix_client_watch_cache_sharded(const FelixClient *client, const char *tenant_id,
                                             const char *ns, const char *cache, const char *prefix,
                                             bool retained, const uint32_t *shards,
                                             const uint64_t *offsets, size_t count,
                                             THEN(FelixCacheWatchCallback)) {
    (void)tenant_id, (void)ns;
    return start_watch((FelixCacheWatch){.sharded = true, .prefix = true, .retained = retained,
                                         .to = fake_shards(cache)},
                       client, cache, prefix, offsets, shards, count, cancel, callback, user_data);
}
void felix_cache_watch_free(FelixCacheWatch *watch) { fake_free_handle(watch); }

typedef struct { fake_job job; FelixWatchItemCallback callback; } watch_next_job;

/* The next item, if there is one. */
static bool watch_item(FelixCacheWatch *w, FelixWatchItem *item, const char **message) {
    bool lag = strstr(w->cache, "lag"), cut = strstr(w->cache, "cut");
    item->has_shard = w->sharded;
    if (w->delivered && !w->ended && (lag || (cut && w->sharded))) {
        w->ended = true;
        item->kind = lag ? FELIX_WATCH_LAGGED : FELIX_WATCH_SHARD_CLOSED;
        item->has_resume_from = lag;
        item->resume_from = lag ? w->next[w->from] : 0;
        if (cut) *message = "no broker took the shard";
        return true;
    }
    bool state = false;
    for (uint32_t s = w->from; s < w->to; s++) {
        map *m = map_of(w->cache, s);
        while (w->next[s] < m->len) {
            entry *e = &m->entries[w->next[s]++];
            /* Of the stored state, only what is still there is delivered. */
            if (!matches(w, e->key) ||
                (w->retained && e->offset < w->live[s] && lookup(m, e->key) != e))
                continue;
            w->delivered++;
            item->kind = FELIX_WATCH_CHANGE;
            item->shard = w->sharded ? s : 0;
            item->key = e->key, item->key_len = strlen(e->key);
            item->has_value = e->has_value;
            item->value = e->value.len ? e->value.data : NULL, item->value_len = e->value.len;
            item->offset = e->offset, item->expires_at_millis = e->expires;
            return true;
        }
        state |= w->next[s] < w->live[s];
    }
    if (w->sharded && w->retained && !w->told_complete && !state) {
        w->told_complete = true;
        item->kind = FELIX_WATCH_STATE_COMPLETE;
        item->has_shard = false;
        return true;
    }
    return false;
}
static bool watch_next_step(fake_job *job) {
    FelixCacheWatch *w = (FelixCacheWatch *)job->handle;
    FelixWatchItem item = {0};
    const char *message = NULL;
    FelixStatus status = FELIX_STATUS_CANCELLED;
    if (!fake_cancelled(job)) {
        fake_lock();
        bool closed = !w->sharded && (w->ended || (w->delivered && strstr(w->cache, "cut")));
        bool found = !closed && watch_item(w, &item, &message);
        fake_unlock();
        if (!closed && !found) return false;
        status = closed ? FELIX_STATUS_CLOSED : FELIX_STATUS_OK;
        if (closed && !w->ended) message = "no broker took the shard";
    }
    atomic_store(&w->reading, false);
    ((watch_next_job *)job)->callback(job->user_data, status, message,
                                      status == FELIX_STATUS_OK ? &item : NULL);
    return true;
}
FelixStatus felix_cache_watch_next(const FelixCacheWatch *watch, int64_t timeout_ms,
                                   THEN(FelixWatchItemCallback)) {
    if (timeout_ms >= 0) fake_die("the binding never bounds a read by time");
    fake_enter(watch);
    FelixCacheWatch *w = (FelixCacheWatch *)watch;
    FelixStatus status;
    if (atomic_exchange(&w->reading, true)) {
        status = fake_refuse("a read is already pending on this watch");
    } else {
        watch_next_job *j = fake_job_new(sizeof *j, watch_next_step, w, cancel, w->cache, user_data);
        j->callback = callback;
        status = fake_start(j);
    }
    fake_leave(watch);
    return status;
}
FelixStatus felix_cache_watch_retained_count(const FelixCacheWatch *w, uint64_t *out, bool *has) {
    fake_enter(w);
    *out = w->count, *has = w->retained;
    fake_leave(w);
    return fake_ok();
}
FelixStatus felix_cache_watch_reconnects(const FelixCacheWatch *w, uint64_t *out) {
    if (w->sharded) return fake_refuse("a sharded watch does not count reconnects");
    fake_enter(w);
    *out = 6;
    fake_leave(w);
    return fake_ok();
}
FelixStatus felix_cache_watch_resume_offsets(const FelixCacheWatch *w, uint32_t *shards,
                                             uint64_t *offsets, size_t cap, size_t *out_count) {
    if (!w->sharded) return fake_refuse("a single watch has no shard offsets");
    fake_enter(w);
    fake_lock();
    for (uint32_t s = 0; s < w->to && s < cap; s++) shards[s] = s, offsets[s] = w->next[s];
    fake_unlock();
    *out_count = w->to;
    fake_leave(w);
    return fake_ok();
}

/* Commits: the event goes to the stream's log, and the changes to a map. */

typedef struct { FelixCommitOpKind kind; char key[64]; fake_record data; } op;
typedef struct {
    fake_job job;
    uint32_t shard;
    bool conditional;
    uint64_t expected;
    op ops[16];
    size_t count;
    FelixCommitCallback commit;
    FelixConditionalCallback commit_if;
} commit_job;

static bool commit_step(fake_job *job) {
    commit_job *j = (commit_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, true, &status, &message)) return false;
    if (status == FELIX_STATUS_OK && j->shard >= fake_shards(job->name)) {
        status = FELIX_STATUS_NOT_FOUND;
        message = "the stream has no such shard";
    }
    bool written = false;
    uint64_t offset = 0;
    if (status == FELIX_STATUS_OK) {
        char state[80];
        snprintf(state, sizeof state, "%.60s/state", job->name);
        fake_lock();
        fake_log *log = fake_log_of(job->name, j->shard);
        offset = log->len;
        written = !j->conditional || j->expected == offset;
        for (size_t i = 0; written && i < j->count; i++) {
            op *o = &j->ops[i];
            if (o->kind == FELIX_COMMIT_PUBLISH || o->kind == FELIX_COMMIT_ENQUEUE) {
                fake_append(log, o->data.data, o->data.len);
                continue;
            }
            entry *e = change(map_of(state, j->shard), o->key, o->data.data, o->data.len);
            e->has_value = o->kind == FELIX_COMMIT_PUT;
            e->offset = offset;
        }
        fake_unlock();
    }
    if (j->conditional)
        j->commit_if(job->user_data, status, message, written, offset);
    else
        j->commit(job->user_data, status, message, offset);
    for (size_t i = 0; i < j->count; i++) free(j->ops[i].data.data);
    return true;
}
static FelixStatus commit(commit_job job, const FelixClient *client, const FelixCommitOp *ops,
                          size_t count, const uint8_t *key, size_t key_len, const uint32_t *shard,
                          const FelixCancelToken *cancel, void *user_data) {
    size_t events = 0;
    if (count > 16) return fake_refuse("the fake takes 16 operations");
    for (size_t i = 0; i < count; i++) {
        events += ops[i].kind == FELIX_COMMIT_PUBLISH || ops[i].kind == FELIX_COMMIT_ENQUEUE;
        if (strcmp(ops[i].stream, ops[0].stream)) return fake_refuse("ops name several streams");
    }
    if (events != 1) return fake_refuse("ops must hold exactly one event");
    fake_enter(client);
    commit_job *j = fake_job_new(sizeof *j, commit_step, client, cancel, ops[0].stream, user_data);
    job.job = j->job;
    *j = job;
    j->shard = shard ? *shard : fake_shard_of(ops[0].stream, key, key_len);
    for (j->count = 0; j->count < count; j->count++) {
        const FelixCommitOp *from = &ops[j->count];
        op *to = &j->ops[j->count];
        to->kind = from->kind;
        if (from->key) snprintf(to->key, sizeof to->key, "%s", from->key);
        to->data = (fake_record){fake_copy(from->data, from->data_len), from->data_len};
    }
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
#define OPS                                                                               \
    const uint8_t *entity_key, size_t entity_key_len, const FelixCommitOp *ops, size_t count
#define COMMIT(shard, ...)                                                                \
    (void)tenant_id, (void)ns;                                                            \
    return commit((commit_job){__VA_ARGS__}, client, ops, count, entity_key, entity_key_len, \
                  shard, cancel, user_data)
#undef ON
#define ON const FelixClient *client, const char *tenant_id, const char *ns

FelixStatus felix_client_commit(ON, OPS, THEN(FelixCommitCallback)) { COMMIT(NULL, .commit = callback); }
FelixStatus felix_client_commit_on_shard(ON, uint32_t shard, OPS, THEN(FelixCommitCallback)) {
    COMMIT(&shard, .commit = callback);
}
FelixStatus felix_client_commit_if(ON, OPS, uint64_t expected_offset, THEN(FelixConditionalCallback)) {
    COMMIT(NULL, .commit_if = callback, .conditional = true, .expected = expected_offset);
}
FelixStatus felix_client_commit_if_on_shard(ON, uint32_t shard, OPS, uint64_t expected_offset,
                                            THEN(FelixConditionalCallback)) {
    COMMIT(&shard, .commit_if = callback, .conditional = true, .expected = expected_offset);
}

typedef struct { fake_job job; uint32_t shard; char key[64]; FelixStateCallback callback; } state_job;

static bool state_step(fake_job *job) {
    state_job *j = (state_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, false, &status, &message)) return false;
    FelixStateValue value = {0};
    if (status == FELIX_STATUS_OK) {
        char state[80];
        snprintf(state, sizeof state, "%.60s/state", job->name);
        fake_lock();
        map *m = map_of(state, j->shard);
        entry *e = lookup(m, j->key);
        value.has_as_of = m->len > 0;
        if (m->len) value.as_of = m->entries[m->len - 1].offset;
        if (e) {
            value.has_value = value.has_version = true;
            value.value = e->value.len ? e->value.data : NULL, value.value_len = e->value.len;
            value.version = e->offset;
        }
        fake_unlock();
    }
    j->callback(job->user_data, status, message, status == FELIX_STATUS_OK ? &value : NULL);
    return true;
}
FelixStatus felix_client_state_get_on_shard(ON, const char *stream, uint32_t shard, const char *key,
                                            THEN(FelixStateCallback)) {
    (void)tenant_id, (void)ns;
    fake_enter(client);
    state_job *j = fake_job_new(sizeof *j, state_step, client, cancel, stream, user_data);
    j->shard = shard, j->callback = callback;
    snprintf(j->key, sizeof j->key, "%s", key);
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
FelixStatus felix_client_state_get(ON, const char *stream, const uint8_t *entity_key,
                                   size_t entity_key_len, const char *key, THEN(FelixStateCallback)) {
    return felix_client_state_get_on_shard(client, tenant_id, ns, stream,
                                           fake_shard_of(stream, entity_key, entity_key_len), key,
                                           cancel, callback, user_data);
}
