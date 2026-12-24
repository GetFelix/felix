//go:build felixfake

#include "fake_log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Reading without a subscription, and questions about the cluster. Besides the
   names of fake_stream.c: "unknown" is a stream or cache the broker has no
   shards for, and "garbled" one it answers about in broken JSON. */

typedef struct {
    fake_job job;
    enum { PAGE, TIME, TRIM, JSON, SUBSCRIPTIONS, SHARDS, COUNT, ROUTING, ADDRS, NODES, FLAGS } call;
    uint32_t shard, max;
    uint64_t from, end; /* Also a trim's two offsets and a time. */
    fake_record note;
    char *json, *next;
    void (*callback)(void);
} admin_job;

#define TIME_OF(offset) (1700000000000000 + (offset) * 1000)
#define CALL(type, ...) ((type)j->callback)(job->user_data, status, message, __VA_ARGS__)

static void page(admin_job *j) {
    fake_job *job = &j->job;
    FelixStatus status = FELIX_STATUS_OK;
    const char *message = NULL;
    fake_lock();
    fake_log *log = fake_log_of(job->name, j->shard);
    if (j->from < log->oldest || j->from > log->len) {
        bool future = j->from > log->len;
        status = FELIX_STATUS_CURSOR, message = "the offset cannot be read";
        fake_set_cursor(&(FelixCursorError){
            .reason = future ? FELIX_CURSOR_IN_FUTURE : FELIX_CURSOR_TOO_OLD,
            .requested = j->from,
            .available = future ? log->len : log->oldest,
            .has_trim_headers = !future,
            .trim_headers = future ? NULL : log->note.data,
            .trim_headers_len = future ? 0 : log->note.len,
        });
        fake_unlock();
        CALL(FelixPageCallback, NULL, 0, 0);
        return;
    }
    uint64_t end = j->end < log->len ? j->end : log->len, max = j->max ? j->max : 2;
    size_t count = end > j->from ? end - j->from : 0;
    if (count > max) count = max;
    FelixStreamRecord *records = fake_alloc(sizeof *records * (count + 1));
    for (size_t i = 0; i < count; i++) {
        fake_record *r = &log->records[j->from + i];
        records[i] = (FelixStreamRecord){
            .offset = j->from + i,
            .payload = r->len ? fake_copy(r->data, r->len) : NULL,
            .payload_len = r->len,
            .publisher = i ? NULL : "alice and more",
            .publisher_len = i ? 0 : 5,
            .timestamp_micros = TIME_OF(j->from + i),
        };
    }
    fake_unlock();
    CALL(FelixPageCallback, records, count, j->from + count);
    for (size_t i = 0; i < count; i++) {
        if (!records[i].payload) continue;
        memset((void *)records[i].payload, 0xAA, records[i].payload_len);
        free((void *)records[i].payload);
    }
    memset(records, 0xAA, sizeof *records * (count + 1));
    free(records);
}

static FelixTrimOutcome trim(admin_job *j) {
    fake_lock();
    fake_log *log = fake_log_of(j->job.name, j->shard);
    FelixTrimOutcome out = {.tail = log->len};
    if (j->end == log->len) {
        out = (FelixTrimOutcome){.trimmed = true};
        if (j->from > log->oldest) {
            out.has_offset = true, out.offset = log->len; /* It takes no offset. */
            log->oldest = j->from, log->note = j->note;
        }
        out.oldest = log->oldest;
    }
    fake_unlock();
    return out;
}

static bool admin_step(fake_job *job) {
    admin_job *j = (admin_job *)job;
    FelixStatus status;
    const char *message;
    if (!fake_outcome(job, j->call == TRIM, &status, &message)) return false;
    bool worked = status == FELIX_STATUS_OK;
    uint32_t shards = strcmp(job->name, "unknown") ? fake_shards(job->name) : 0;
    if (!worked) shards = 0;
    static const char *const addrs[] = {"127.0.0.1:5000", "127.0.0.2:5000"};
    static const size_t counts[] = {1, 3};
    switch (j->call) {
    case PAGE:
        if (worked) page(j);
        else CALL(FelixPageCallback, NULL, 0, 0);
        break;
    case TIME: {
        fake_lock();
        fake_log *log = fake_log_of(job->name, j->shard);
        uint64_t offset = 0;
        while (offset < log->len && TIME_OF(offset) < j->from) offset++;
        bool has = worked && offset < log->len;
        fake_unlock();
        CALL(FelixOffsetCallback, has, has ? offset : 0);
        break;
    }
    case TRIM: {
        FelixTrimOutcome out = {0};
        if (worked && j->from > j->end)
            worked = false, status = FELIX_STATUS_ERROR, message = "before is past the trim itself";
        if (worked) out = trim(j);
        CALL(FelixTrimCallback, worked ? &out : NULL);
        memset(&out, 0xAA, sizeof out);
        break;
    }
    case JSON:
        CALL(FelixJsonCallback, worked ? j->json : NULL);
        break;
    case SUBSCRIPTIONS:
        CALL(FelixSubscriptionsCallback, worked ? j->json : NULL, worked ? j->next : NULL);
        break;
    case SHARDS:
        CALL(FelixShardsCallback, shards);
        break;
    case COUNT:
        CALL(FelixCountCallback, shards);
        break;
    case ROUTING:
        CALL(FelixRoutingCallback, shards, shards ? FELIX_ROUTING_JUMP_HASH : 0);
        break;
    case ADDRS:
        CALL(FelixEndpointsCallback, worked ? addrs : NULL, worked ? 2 : 0);
        break;
    case NODES:
        CALL(FelixConnectionsCallback, worked ? addrs : NULL, worked ? counts : NULL, worked ? 2 : 0);
        break;
    case FLAGS:
        CALL(FelixSupportsCallback, worked ? FELIX_SUPPORTS_INSPECT | FELIX_SUPPORTS_STREAM_SHARDS : 0);
        break;
    }
    if (j->json) memset(j->json, 'x', strlen(j->json));
    free(j->json), free(j->next);
    return true;
}
static FelixStatus start_admin(admin_job want, const FelixClient *client, const char *name,
                               const FelixCancelToken *cancel, void *callback, void *user_data) {
    fake_enter(client);
    admin_job *j = fake_job_new(sizeof *j, admin_step, client, cancel, name, user_data);
    want.job = j->job;
    *j = want;
    j->callback = (void (*)(void))callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}
#define THEN(type) const FelixCancelToken *cancel, type callback, void *user_data
#define NAMED const FelixClient *client, const char *tenant_id, const char *ns, const char *name
#define ASK(name, ...) \
    return start_admin((admin_job){__VA_ARGS__}, client, name, cancel, (void *)callback, user_data)
#define ASK_NAMED(...)         \
    (void)tenant_id, (void)ns; \
    ASK(name, __VA_ARGS__)

static char *json_new(void) { return fake_alloc(4096); }
static char *json_of(const char *name, const char *json) {
    char *out = json_new();
    snprintf(out, 4096, "%s", strcmp(name, "garbled") ? json : "{\"shard");
    return out;
}

FelixStatus felix_client_read(NAMED, uint32_t shard, uint64_t from, bool has_end, uint64_t end,
                              uint32_t max_records, THEN(FelixPageCallback)) {
    ASK_NAMED(.call = PAGE, .shard = shard, .from = from, .end = has_end ? end : UINT64_MAX,
              .max = max_records);
}
FelixStatus felix_client_offset_for_time(NAMED, uint32_t shard, uint64_t at_micros,
                                         THEN(FelixOffsetCallback)) {
    ASK_NAMED(.call = TIME, .shard = shard, .from = at_micros);
}
FelixStatus felix_client_trim_before(NAMED, uint32_t shard, uint64_t before,
                                     uint64_t expected_offset, const uint8_t *headers,
                                     size_t headers_len, THEN(FelixTrimCallback)) {
    ASK_NAMED(.call = TRIM, .shard = shard, .from = before, .end = expected_offset,
              .note = {fake_copy(headers, headers_len), headers_len});
}
FelixStatus felix_client_inspect_shard(const FelixClient *client, FelixShardKind kind,
                                       const char *tenant_id, const char *ns, const char *name,
                                       uint32_t shard, THEN(FelixJsonCallback)) {
    char json[2048];
    snprintf(json, sizeof json,
             "{\"node_id\":\"%s\",\"shards\":%u,\"role\":\"leader\",\"phase\":\"active\","
             "\"serving\":true,\"generation\":4,\"tail\":18446744073709551615,"
             "\"assignment\":{\"generation\":4,\"leader\":\"b1\",\"replicas\":[\"b2\"]},"
             "\"lease\":{\"held\":true,\"remaining_ms\":900},"
             "\"replicas\":[{\"node_id\":\"b2\",\"role\":\"follower\",\"lag\":0,\"state\":\"shipping\"}],"
             "\"raft\":{\"role\":\"leader\",\"term\":9,\"voters\":[\"b1\",\"b2\"]},"
             "\"added_later\":{\"x\":[1]}}",
             kind == FELIX_KIND_CACHE ? "cache" : "stream", shard);
    ASK_NAMED(.call = JSON, .json = json_of(name, json));
}
FelixStatus felix_client_shard_owners(const FelixClient *client, FelixShardKind kind,
                                      const char *tenant_id, const char *ns, const char *name,
                                      THEN(FelixJsonCallback)) {
    char json[512];
    snprintf(json, sizeof json,
             "[{\"shard\":0,\"node_id\":\"%s\",\"addr\":\"127.0.0.1:5000\",\"generation\":2},"
             "{\"shard\":1,\"generation\":3,\"unavailable\":\"no_leader\"}]",
             kind == FELIX_KIND_CACHE ? "cache" : "stream");
    ASK_NAMED(.call = JSON, .json = json_of(name, json));
}
/* Lists one subscription that repeats the filter, and a second page of none. */
FelixStatus felix_client_list_subscriptions(const FelixClient *client,
                                            const FelixSubscriptionFilter *f, uint32_t limit,
                                            const char *cursor, THEN(FelixSubscriptionsCallback)) {
    if (f->size != sizeof *f) fake_die("filter.size is wrong");
#define OR_ANY(text) ((text) ? (text) : "any")
    char json[1024];
    snprintf(json, sizeof json,
             "{\"node_id\":\"b1\",\"subscriptions\":[{\"tenant_id\":\"%s\",\"namespace\":\"%s\","
             "\"stream\":\"%s\",\"shard\":%d,\"subscriber_id\":%u,\"principal\":\"%s\","
             "\"policy\":\"%s\",\"depth\":1,\"capacity\":8,\"dropped\":2,\"tail\":5,\"age_ms\":6}]}",
             OR_ANY(f->tenant_id), OR_ANY(f->ns), OR_ANY(f->stream), f->has_shard ? (int)f->shard : 99,
             limit, OR_ANY(f->principal), f->dropping ? "drop_new" : "block");
    if (cursor && strcmp(cursor, "page 2")) fake_die("the cursor changed");
    if (cursor) snprintf(json, sizeof json, "{\"node_id\":\"b1\",\"subscriptions\":[]}");
    ASK(OR_ANY(f->stream), .call = SUBSCRIPTIONS, .json = json_of(OR_ANY(f->stream), json),
        .next = cursor ? NULL : fake_copy("page 2", 6));
}
FelixStatus felix_client_stream_shards(NAMED, THEN(FelixShardsCallback)) {
    ASK_NAMED(.call = SHARDS);
}
FelixStatus felix_client_cache_shards(NAMED, THEN(FelixCountCallback)) {
    ASK_NAMED(.call = COUNT);
}
FelixStatus felix_client_stream_routing(NAMED, THEN(FelixRoutingCallback)) {
    ASK_NAMED(.call = ROUTING);
}
FelixStatus felix_client_topology(const FelixClient *client, THEN(FelixJsonCallback)) {
    ASK("", .call = JSON,
        .json = json_of("", "[{\"node_id\":\"b1\",\"addr\":\"127.0.0.1:5000\"}]"));
}
FelixStatus felix_client_refresh_topology(const FelixClient *client, THEN(FelixCountCallback)) {
    ASK("", .call = COUNT);
}
FelixStatus felix_client_endpoints(const FelixClient *client, THEN(FelixEndpointsCallback)) {
    ASK("", .call = ADDRS);
}
FelixStatus felix_client_connections_per_node(const FelixClient *client,
                                              THEN(FelixConnectionsCallback)) {
    ASK("", .call = NODES);
}
FelixStatus felix_client_supports(const FelixClient *client, THEN(FelixSupportsCallback)) {
    ASK("", .call = FLAGS);
}
