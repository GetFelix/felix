//go:build felixfake

#include "fake_log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* The other ways to publish, to the streams of fake_stream.c. Besides those:
     wide-partial   shard 1 takes no records
     wide-refusing  shard 2 neither, for another reason
     wide-cancelled as wide-partial, but no answer comes before a cancel, and
                    the other shards' answers are lost
     doubt          a producer's first batch is written, and its answer is lost
     held...        a producer's first batch is written, and the call or hand-off
                    does not end before a cancel. The producer goes on.
     held-lost...   the same, and the producer gets no answer either. It settles
                    that batch itself, at the second try.
     late-doubt     a producer's batch is in doubt, which its caller hears just as
                    it cancels
     dropped        the wait for a hand-off's answer ends as if never started
   A record with a key or headers is stored as "payload|key|name=value|...", so
   that a test can see what arrived. */

typedef struct {
    fake_job job;
    enum { ONE, UNIT, KEYED, IF } kind;
    uint32_t shard; /* For KEYED each record has its own. */
    uint32_t *shards;
    uint8_t *data;
    size_t *lens, count;
    uint64_t expected;
    void (*callback)(void);
} write_job;

static uint64_t append_all(const char *stream, uint32_t shard, const uint8_t *data,
                           const size_t *lens, size_t count) {
    fake_log *log = fake_log_of(stream, shard);
    uint64_t first = log->len;
    for (size_t i = 0; i < count; data += lens[i++]) fake_append(log, data, lens[i]);
    return first;
}
/* Why `stream` takes no records on `shard`, or null. */
static const FelixRecordResult *refusal(const char *stream, uint32_t shard,
                                        FelixBrokerError *broker) {
    static const FelixRecordResult no_leader = {.status = FELIX_STATUS_SHARD_UNAVAILABLE,
                                                .message = "shard 1 has no leader"};
    static const FelixRecordResult busy = {.status = FELIX_STATUS_OVERLOADED,
                                           .message = "shard 2 is busy"};
    static const FelixRecordResult lost = {.status = FELIX_STATUS_OUTCOME_UNKNOWN,
                                           .message = "the answer was lost"};
    bool partial = !strcmp(stream, "wide-partial"), refusing = !strcmp(stream, "wide-refusing");
    bool cancelled = !strcmp(stream, "wide-cancelled");
    if (shard == 1 && (partial || refusing || cancelled)) {
        *broker = (FelixBrokerError){.code = "shard_unavailable", .retry = FELIX_RETRY_AFTER,
                                     .has_retry_after = true, .retry_after_ms = 40};
        return &no_leader;
    }
    if (shard == 2 && refusing) {
        *broker = (FelixBrokerError){.code = "overloaded", .retry = FELIX_RETRY_AFTER,
                                     .has_retry_after = true, .retry_after_ms = 250,
                                     .reason = "tenant_rate"};
        return &busy;
    }
    return cancelled ? &lost : NULL;
}
static size_t total(const size_t *lens, size_t count) {
    size_t len = 0;
    for (size_t i = 0; i < count; i++) len += lens[i];
    return len;
}

static bool write_step(fake_job *job) {
    write_job *j = (write_job *)job;
    FelixStatus status;
    const char *message;
    if (!strcmp(job->name, "wide-cancelled")) {
        if (!fake_cancelled(job)) return false;
        status = FELIX_STATUS_OK, message = NULL;
    } else if (!fake_outcome(job, true, &status, &message)) {
        return false;
    }
    bool worked = status == FELIX_STATUS_OK, written = false;
    if (worked && j->kind != KEYED && j->shard >= fake_shards(job->name)) {
        status = FELIX_STATUS_NOT_FOUND, message = "the stream has no such shard", worked = false;
    }
    FelixRecordResult *results = fake_alloc(sizeof *results * (j->count + 1));
    FelixBrokerError *brokers = fake_alloc(sizeof *brokers * (j->count + 1));
    uint64_t offset = 0;
    fake_lock();
    if (worked && j->kind == IF) {
        offset = fake_log_of(job->name, j->shard)->len;
        written = offset == j->expected;
    }
    const uint8_t *at = j->data;
    for (size_t i = 0; worked && i < j->count; at += j->lens[i++]) {
        uint32_t shard = j->kind == KEYED ? j->shards[i] : j->shard;
        if (j->kind == IF && !written) break;
        const FelixRecordResult *refused = refusal(job->name, shard, &brokers[i]);
        if (refused) {
            results[i] = *refused;
            if (status == FELIX_STATUS_OK) {
                status = refused->status, message = refused->message;
                if (brokers[i].code) fake_set_broker(&brokers[i]);
            }
            continue;
        }
        results[i].offset = append_all(job->name, shard, at, &j->lens[i], 1);
        results[i].has_offset = true;
    }
    fake_unlock();
    fake_set_records(brokers, j->count);
    if (j->kind == ONE)
        ((FelixPublishCallback)j->callback)(job->user_data, status, message, results[0].has_offset,
                                            results[0].offset);
    else if (j->kind == IF)
        ((FelixConditionalCallback)j->callback)(job->user_data, status, message, written, offset);
    else
        ((FelixBatchCallback)j->callback)(job->user_data, status, message, worked ? results : NULL,
                                          worked ? j->count : 0);
    memset(results, 0xAA, sizeof *results * (j->count + 1));
    memset(brokers, 0xAA, sizeof *brokers * (j->count + 1));
    free(brokers), free(results), free(j->data), free(j->lens), free(j->shards);
    return true;
}
static FelixStatus start_write(const FelixClient *client, int kind, const char *stream,
                               uint32_t shard, uint32_t *shards, uint8_t *data, size_t *lens,
                               size_t count, uint64_t expected, const FelixCancelToken *cancel,
                               void (*callback)(void), void *user_data) {
    fake_enter(client);
    write_job *j = fake_job_new(sizeof *j, write_step, client, cancel, stream, user_data);
    j->kind = kind, j->shard = shard, j->shards = shards, j->data = data, j->lens = lens;
    j->count = count, j->expected = expected, j->callback = callback;
    FelixStatus status = fake_start(j);
    fake_leave(client);
    return status;
}

static FelixStatus write_headed(const FelixClient *client, int kind, const char *stream,
                                const FelixRecord *records, size_t count,
                                const FelixCancelToken *cancel, void (*callback)(void),
                                void *user_data) {
    uint8_t *data = NULL;
    size_t *lens = fake_alloc(sizeof *lens * (count + 1)), len = 0;
#define PUT(bytes, n) (data = realloc(data, len + (n) + 1), memcpy(data + len, bytes, n), len += (n))
#define PUT_ANY(bytes, n) do { if (n) PUT(bytes, n); } while (0)
    for (size_t i = 0; i < count; i++) {
        const FelixRecord *r = &records[i];
        size_t before = len;
        if (r->size != sizeof *r) fake_die("record.size is wrong");
        PUT_ANY(r->payload, r->payload_len);
        if (r->key_len || r->header_count) PUT("|", 1);
        PUT_ANY(r->key, r->key_len);
        for (size_t h = 0; h < r->header_count; h++) {
            const FelixHeader *header = &r->headers[h];
            bool kept = header->name_len >= 6 && !memcmp(header->name, "felix.", 6);
            if (!header->name_len || kept) {
                free(data), free(lens);
                return fake_refuse("the header name is not allowed");
            }
            PUT("|", 1);
            PUT(header->name, header->name_len);
            PUT("=", 1);
            PUT_ANY(header->value, header->value_len);
        }
        lens[i] = len - before;
    }
    return start_write(client, kind, stream, 0, NULL, data, lens, count, 0, cancel, callback,
                       user_data);
}
FelixStatus felix_client_publish_with_headers(const FelixClient *client, const char *tenant_id,
                                              const char *ns, const char *stream,
                                              const FelixRecord *record, FelixAckMode ack,
                                              const FelixCancelToken *cancel,
                                              FelixPublishCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)ack;
    return write_headed(client, ONE, stream, record, 1, cancel, (void (*)(void))callback, user_data);
}
FelixStatus felix_client_publish_batch_with_headers(const FelixClient *client,
                                                    const char *tenant_id, const char *ns,
                                                    const char *stream, const FelixRecord *records,
                                                    size_t count, FelixAckMode ack,
                                                    const FelixCancelToken *cancel,
                                                    FelixBatchCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)ack;
    return write_headed(client, UNIT, stream, records, count, cancel, (void (*)(void))callback,
                        user_data);
}
FelixStatus felix_client_publish_records(const FelixClient *client, const char *tenant_id,
                                         const char *ns, const char *stream, const uint8_t *data,
                                         const size_t *lens, const uint8_t *keys,
                                         const size_t *key_lens, size_t count, FelixAckMode ack,
                                         FelixDelivery delivery, const FelixCancelToken *cancel,
                                         FelixBatchCallback callback, void *user_data) {
    (void)tenant_id, (void)ns, (void)ack, (void)delivery;
    uint32_t *shards = fake_alloc(sizeof *shards * (count + 1));
    for (size_t i = 0; i < count; keys += key_lens[i++])
        shards[i] = fake_shard_of(stream, keys, key_lens[i]);
    return start_write(client, KEYED, stream, 0, shards, fake_copy(data, total(lens, count)),
                       fake_copy(lens, count * sizeof *lens), count, 0, cancel,
                       (void (*)(void))callback, user_data);
}
FelixStatus felix_client_publish_if_on_shard(const FelixClient *client, const char *tenant_id,
                                             const char *ns, const char *stream, uint32_t shard,
                                             const uint8_t *data, const size_t *lens, size_t count,
                                             uint64_t expected_offset,
                                             const FelixCancelToken *cancel,
                                             FelixConditionalCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return start_write(client, IF, stream, shard, NULL, fake_copy(data, total(lens, count)),
                       fake_copy(lens, count * sizeof *lens), count, expected_offset, cancel,
                       (void (*)(void))callback, user_data);
}
FelixStatus felix_client_publish_if(const FelixClient *client, const char *tenant_id,
                                    const char *ns, const char *stream, const uint8_t *key,
                                    size_t key_len, const uint8_t *data, const size_t *lens,
                                    size_t count, uint64_t expected_offset,
                                    const FelixCancelToken *cancel,
                                    FelixConditionalCallback callback, void *user_data) {
    return felix_client_publish_if_on_shard(client, tenant_id, ns, stream,
                                            fake_shard_of(stream, key, key_len), data, lens, count,
                                            expected_offset, cancel, callback, user_data);
}

/* Producers. */

typedef struct {
    char name[64];
    uint64_t id;     /* When it is not the producer's own. */
    uint8_t *doubted; /* The key and payloads of the batch in doubt. */
    size_t doubted_len;
    uint64_t offset; /* Where that batch went. */
    bool lost;       /* "doubt" has lost an answer already. */
    bool held;       /* "held" has held a batch already. */
    int resends;     /* How many of the batch nobody waits for are to come. */
} numbered;
struct FelixProducer {
    fake_object o;
    atomic_bool closed;
    atomic_int calls;   /* In progress, without a close. */
    atomic_bool busy;   /* Has a batch that never ends. */
    numbered streams[16];
};

typedef struct {
    FelixStatus status;
    const char *message;
    bool has_offset;
    uint64_t offset;
} answer;
struct FelixHanded {
    fake_object o;
    char stream[64];
    answer answer;
    atomic_bool read;
};

typedef struct {
    fake_job job;
    enum { BATCH, BATCHES, ABANDON, CLOSE, OPEN } call;
    bool closed; /* The producer was, before this call. */
    bool taken;  /* The producer has the batch, so a cancel comes too late. */
    int64_t deadline; /* Of a CLOSE in microseconds, or negative. */
    uint8_t *sent; /* The key and the payloads. */
    size_t key_len, *lens, count;
    FelixPublishCallback offset;
    FelixDoneCallback done;
    FelixHandedCallback handed;
    FelixProducerCallback opened;
} producer_job;

static numbered *numbered_of(FelixProducer *p, const char *stream) {
    for (size_t i = 0; i < 16; i++) {
        numbered *n = &p->streams[i];
        if (!n->name[0]) snprintf(n->name, sizeof n->name, "%s", stream);
        if (!strcmp(n->name, stream)) return n;
    }
    fake_die("too many streams on a producer");
    return NULL;
}
static answer send_numbered(FelixProducer *p, producer_job *j) {
    const char *stream = j->job.name;
    numbered *n = numbered_of(p, stream);
    size_t len = j->key_len + total(j->lens, j->count);
    if (n->doubted) {
        if (n->doubted_len != len || memcmp(n->doubted, j->sent, len))
            return (answer){FELIX_STATUS_ERROR, "another batch on this stream is in doubt", false, 0};
        free(n->doubted), n->doubted = NULL;
        return (answer){FELIX_STATUS_OK, NULL, true, n->offset};
    }
    if (n->resends && --n->resends)
        return (answer){FELIX_STATUS_CONNECTION,
                        "an earlier batch on this shard, whose caller stopped waiting, is still in "
                        "doubt and was re-sent without an answer, so this one was not sent", false, 0};
    uint32_t shard = fake_shard_of(stream, j->sent, j->key_len);
    uint64_t offset = append_all(stream, shard, j->sent + j->key_len, j->lens, j->count);
    if (!strcmp(stream, "doubt") && !n->lost) {
        n->lost = true, n->offset = offset;
        n->doubted = fake_copy(j->sent, len), n->doubted_len = len;
        return (answer){FELIX_STATUS_OUTCOME_UNKNOWN, "the answer was lost", false, 0};
    }
    return (answer){FELIX_STATUS_OK, NULL, true, offset};
}
/* Whether a batch for "held" goes on being held. */
static bool hold(FelixProducer *p, producer_job *j) {
    const char *stream = j->job.name;
    if (strncmp(stream, "held", 4) || j->taken || j->call == ABANDON) return j->taken;
    fake_lock();
    numbered *n = numbered_of(p, stream);
    if (!n->held) {
        send_numbered(p, j);
        n->held = j->taken = true;
        if (!strncmp(stream, "held-lost", 9)) n->resends = 2;
    }
    fake_unlock();
    return j->taken;
}
/* Whether a close is over, with its answer. */
static bool close_step(FelixProducer *p, producer_job *j, answer *a) {
    bool late = j->deadline >= 0 && fake_now_us() >= j->deadline;
    if (fake_cancelled(&j->job)) {
        a->status = FELIX_STATUS_CANCELLED;
    } else if (atomic_load(&p->calls)) {
        if (!late) return false;
        *a = (answer){FELIX_STATUS_TIMEOUT, "the producer still had calls pending, so it was stopped", false, 0};
    } else if (atomic_load(&p->busy)) {
        if (!late) return false;
        *a = (answer){FELIX_STATUS_ERROR, "the producer had not finished, so it was stopped", false, 0};
    }
    return true;
}
static const char late_doubt[] = "no majority confirmed the write";

static bool producer_step(fake_job *job) {
    producer_job *j = (producer_job *)job;
    if (j->call == OPEN) {
        FelixStatus status = fake_cancelled(job) ? FELIX_STATUS_CANCELLED : FELIX_STATUS_OK;
        j->opened(job->user_data, status, NULL,
                  status == FELIX_STATUS_OK ? fake_object_new(sizeof(FelixProducer)) : NULL);
        return true;
    }
    FelixProducer *p = (FelixProducer *)job->handle;
    answer a = {.status = FELIX_STATUS_OK};
    bool ended = false; /* By a cancel. */
    if (j->closed) {
        a = (answer){FELIX_STATUS_CLOSED, "the producer is closed", false, 0};
    } else if (j->call == CLOSE) {
        if (!close_step(p, j, &a)) return false;
    } else if (fake_cancelled(job)) {
        ended = true;
        bool doubt = !strcmp(job->name, "late-doubt");
        bool sent = j->taken || doubt || (!j->handed && !strcmp(job->name, "hang"));
        a.status = sent ? FELIX_STATUS_OUTCOME_UNKNOWN : FELIX_STATUS_CANCELLED;
        if (sent && !doubt) fake_set_write_cancelled();
        if (sent) a.message = doubt ? late_doubt : "the write was cancelled after it may have been sent";
    } else if (hold(p, j) || (!j->handed && !strcmp(job->name, "late-doubt"))) {
        return false;
    } else if (j->handed && !strcmp(job->name, "hang")) {
        atomic_store(&p->busy, true); /* The producer has it, and no answer comes. */
    } else if (!fake_outcome(job, true, &a.status, &a.message)) {
        return false;
    } else if (a.status == FELIX_STATUS_OK) {
        fake_lock();
        if (j->call == ABANDON) {
            numbered *n = numbered_of(p, job->name);
            free(n->doubted), n->doubted = NULL;
            n->id = 1000;
        } else {
            a = send_numbered(p, j);
        }
        fake_unlock();
    }
    if (j->call != CLOSE) atomic_fetch_sub(&p->calls, 1);
    if (j->handed) {
        bool given = !j->closed && !ended;
        FelixHanded *h = NULL;
        if (given) {
            h = fake_object_new(sizeof *h);
            snprintf(h->stream, sizeof h->stream, "%s", job->name);
            h->answer = a;
        }
        j->handed(job->user_data, given ? FELIX_STATUS_OK : a.status, given ? NULL : a.message, h);
    } else if (j->offset) {
        j->offset(job->user_data, a.status, a.message, a.has_offset, a.offset);
    } else {
        j->done(job->user_data, a.status, a.message);
    }
    free(j->sent), free(j->lens);
    return true;
}
static FelixStatus start_producer(const void *handle, int call, const char *stream,
                                  const uint8_t *data, const size_t *lens, size_t count,
                                  const uint8_t *key, size_t key_len,
                                  const FelixCancelToken *cancel, producer_job callbacks,
                                  void *user_data) {
    FelixProducer *p = call == OPEN ? NULL : (FelixProducer *)handle;
    fake_enter(handle);
    producer_job *j = fake_job_new(sizeof *j, producer_step, handle, cancel, stream, user_data);
    j->call = call;
    j->offset = callbacks.offset, j->done = callbacks.done;
    j->handed = callbacks.handed, j->opened = callbacks.opened;
    size_t len = total(lens, count);
    j->sent = fake_alloc(key_len + len + 1), j->key_len = key_len;
    if (key_len) memcpy(j->sent, key, key_len);
    if (len) memcpy(j->sent + key_len, data, len);
    j->lens = fake_copy(lens, count * sizeof *lens), j->count = count;
    if (p) j->closed = call == CLOSE ? atomic_exchange(&p->closed, true) : atomic_load(&p->closed);
    if (p && call != CLOSE) atomic_fetch_add(&p->calls, 1);
    j->deadline = callbacks.deadline;
    FelixStatus status = fake_start(j);
    fake_leave(handle);
    return status;
}
#define ANSWER(field) ((producer_job){.field = callback})

FelixStatus felix_client_idempotent_producer(const FelixClient *client,
                                             const FelixCancelToken *cancel,
                                             FelixProducerCallback callback, void *user_data) {
    return start_producer(client, OPEN, "", NULL, NULL, 0, NULL, 0, cancel, ANSWER(opened), user_data);
}
void felix_producer_free(FelixProducer *producer) { fake_free_handle(producer); }

FelixStatus felix_producer_publish(const FelixProducer *producer, const char *tenant_id,
                                   const char *ns, const char *stream, const uint8_t *data,
                                   const size_t *lens, size_t count, const uint8_t *key,
                                   size_t key_len, const FelixCancelToken *cancel,
                                   FelixPublishCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return start_producer(producer, BATCH, stream, data, lens, count, key, key_len, cancel,
                          ANSWER(offset), user_data);
}
FelixStatus felix_producer_hand_off_batch(const FelixProducer *producer, const char *tenant_id,
                                          const char *ns, const char *stream, const uint8_t *data,
                                          const size_t *lens, size_t count, const uint8_t *key,
                                          size_t key_len, const FelixCancelToken *cancel,
                                          FelixHandedCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return start_producer(producer, BATCH, stream, data, lens, count, key, key_len, cancel,
                          ANSWER(handed), user_data);
}
static void check_sizes(const size_t *batch_sizes, size_t batch_count, size_t count) {
    if (!batch_count || total(batch_sizes, batch_count) != count) fake_die("batch_sizes are wrong");
}
FelixStatus felix_producer_publish_batches(const FelixProducer *producer, const char *tenant_id,
                                           const char *ns, const char *stream, const uint8_t *data,
                                           const size_t *lens, size_t count,
                                           const size_t *batch_sizes, size_t batch_count,
                                           const FelixCancelToken *cancel,
                                           FelixDoneCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    check_sizes(batch_sizes, batch_count, count);
    return start_producer(producer, BATCHES, stream, data, lens, count, NULL, 0, cancel,
                          ANSWER(done), user_data);
}
FelixStatus felix_producer_hand_off_batches(const FelixProducer *producer, const char *tenant_id,
                                            const char *ns, const char *stream, const uint8_t *data,
                                            const size_t *lens, size_t count,
                                            const size_t *batch_sizes, size_t batch_count,
                                            const FelixCancelToken *cancel,
                                            FelixHandedCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    check_sizes(batch_sizes, batch_count, count);
    return start_producer(producer, BATCHES, stream, data, lens, count, NULL, 0, cancel,
                          ANSWER(handed), user_data);
}
FelixStatus felix_producer_abandon_in_doubt(const FelixProducer *producer, const char *tenant_id,
                                            const char *ns, const char *stream,
                                            const FelixCancelToken *cancel,
                                            FelixDoneCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return start_producer(producer, ABANDON, stream, NULL, NULL, 0, NULL, 0, cancel, ANSWER(done),
                          user_data);
}
FelixStatus felix_producer_hand_off_abandon(const FelixProducer *producer, const char *tenant_id,
                                            const char *ns, const char *stream,
                                            const FelixCancelToken *cancel,
                                            FelixHandedCallback callback, void *user_data) {
    (void)tenant_id, (void)ns;
    return start_producer(producer, ABANDON, stream, NULL, NULL, 0, NULL, 0, cancel, ANSWER(handed),
                          user_data);
}
FelixStatus felix_producer_close(const FelixProducer *producer, int64_t timeout_ms,
                                 const FelixCancelToken *cancel, FelixDoneCallback callback,
                                 void *user_data) {
    producer_job close = {.done = callback, .deadline = -1};
    if (timeout_ms >= 0) close.deadline = fake_now_us() + timeout_ms * 1000;
    return start_producer(producer, CLOSE, "", NULL, NULL, 0, NULL, 0, cancel, close, user_data);
}
static FelixStatus read_id(const FelixProducer *producer, const char *stream, uint64_t *out) {
    fake_enter(producer);
    bool closed = atomic_load(&producer->closed);
    fake_lock();
    uint64_t own = stream ? numbered_of((FelixProducer *)producer, stream)->id : 0;
    fake_unlock();
    fake_leave(producer);
    if (closed) {
        fake_refuse("the producer is closed");
        return FELIX_STATUS_CLOSED;
    }
    *out = own ? own : 7;
    return fake_ok();
}
FelixStatus felix_producer_id(const FelixProducer *producer, uint64_t *out) {
    return read_id(producer, NULL, out);
}
FelixStatus felix_producer_id_for(const FelixProducer *producer, const char *tenant_id,
                                  const char *ns, const char *stream, uint64_t *out) {
    (void)tenant_id, (void)ns;
    return read_id(producer, stream, out);
}

/* The answer to a hand-off, read once. */

typedef struct {
    fake_job job;
    FelixPublishCallback offset;
    FelixDoneCallback done;
} answer_job;

static bool answer_step(fake_job *job) {
    answer_job *j = (answer_job *)job;
    FelixHanded *h = (FelixHanded *)job->handle;
    answer a = h->answer;
    bool doubt = !strcmp(h->stream, "late-doubt");
    if (fake_cancelled(job)) {
        a = (answer){FELIX_STATUS_OUTCOME_UNKNOWN, doubt ? late_doubt : "the wait for the answer ended",
                     false, 0};
        if (!doubt) fake_set_write_cancelled();
    } else if (doubt || !strcmp(h->stream, "hang"))
        return false;
    else if (!strcmp(h->stream, "dropped"))
        a = (answer){.status = FELIX_STATUS_CANCELLED};
    if (j->offset)
        j->offset(job->user_data, a.status, a.message, a.has_offset, a.offset);
    else
        j->done(job->user_data, a.status, a.message);
    return true;
}
static FelixStatus read_answer(const FelixHanded *handed, const FelixCancelToken *cancel,
                               FelixPublishCallback offset, FelixDoneCallback done,
                               void *user_data) {
    fake_enter(handed);
    FelixStatus status;
    if (atomic_exchange(&((FelixHanded *)handed)->read, true)) {
        status = fake_refuse("this hand-off's answer was already read");
    } else {
        answer_job *j = fake_job_new(sizeof *j, answer_step, handed, cancel, "", user_data);
        j->offset = offset, j->done = done;
        status = fake_start(j);
    }
    fake_leave(handed);
    return status;
}
FelixStatus felix_handed_offset(const FelixHanded *handed, const FelixCancelToken *cancel,
                                FelixPublishCallback callback, void *user_data) {
    return read_answer(handed, cancel, callback, NULL, user_data);
}
FelixStatus felix_handed_done(const FelixHanded *handed, const FelixCancelToken *cancel,
                              FelixDoneCallback callback, void *user_data) {
    return read_answer(handed, cancel, NULL, callback, user_data);
}
void felix_handed_free(FelixHanded *handed) { fake_free_handle(handed); }
