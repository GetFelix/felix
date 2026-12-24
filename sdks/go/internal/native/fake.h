//go:build felixfake

/* A stand-in for libfelix, for testing the cgo boundary without a broker.
   `go test -tags felixfake` links it instead. Like the library it runs one
   callback per accepted call on one of two threads, which every call shares, so
   a callback that blocks stops everything. It aborts when a caller breaks the
   ABI: a freed handle used, a handle freed under a call, a double free. */
#ifndef FELIXGO_FAKE_H
#define FELIXGO_FAKE_H

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

#include "felix.h"

/* How many objects the fake has handed out or still uses. */
int felixfake_live(void);

/* What the last felix_client_connect_with was given. The options' own strings
   are gone once it returns, so they are copied beside them. */
typedef struct {
    FelixConnectOptions options;
    char addrs[64], tenant_id[64], token[64], server_name[64], ca_file[64];
    char client_cert_file[64], client_key_file[64];
} felixfake_connect;
felixfake_connect felixfake_last_connect(void);

/* Reference counted. The memory is never returned, so that a use after free is
   caught rather than being undefined. */
typedef struct {
    atomic_int refs, inside;
    atomic_bool freed, cancelled;
} fake_object;

/* A call being worked on. `step` does what it can and returns whether the call
   is finished; a call that has to wait returns false and is stepped again. */
typedef struct fake_job {
    bool (*step)(struct fake_job *);
    void *user_data;
    fake_object *handle, *token;
    char name[64]; /* The stream, cache or address the call is on. */
    struct fake_job *next;
} fake_job;

void fake_die(const char *what);
void *fake_alloc(size_t size); /* Zeroed. */
void *fake_copy(const void *data, size_t len); /* Never null; one byte longer, zero. */

void *fake_object_new(size_t size); /* A struct that starts with a fake_object. */
void fake_release(void *object);
void fake_enter(const void *handle); /* Brackets every use of a handle... */
void fake_leave(const void *handle); /* ...so that a racing free is seen. */
void fake_free_handle(void *handle);

/* A struct that starts with a fake_job, holding `handle` and `cancel`. */
void *fake_job_new(size_t size, bool (*step)(fake_job *), const void *handle,
                   const FelixCancelToken *cancel, const char *name, void *user_data);
FelixStatus fake_start(void *job);
bool fake_cancelled(const fake_job *job);
int64_t fake_now_us(void);

/* How a call ends by the name it is on. Returns false while it has to wait. A
   write cancelled while it waits is FELIX_STATUS_OUTCOME_UNKNOWN. Sets the
   thread's error details, which fake_clear drops after the callback. */
bool fake_outcome(const fake_job *job, bool write, FelixStatus *status, const char **message);
void fake_clear(void);
void fake_set_lag(uint64_t resume_from);
void fake_set_loss(const FelixShardLoss *loss);
void fake_set_broker(const FelixBrokerError *broker);
/* The refusal of each record of a batch, borrowed until the callback returns.
   One without a code is none. */
void fake_set_records(const FelixBrokerError *records, size_t count);
void fake_set_cursor(const FelixCursorError *cursor);
void fake_set_shard(uint32_t shard);
void fake_set_write_cancelled(void);
void felixfake_set_version(const char *version);

FelixStatus fake_ok(void);
FelixStatus fake_refuse(const char *message);

/* One lock for all the state below the calls. */
void fake_lock(void);
void fake_unlock(void);

#endif
