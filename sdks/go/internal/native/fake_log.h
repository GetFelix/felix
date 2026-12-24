//go:build felixfake

/* The logs that streams, their groups and commits share. */
#ifndef FELIXGO_FAKE_LOG_H
#define FELIXGO_FAKE_LOG_H

#include "fake.h"

typedef struct { uint8_t *data; size_t len; } fake_record;
typedef struct {
    fake_record *records;
    uint64_t len, cap;
    uint64_t oldest; /* A trim removed the ones below, and left `note`. */
    fake_record note;
} fake_log;

/* Streams whose name starts with "wide" have three shards, the others one. */
uint32_t fake_shards(const char *stream);
uint32_t fake_shard_of(const char *stream, const uint8_t *key, size_t key_len);

/* Call these with fake_lock held. */
fake_log *fake_log_of(const char *stream, uint32_t shard);
uint64_t fake_append(fake_log *log, const void *data, size_t len);

#endif
