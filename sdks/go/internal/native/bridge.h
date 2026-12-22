#ifndef FELIXGO_BRIDGE_H
#define FELIXGO_BRIDGE_H

#include "felix.h"

/* Why a call failed. In a callback every pointer is borrowed until it returns.
   From a felixgo_* function that returned a failure, message is malloc'd. */
typedef struct {
    FelixStatus status;
    const char *message;
    bool has_cursor;
    FelixCursorError cursor;
} felixgo_error;

/* Everything an event holds except its headers, borrowed from the event. */
typedef struct {
    const uint8_t *payload;
    size_t payload_len;
    const uint8_t *key;
    size_t key_len;
    const uint8_t *publisher;
    size_t publisher_len;
    size_t header_count;
    uint64_t offset;
    uint64_t skipped_before;
    uint64_t timestamp_micros;
    bool has_offset;
    bool has_timestamp;
    FelixSkipReason skip_reason;
} felixgo_event;

typedef struct {
    uint64_t start_offset;
    uint64_t live_offset;
    uint64_t moves;
    uint64_t reconnects;
    uint32_t queue_capacity;
    FelixCloseReason close_reason;
    bool has_start_offset;
    bool has_live_offset;
    bool has_queue_capacity;
} felixgo_subscription;

/* The functions below start the call of the same name. `call` comes back in
   the callback. It is an integer so that Go never makes a pointer of it. */

FelixStatus felixgo_connect(const char *addrs, const char *tenant_id, const char *token,
                            const char *server_name, const char *ca_file,
                            const FelixConnectOptions *options, const FelixCancelToken *cancel,
                            uintptr_t call, felixgo_error *error);

FelixStatus felixgo_publish(const FelixClient *client, const char *tenant_id, const char *ns,
                            const char *stream, const uint8_t *payload, size_t payload_len,
                            const uint8_t *key, size_t key_len, FelixAckMode ack,
                            FelixDelivery delivery, const FelixCancelToken *cancel,
                            uintptr_t call, felixgo_error *error);

FelixStatus felixgo_publish_batch(const FelixClient *client, const char *tenant_id,
                                  const char *ns, const char *stream, const uint8_t *data,
                                  const size_t *lens, size_t count, const uint8_t *key,
                                  size_t key_len, FelixAckMode ack,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error);

FelixStatus felixgo_publish_on_shard(const FelixClient *client, const char *tenant_id,
                                     const char *ns, const char *stream, uint32_t shard,
                                     const uint8_t *data, const size_t *lens, size_t count,
                                     FelixAckMode ack, const FelixCancelToken *cancel,
                                     uintptr_t call, felixgo_error *error);

/* Subscribes to [start, end) when has_end is set. */
FelixStatus felixgo_subscribe(const FelixClient *client, const char *tenant_id, const char *ns,
                              const char *stream, uint32_t shard, FelixStartKind start,
                              uint64_t start_offset, bool has_end, uint64_t end,
                              const FelixCancelToken *cancel, uintptr_t call,
                              felixgo_error *error);

FelixStatus felixgo_next(const FelixSubscription *subscription, const FelixCancelToken *cancel,
                         uintptr_t call, felixgo_error *error);

/* These finish before they return. */

FelixStatus felixgo_read_event(const FelixEvent *event, felixgo_event *out,
                               felixgo_error *error);

FelixStatus felixgo_read_header(const FelixEvent *event, size_t index, FelixHeader *out,
                                felixgo_error *error);

FelixStatus felixgo_read_subscription(const FelixSubscription *subscription,
                                      felixgo_subscription *out, felixgo_error *error);

#endif
