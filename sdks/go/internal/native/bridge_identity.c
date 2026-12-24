#include "_cgo_export.h"
#include "bridge.h"

static void on_client(void *call, FelixStatus status, const char *message, FelixClient *client) {
    felixgo_error error = felixgo_finished(status, message);
    felixgoOnConnect((uintptr_t)call, &error, client);
}
static void on_token_fetch(void *tokens, FelixTokenReply *reply) {
    felixgoOnTokenFetch((uintptr_t)tokens, reply);
}
static void on_token_release(void *tokens) { felixgoOnTokenRelease((uintptr_t)tokens); }

FelixStatus felixgo_connect(const char *addrs, const char *tenant_id, const char *token,
                            const char *server_name, const char *ca_file,
                            const FelixConnectOptions *options, uintptr_t tokens,
                            const FelixCancelToken *cancel, uintptr_t call, felixgo_error *error) {
    FelixConnectOptions with = *options;
    if (tokens) {
        with.token_fetch = on_token_fetch;
        with.token_user_data = (void *)tokens;
        with.token_release = on_token_release;
    }
    return felixgo_started(felix_client_connect_with(addrs, tenant_id, token, server_name, ca_file,
                                                     &with, cancel, on_client, (void *)call),
                           error);
}

FelixStatus felixgo_with_identity(const FelixClient *client, const char *tenant_id,
                                  const char *token, uintptr_t tokens,
                                  const FelixCancelToken *cancel, uintptr_t call,
                                  felixgo_error *error) {
    FelixStatus status =
        tokens ? felix_client_with_identity_provider(client, tenant_id, token, on_token_fetch,
                                                     (void *)tokens, on_token_release, cancel,
                                                     on_client, (void *)call)
               : felix_client_with_identity(client, tenant_id, token, cancel, on_client,
                                            (void *)call);
    return felixgo_started(status, error);
}
