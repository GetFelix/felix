//go:build felixfake

#include "fake_identity.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct fake_tokens {
    fake_object o;
    FelixTokenFetch fetch;
    FelixTokenRelease release;
    void *user_data;
    int holders, open; /* Replies that have not been answered. */
    bool released;
};
struct FelixTokenReply {
    fake_tokens *tokens;
    bool answered;
    char *token, *problem;
};

static fake_tokens *tokens_new(FelixTokenFetch fetch, void *user_data, FelixTokenRelease release) {
    fake_tokens *t = fake_object_new(sizeof *t);
    t->fetch = fetch, t->user_data = user_data, t->release = release, t->holders = 1;
    return t;
}
fake_tokens *fake_tokens_hold(fake_tokens *t) {
    fake_lock();
    if (t) t->holders++;
    fake_unlock();
    return t;
}
static void release_if_done(fake_tokens *t) {
    fake_lock();
    bool done = !t->holders && !t->open && !t->released;
    if (done) t->released = true;
    fake_unlock();
    if (!done) return;
    t->release(t->user_data);
    fake_release(t);
}
void fake_tokens_drop(fake_tokens *t) {
    if (!t) return;
    fake_lock();
    t->holders--;
    fake_unlock();
    release_if_done(t);
}

bool fake_refused(const char *token, FelixStatus *status, const char **message) {
    if (!strstr(token, "refused")) return false;
    *status = FELIX_STATUS_AUTH;
    *message = "the broker refused the token";
    return true;
}
bool fake_token(fake_tokens *t, const FelixTokenReply **reply, FelixStatus *status,
                const char **message) {
    if (!*reply) {
        /* As in the library, no fetch starts once the client is freed. */
        fake_lock();
        bool freed = !t->holders;
        if (!freed) t->open++;
        fake_unlock();
        if (freed) {
            *status = FELIX_STATUS_CANCELLED;
            return true;
        }
        FelixTokenReply *r = fake_alloc(sizeof *r);
        r->tokens = t;
        *reply = r;
        t->fetch(t->user_data, r);
        return false;
    }
    fake_lock();
    bool answered = (*reply)->answered;
    fake_unlock();
    if (!answered) return false;
    if ((*reply)->problem) {
        *status = FELIX_STATUS_AUTH;
        *message = (*reply)->problem;
    } else {
        fake_refused((*reply)->token, status, message);
    }
    return true;
}
/* Replies are never freed, so that a second answer is caught. */
static FelixStatus answer(const FelixTokenReply *reply, const char *token, const char *problem) {
    FelixTokenReply *r = (FelixTokenReply *)reply;
    const char *text = token ? token : problem;
    for (const char *c = text; *c; c++)
        if (*c == '\xff') return fake_refuse("the text is not UTF-8");
    if (token && !*token) return fake_refuse("token is empty");
    fake_lock();
    if (r->answered) fake_die("a token reply was answered twice");
    if (token) r->token = fake_copy(token, strlen(token));
    else r->problem = fake_copy(problem, strlen(problem));
    r->answered = true;
    r->tokens->open--;
    fake_unlock();
    release_if_done(r->tokens);
    return fake_ok();
}
FelixStatus felix_token_reply_ok(const FelixTokenReply *reply, const char *token) {
    return answer(reply, token, NULL);
}
FelixStatus felix_token_reply_err(const FelixTokenReply *reply, const char *message) {
    return answer(reply, NULL, message);
}

/* Connecting, and acting as someone else. The address says how it goes, as in
   fake_outcome. Without a first token the provider is asked for one. */

typedef struct {
    fake_job job;
    char *tenant, *token;
    fake_tokens *own, *shared;
    const FelixTokenReply *reply;
    FelixConnectCallback callback;
} client_job;

static bool client_step(fake_job *job) {
    client_job *j = (client_job *)job;
    FelixStatus status = FELIX_STATUS_OK;
    const char *message = NULL;
    if (fake_cancelled(job)) status = FELIX_STATUS_CANCELLED;
    else if (*j->token) fake_refused(j->token, &status, &message);
    else if (!fake_token(j->own, &j->reply, &status, &message)) return false;
    if (status == FELIX_STATUS_OK && !fake_outcome(job, false, &status, &message)) return false;
    FelixClient *client = NULL;
    if (status == FELIX_STATUS_OK) {
        char who[128];
        snprintf(who, sizeof who, "%s/%s", j->tenant, *j->token ? j->token : j->reply->token);
        client = fake_client_new(who, j->own, j->shared);
    } else {
        fake_tokens_drop(j->own);
        fake_tokens_drop(j->shared);
    }
    j->callback(job->user_data, status, message, client);
    free(j->tenant), free(j->token);
    return true;
}
static FelixStatus start_client(const FelixClient *parent, const char *name, const char *tenant,
                                const char *token, fake_tokens *own,
                                const FelixCancelToken *cancel, FelixConnectCallback callback,
                                void *user_data) {
    client_job *j = fake_job_new(sizeof *j, client_step, parent, cancel, name, user_data);
    j->tenant = fake_copy(tenant, strlen(tenant));
    j->token = fake_copy(token ? token : "", token ? strlen(token) : 0);
    j->own = own;
    j->shared = parent ? fake_tokens_hold(fake_client_tokens(parent, false)) : NULL;
    j->callback = callback;
    return fake_start(j);
}
static felixfake_connect last_connect;
felixfake_connect felixfake_last_connect(void) {
    fake_lock();
    felixfake_connect last = last_connect;
    fake_unlock();
    return last;
}
static void keep_text(char out[64], const char *text) {
    snprintf(out, 64, "%s", text ? text : "");
}
FelixStatus felix_client_connect_with(const char *addrs, const char *tenant_id, const char *token,
                                      const char *server_name, const char *ca_file,
                                      const FelixConnectOptions *options,
                                      const FelixCancelToken *cancel, FelixConnectCallback callback,
                                      void *user_data) {
    if (!addrs || !tenant_id || !(token || options->token_fetch))
        return fake_refuse("an argument is null");
    if (options->size != sizeof *options) return fake_refuse("options.size is wrong");
    fake_lock();
    last_connect.options = *options;
    keep_text(last_connect.addrs, addrs);
    keep_text(last_connect.tenant_id, tenant_id);
    keep_text(last_connect.token, token);
    keep_text(last_connect.server_name, server_name);
    keep_text(last_connect.ca_file, ca_file);
    keep_text(last_connect.client_cert_file, options->client_cert_file);
    keep_text(last_connect.client_key_file, options->client_key_file);
    fake_unlock();
    if (!strcmp(addrs, "refused")) return fake_refuse("the fake refuses this address");
    fake_tokens *own = options->token_fetch ? tokens_new(options->token_fetch, options->token_user_data,
                                                         options->token_release)
                                            : NULL;
    return start_client(NULL, addrs, tenant_id, token, own, cancel, callback, user_data);
}
FelixStatus felix_client_with_identity(const FelixClient *client, const char *tenant_id,
                                       const char *token, const FelixCancelToken *cancel,
                                       FelixConnectCallback callback, void *user_data) {
    fake_enter(client);
    FelixStatus status = start_client(client, "", tenant_id, token, NULL, cancel, callback, user_data);
    fake_leave(client);
    return status;
}
FelixStatus felix_client_with_identity_provider(const FelixClient *client, const char *tenant_id,
                                                const char *token, FelixTokenFetch token_fetch,
                                                void *token_user_data,
                                                FelixTokenRelease token_release,
                                                const FelixCancelToken *cancel,
                                                FelixConnectCallback callback, void *user_data) {
    fake_enter(client);
    fake_tokens *own = tokens_new(token_fetch, token_user_data, token_release);
    FelixStatus status = start_client(client, "", tenant_id, token, own, cancel, callback, user_data);
    fake_leave(client);
    return status;
}
