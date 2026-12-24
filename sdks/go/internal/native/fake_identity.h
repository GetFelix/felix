//go:build felixfake

/* Token providers, and the clients that use them. */
#ifndef FELIXGO_FAKE_IDENTITY_H
#define FELIXGO_FAKE_IDENTITY_H

#include "fake.h"

/* Counted by the clients, and what was opened from them, that can still need a
   token. The provider is released after the last of them and the last answer. */
typedef struct fake_tokens fake_tokens;
fake_tokens *fake_tokens_hold(fake_tokens *tokens);
void fake_tokens_drop(fake_tokens *tokens);

/* Asks for a token on the first call with *reply null. Returns false until it is
   answered, and then what came back. A token with "refused" in it is refused. */
bool fake_token(fake_tokens *tokens, const FelixTokenReply **reply, FelixStatus *status,
                const char **message);
bool fake_refused(const char *token, FelixStatus *status, const char **message);

/* Who a client acts as: "tenant/token". */
FelixClient *fake_client_new(const char *who, fake_tokens *own, fake_tokens *shared);
fake_tokens *fake_client_tokens(const FelixClient *client, bool own);

#endif
