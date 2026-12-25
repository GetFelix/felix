- The client treats `revoked` in answer to a sign-in as a refusal of the token
  (#4182): it asks the token source for a new one, retries once, and otherwise
  returns `AuthError`. It said that no broker answered.
