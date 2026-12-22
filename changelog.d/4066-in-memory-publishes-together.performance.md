- Publishes queued on an in-memory stream's shard are written together and
  answered together, as a durable stream's already were (#4066). Sending small
  messages one at a time from many clients that share an identity takes less
  broker CPU per message.
