- The broker turns transparent huge pages off for its allocator at start-up. At 1,500 idle
  RF 3 shards on three brokers, resident memory per broker was 919 MB with them on and 610 MB
  without. Set `MIMALLOC_ALLOW_THP=1` to keep them on.
