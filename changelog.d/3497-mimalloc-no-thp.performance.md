- The broker turns transparent huge pages off for its allocator at start-up. With 1,500 idle
  RF 3 shards on each of three brokers, resident memory was 889 MB per broker with them on
  and 602 MB with them off, for about 3% more idle CPU. Set `MIMALLOC_ALLOW_THP=1` to keep
  them on.
