- A start keeps the hybrid's `copy-trust` files when any store of the data directory
  (`caches`, `groups`, `dead-letters`, `counters`, not only the root) holds hybrid shard
  data, using the same check the broker refuses such a root with. The scan runs only when
  there is a `copy-trust` file to remove. A new test drives the broker's refusal through a
  full clustered start (#2265).
