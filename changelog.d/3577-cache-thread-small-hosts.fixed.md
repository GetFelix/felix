- Raft cache groups get a thread of their own again on brokers with four to seven cores. Since stream
  group threads start at eight cores, cache groups there shared the broker runtime with every stream
  group, and lease-cache reads during bulk shard creation took over 2 s (#3577).
