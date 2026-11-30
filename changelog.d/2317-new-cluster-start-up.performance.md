- A new Raft cluster of thousands of shards reaches its first leaders and its
  placed leaders sooner (#2317). Brokers send their copy id reports as fast as
  the control plane answers them, instead of 32 per broker per second, and a
  broker runs up to 16 placement hand-overs at once and starts up to 50 a
  second, up from 2 and 5.
