- A broker refuses to start when `FELIX_DURABLE_OFFLOAD_DIR` is set. Shards on
  Raft cannot offload segments yet, and earlier 0.8 previews ignored the
  setting while retention deleted segments that had never been copied. Unset it
  to start. Copies that 0.7 made stay where they are.
