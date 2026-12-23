- A broker refuses to start when `FELIX_DURABLE_OFFLOAD_DIR` is set. Shards on
  Raft cannot offload segments yet (#2285), and earlier builds ignored the
  setting while retention deleted segments that had never been copied. Unset it
  to start. Copies that 0.7 made stay where they are.
