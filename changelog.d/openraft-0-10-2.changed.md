- openraft is 0.10.2, for its idle-member memory fixes: no runtime-stats
  histograms when the feature is off (openraft#2487, #2467), engine and
  responder queues that start empty (#2440), and smaller channel blocks
  (#2493, #2494, #2495). An idle 1,500-shard broker drops from about 897 to
  664 MB.
