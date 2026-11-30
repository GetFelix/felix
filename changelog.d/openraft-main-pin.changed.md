- openraft is pinned to upstream commit `f74c1f80` instead of the 0.10.1
  release, for its idle-member memory fixes: no runtime-stats histograms
  when the feature is off (openraft#2487, #2467), engine and responder queues
  that start empty (#2440), and smaller channel blocks (#2493, #2494, #2495).
  Felix moves back to a release once one carries them.
