- A broker's copy of tenant keys keeps a key version the control plane's answer
  lacks (#3978). After a control plane restore from a backup taken before a
  rotation, shards wrapped to the newer version still open after a restart.
