- The refusal for a data directory with no `controlplane_group` file now names
  the file and where it belongs (#4096). When the directory holds shard data,
  it says first to copy the file from the broker's backup or old data
  directory. Every refusal that offers wiping a data directory now says what
  the wipe loses.
