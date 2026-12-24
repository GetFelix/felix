- A follower of a Raft stream shard no longer serves records below a head trim the
  leader already answered. It waited for the offset the leader's read index ended at,
  but in a 0.8 cluster a trim takes no offset, so a follower that had not received the
  trim passed the check. A subscribe, resume or history read there could return the
  trimmed records instead of refusing the read as `too_old`. A follower now waits for
  the log entry itself, and so do the leader's own confirmed reads. During a rolling
  upgrade a follower redirects these reads while its leader still runs 0.8.0.
  A follower still on 0.8.0 can serve trimmed records until its broker is upgraded;
  `docs-site/src/content/docs/deployment/upgrades.md` says what to do until then.
