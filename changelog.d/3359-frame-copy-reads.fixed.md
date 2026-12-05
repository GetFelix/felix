- A Raft copy that holds a frame log is read as frames when a re-form surveys it, when a copy is
  judged or reclaimed, and when a start checks the vouch rule (#2640). Its last entry, terms,
  membership and trim entries come from its frames, and its saved commit from `raft-committed`.
  Read as a record log, it looked empty and uncommitted (#3359).
