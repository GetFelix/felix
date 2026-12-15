- A Raft leader cut off from its majority no longer starts a placement
  transfer. Its peers still counted as answering for a few seconds after the
  cut, so it closed its term for a hand-over it could not flush, and the
  claims it held were redelivered. It now asks a leadership round first and,
  with no majority answering, holds the transfer (`why="unheard"`), for longer each
  round while it stays cut off (#3867).
