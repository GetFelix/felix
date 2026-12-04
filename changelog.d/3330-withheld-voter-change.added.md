- The cluster harness can hold a Raft voter change uncommitted:
  `Fault::WithholdVoter` makes the leader keep a membership entry from chosen
  members until the fault is healed. Debug and `fault-injection` builds only.
  Two tests kill the old leader and the destination inside a seat move's
  voter change and check that no member missing acknowledged records leads,
  no acknowledged record is lost, and both brokers rejoin (#3330).
