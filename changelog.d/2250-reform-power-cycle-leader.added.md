A cluster test cuts the power of a relaxed Raft leader and one follower, re-forms the shard, and checks that the re-form loses only records no disk holds and gives out no offset again (#2250).
