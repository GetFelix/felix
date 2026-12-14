- The hybrid's consumer-group stores are gone: `GroupReader`,
  `ConsumerGroups`, `DeadLetters` and `Broker::with_consumer_groups` (#3833).
  `Broker::with_group_settings` carries the visibility timeout, attempt bound
  and in-flight cap. A broker no longer opens `groups/` or `dead-letters/`
  under its data directory, and starts on one that still has them. A backup
  point that names `group_cursors` or `group_dead_letters` still restores; those
  keys are ignored.
