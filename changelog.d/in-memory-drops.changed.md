- felix-client ends an in-memory stream subscription with `SubscriptionDropped`
  when its own queue drops an event, as it already ended a durable one with
  `SubscriptionLagged`. Before, the event was skipped without a word. A reader
  that wants the old behavior uses the `Block` queue policy or subscribes again
  when the subscription ends. The Python, TypeScript, C and C# clients are
  built on felix-client and behave the same, raising their generic error.
