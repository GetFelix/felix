- A Raft member answers which term its shard is served in, and only after the
  broker has brought the stream to the committed tail (#3829). The engine's
  `WriteFence` is replaced by `TermHook` (`term_starting`, `term_ended`,
  `handing_over`): a term is served once `term_starting` answers, and closes
  before `term_ended` is called. `EngineHost`, `Host` and `WriteFence::quiesced`
  are gone.
