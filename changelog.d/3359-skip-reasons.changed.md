- Event batches and group records now say why offsets were skipped (#3359).
  An event batch with `skipped_before` (flag `0x0800`) carries a `u8
  skip_reason` after the count, part of the 0.8 layout rather than a bit of its
  own, and a group record carries `skipped_reason` beside a non-zero
  `skipped_before`. The reasons are `removed`, `lost_in_reform` and
  `skipped_by_reform`. The broker reports a run over a re-form's gap as
  `skipped_by_reform` and every other run as `removed`. The Rust client exposes
  `Event::skip_reason` and `GroupRecord::skipped_reason`, the C API adds
  `felix_event_skip_reason` and `FelixGroupRecord.skipped_reason`, and the
  Python, Node and .NET bindings expose the same fields.
  A reader accepts a reason code it does not know and reports it as
  `unknown` (`FELIX_SKIP_UNKNOWN` in C), so a later release can add a reason
  without ending subscriptions.
