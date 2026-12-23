- C ABI and C#: some failures have a new status (#4046). Code that matches on the
  old one needs a change.
  - A range that falls behind is `FELIX_STATUS_LAGGED`, with the first dropped
    offset from `felix_last_lag_error` (`FelixException.ResumeFrom` in C#). It was
    `FELIX_STATUS_ERROR`.
  - A drop on an in-memory stream is `FELIX_STATUS_DROPPED`. It was
    `FELIX_STATUS_ERROR`.
  - A broker name that does not resolve at connect is `FELIX_STATUS_CONNECTION`,
    which is worth retrying. It was `FELIX_STATUS_INVALID_ARGUMENT`.
  - After a range or an in-memory subscription fails, its close reason is
    `FELIX_CLOSE_FAILED`. It was `FELIX_CLOSE_ENDED`, which read as a normal end.
    In C#, enumerating such a subscription again throws instead of ending.
