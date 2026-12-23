- **Brokers report append metrics again.** `felix_storage_append_records_total`,
  `felix_storage_append_bytes_total` and `felix_storage_append_batch_records`
  stayed at zero on a broker whose streams are on Raft. They count again, on
  every replica.
