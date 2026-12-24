- A broker watches the free space on its data volume. Below 5% of the volume or
  5 GiB, whichever is smaller, it logs a warning and sets the new
  `felix_storage_disk_low` gauge to 1. With the new `FELIX_DISK_RESERVE_BYTES`
  set it also refuses new data on the shards it leads while less than that is
  free, and group polls once half of it is gone, instead of filling the disk and
  stopping. QUIC clients get `overloaded` with reason `disk_low`, Kafka producers
  `KAFKA_STORAGE_ERROR` and MQTT 5 clients `PUBACK` 0x97. Refusals are counted in
  `felix_tenant_storage_refused_total`. By default nothing is refused; a later
  release will refuse by default (#2804).
- The new `storage_refusals` fleet feature lets a broker tell another why it
  refused a forwarded write. A new cluster finalizes it at once and an upgraded
  one leaves it to the operator (#2804).
