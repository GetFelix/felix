- A broker uses a new tenant key only once its own copy of the keys holds it
  (#4067). Before, a shard created between taking the key and writing the copy
  could stay unreadable after a crash or a failed write: until the control
  plane answered, or for good if the control plane had been restored from a
  backup older than the key. While the copy cannot be written, rotated tenants
  stay on their older key, a tenant's first key waits, and tenant key versions
  superseded meanwhile cannot be retired. The new gauge
  `felix_tenant_keys_copy_unwritten` is 1 then.
