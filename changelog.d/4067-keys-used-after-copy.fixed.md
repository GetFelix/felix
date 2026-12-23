- A broker uses a new tenant key only once its own copy of the keys holds it
  (#4067). Before, a shard created between taking the key and writing the copy
  could stay unreadable on that broker after a crash or a failed write: until
  the control plane answered or, if it had been restored from a backup older
  than the key, until the key was recovered from another broker's copy. While
  the copy cannot be written, rotated tenants stay on their older key, tenant
  key versions superseded meanwhile cannot be retired, and a tenant's first key
  waits: its new shards are refused, and so are its plaintext shards if they
  open again. The new gauge `felix_tenant_keys_copy_unwritten` is 1 then, and
  the logged reason for a refused shard says so instead of blaming the control
  plane.
