- A frame store's segment roll no longer syncs the retired segment under the log's lock, so
  openraft's core no longer stalls for the length of an `fdatasync` at every roll (#3452). The new
  segment keeps a provisional name until the next flush has synced the old one, and the open keeps
  or removes a provisional segment by checking that the old one ends exactly where it begins. A
  poison waits for a rename that has already passed its poison check, so no rename comes after it.
