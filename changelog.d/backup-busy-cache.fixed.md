- A live backup of a busy cache can be restored (#4014). Taking a backup point
  holds cache snapshots back for ten minutes, so the copy still reaches below
  the point. The caches' logs grow by what is written in that time.
