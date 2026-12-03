- With `FELIX_ACK_ON_COMMIT=0`, the docs now say that an ack can arrive before
  the record is readable, so a read from that offset right after the ack may not
  find it yet (#3371).
