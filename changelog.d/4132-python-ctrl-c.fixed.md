- Python: Ctrl+C now interrupts a blocking `Client` call, which raises
  `KeyboardInterrupt` (#4132). An event or cache change that arrives with the
  signal is returned by the next read. An interrupted `group_poll` can still
  claim a record, which is held until its visibility timeout and uses one
  delivery attempt. An interrupted `handed.offset()` can be read again, and an
  interrupted `producer.close()` carries on.
