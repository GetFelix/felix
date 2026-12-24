- Python: Ctrl+C now interrupts a blocking `Client` call, which raises
  `KeyboardInterrupt` (#4132). The next `group_poll` picks up an interrupted
  one, an interrupted `handed.offset()` can be read again, and an interrupted
  `producer.close()` carries on.
