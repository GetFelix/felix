- Python: Ctrl+C now interrupts a blocking `Client` call, which raises
  `KeyboardInterrupt` (#4132). An interrupted or cancelled `group_poll` hands
  back the records it claims, an interrupted `handed.offset()` can be read again,
  and an interrupted `producer.close()` carries on.
