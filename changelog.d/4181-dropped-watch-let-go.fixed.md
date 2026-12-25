- A cache watch or subscription that a client drops ends on the broker at once
  (#4181). On a cache or stream nobody wrote to, it stayed until the next
  write, holding its place in the connection's subscription limit, and closing
  the connection did not end it either. For a subscription the client has to be
  this version too: before, it kept reading a dropped one until the next record.
