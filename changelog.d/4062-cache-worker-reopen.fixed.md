- A cache stream that fails no longer stops its worker in the client for good
  (#4062). The worker opens another, trying again with a backoff for as long as
  its connection lives, and each try is bounded by the connect timeout.
  Meanwhile the client's other cache streams take its requests. With none open,
  a request fails within about a second and the error says nothing was sent. A
  request already sent when its stream ended still fails and is not sent again.
