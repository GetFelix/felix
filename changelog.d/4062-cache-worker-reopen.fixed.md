- One failed reopen no longer stops a client's cache worker for good (#4062). It
  tries again with a backoff for as long as its connection lives, and each try is
  bounded by the connect timeout. Meanwhile the client's other cache streams take
  its requests. With none open, a request fails within about a second and the
  error says nothing was sent. A write already sent when the stream ended still
  reports an unknown outcome.
