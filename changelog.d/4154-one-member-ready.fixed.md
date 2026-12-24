- A control plane with one Raft member stays ready (#4154). It answered 503 on
  `/ready` and `/v1/system/ready` from about 5 seconds after it took the lead, so
  its container never became healthy and nothing that waits for it started.
