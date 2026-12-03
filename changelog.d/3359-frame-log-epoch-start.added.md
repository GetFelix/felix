- The Raft frame log takes a re-form epoch's first entry past its base, at an epoch start named
  from the copy's `raft-epoch` file, with no gap segment. A reopen accepts the same jump and no
  other, and refuses a frame inside a segment that is not at its derived offset (#3359).
