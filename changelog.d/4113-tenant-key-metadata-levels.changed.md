- The control plane's tenant key commands moved up one metadata level, to 65
  through 68, because release 0.8.0 uses level 64 for a re-form's target
  (#4113). This affects only clusters that ran a development build from `main`
  and whose control-plane metadata had reached level 64 or above. That metadata
  is not supported by this build: create the control plane's metadata again, even
  if a member starts. A member refuses to start, and says so, when its snapshot
  holds tenant keys under a metadata level lower than they now need, but not
  every old snapshot can be told apart. No release used these levels for tenant keys.
