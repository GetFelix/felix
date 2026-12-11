- An MQTT QoS 1 message sent through a Raft follower while its leader dies is no
  longer refused `not_owner`. A forward the dead or not yet open leader could not
  take, with nothing written, now waits for the next leader within the forward
  budget, as a group with no leader here already did.
