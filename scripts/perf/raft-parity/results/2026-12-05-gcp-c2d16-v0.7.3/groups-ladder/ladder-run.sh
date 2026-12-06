#!/bin/bash
# groups-per-broker ladder with the checked-in gate-groups-cell.sh, one trial at a time on one box.
set -uo pipefail
cd /mnt/build/lad/head
sudo prlimit --pid $$ --nofile=1048576:1048576
ulimit -n 1048576
export FELIX_TEST_TIMEOUT_SCALE=10 UP_LOG_DIR=/mnt/build/ladder-out/up-logs
mkdir -p /mnt/build/ladder-out/cells
echo "open files $(ulimit -n); mem $(awk '/MemTotal/{print $2/1024" MB"}' /proc/meminfo); cpus $(nproc); head $(git rev-parse --short HEAD); base $(git -C /mnt/build/lad/baseline rev-parse --short HEAD)"
run() { # side size kill
  local side=$1 size=$2 kill=$3 eng= ref
  [ $side = head ] && eng=raft
  ref=$(git -C /mnt/build/lad/$([ $side = head ] && echo head || echo baseline) rev-parse --short HEAD)
  echo "== $side $size kill=$kill $(date -u +%T)"
  ENGINE=$eng REF=$ref scripts/ci/gate-groups-cell.sh /mnt/build/felix-gate/$side $side $size 600 60 $kill /mnt/build/ladder-out/cells/$side-$size.json || echo "FAILED $side $size"
}
for size in 100 250 500 1000 2000 4000; do
  k=0; { [ $size = 1000 ] || [ $size = 4000 ]; } && k=1
  run head $size $k
  case $size in 250|1000|4000) run baseline $size 0;; esac
done
run head 5000 0
echo LADDER_DONE $(date -u +%T)
