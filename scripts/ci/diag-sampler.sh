#!/usr/bin/env bash
# Diag only: sample host pressure once a second until killed.
#   diag-sampler.sh <out dir>
out=${1:?out dir}; mkdir -p "$out"
: > "$out/host.tsv"
while :; do
  t=$(date +%s.%N)
  psi=""
  for k in io cpu memory; do
    # some avg10, some total, full avg10, full total (cpu has no full line)
    s=$(awk '/^some/{split($2,a,"=");split($5,b,"=");printf "%s %s",a[2],b[2]}' /proc/pressure/$k 2>/dev/null)
    f=$(awk '/^full/{split($2,a,"=");split($5,b,"=");printf "%s %s",a[2],b[2]}' /proc/pressure/$k 2>/dev/null)
    psi="$psi ${s:-0 0} ${f:-0 0}"
  done
  # cpu line: user nice system idle iowait irq softirq steal
  cpu=$(awk '/^cpu /{tot=0;for(i=2;i<=NF;i++)tot+=$i;print $9, tot}' /proc/stat)
  rss=$(ps -eo rss,comm | awk '$2=="felix-broker"{s+=$1}END{print s+0}')
  echo "$t$psi $cpu $rss" >> "$out/host.tsv"
  sleep 1
done
