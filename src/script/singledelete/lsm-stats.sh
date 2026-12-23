#!/bin/bash
# Save every OSD's RocksDB LSM statistics and perf counters under
# $VSTART_DEST/lsm-stats/PHASE and print their sum.
#   lsm-stats.sh PHASE [--compact]   --compact first compacts every OSD
set -e
phase=$1
out=${VSTART_DEST:-$PWD}/lsm-stats/$phase
mkdir -p "$out"
if [ "$2" = --compact ]; then
  start=$(date +%s)
  for i in $(bin/ceph osd ls); do bin/ceph tell osd.$i compact > /dev/null; done
  echo "compacted every OSD in $(( $(date +%s) - start ))s"
fi
for i in $(bin/ceph osd ls); do
  bin/ceph tell osd.$i dump_objectstore_lsm_stats > "$out/osd.$i.lsm.json"
  bin/ceph tell osd.$i perf dump > "$out/osd.$i.perf.json"
done
bin/ceph osd df -f json > "$out/osd-df.json"
date -u +%FT%TZ > "$out/time"
python3 "$(dirname "$0")/lsm_summary.py" "$out" | tee "$out/summary.txt"
