#!/bin/bash
# Sum the RocksDB single delete counters over this cluster's OSDs; fail on any
# contract violation, or if no single delete was issued at all.
set -e
min_sd=${1:-1}
out=${VSTART_DEST:-$PWD}/sd-counters
mkdir -p "$out"
total_sd=0 total_viol=0 total_checked=0
for i in $(bin/ceph osd ls); do
  bin/ceph tell osd.$i perf dump rocksdb > "$out/osd.$i.perf.json"
  bin/ceph tell osd.$i dump_objectstore_lsm_stats > "$out/osd.$i.lsm.json" || true
  read sd viol checked < <(python3 -c '
import json, sys
r = json.load(open(sys.argv[1]))["rocksdb"]
print(r["single_delete"], r["single_delete_violations"], r["single_delete_checked"])' "$out/osd.$i.perf.json")
  echo "osd.$i single_delete=$sd checked=$checked violations=$viol"
  total_sd=$((total_sd + sd)) total_viol=$((total_viol + viol)) total_checked=$((total_checked + checked))
done
echo "total single_delete=$total_sd checked=$total_checked violations=$total_viol"
[ "$total_viol" -eq 0 ] && [ "$total_sd" -ge "$min_sd" ]
