#!/bin/bash
# Sum the RocksDB single delete counters over this cluster's OSDs.
# check-sd-counters.sh MIN_SD          fail on any contract violation, or if
#                                      fewer than MIN_SD single deletes ran
# check-sd-counters.sh --violations    pass only if the checker saw violations
#                                      (a mode known to break the contract)
set -e
expect_violations=0
min_sd=1
if [ "$1" = "--violations" ]; then
  expect_violations=1
  min_sd=0
elif [ -n "$1" ]; then
  min_sd=$1
fi
out=${VSTART_DEST:-$PWD}/sd-counters
mkdir -p "$out"
total_sd=0 total_viol=0 total_checked=0 total_onode_sd=0 total_probe=0
for i in $(bin/ceph osd ls); do
  bin/ceph tell osd.$i perf dump > "$out/osd.$i.perf.json"
  bin/ceph tell osd.$i dump_objectstore_lsm_stats > "$out/osd.$i.lsm.json" || true
  read sd viol checked onode_sd probe < <(python3 -c '
import json, sys
p = json.load(open(sys.argv[1]))
r, b = p["rocksdb"], p["bluestore"]
print(r["single_delete"], r["single_delete_violations"], r["single_delete_checked"],
      b.get("onode_single_delete", 0), b.get("onode_sd_probe", 0))' "$out/osd.$i.perf.json")
  echo "osd.$i single_delete=$sd checked=$checked violations=$viol onode_single_delete=$onode_sd onode_probes=$probe"
  total_sd=$((total_sd + sd)) total_viol=$((total_viol + viol)) total_checked=$((total_checked + checked))
  total_onode_sd=$((total_onode_sd + onode_sd)) total_probe=$((total_probe + probe))
done
echo "total single_delete=$total_sd checked=$total_checked violations=$total_viol onode_single_delete=$total_onode_sd onode_probes=$total_probe"
if [ $expect_violations = 1 ]; then
  [ "$total_viol" -gt 0 ]
else
  [ "$total_viol" -eq 0 ] && [ "$total_sd" -ge "$min_sd" ]
fi
