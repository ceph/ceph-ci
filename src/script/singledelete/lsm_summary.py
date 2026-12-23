#!/usr/bin/env python3
"""Sum the RocksDB statistics that lsm-stats.sh saved for every OSD, or
compare two such directories.

usage: lsm_summary.py DIR [OTHER_DIR]
"""

import glob
import json
import os
import sys

LSM = ["estimate-num-keys", "total-sst-files-size", "live-sst-files-size",
       "estimate-live-data-size", "estimate-pending-compaction-bytes",
       "sst_num_entries", "sst_num_deletions", "sst_num_range_deletions",
       "sst_raw_key_size", "sst_raw_value_size", "sst_data_size"]
COUNTERS = ["compaction_jobs", "compaction_input_records", "compaction_output_records",
            "compaction_input_deletes", "compaction_expired_deletes",
            "compaction_records_replaced", "compaction_single_delete_mismatch",
            "compaction_single_delete_fallthru", "single_delete", "single_delete_checked",
            "single_delete_violations", "key_history_probes", "key_history_poisoned"]
TICKERS = ["keys_written", "bytes_written", "flush_write_bytes", "compact_read_bytes",
           "compact_write_bytes", "compaction_key_drop_newer_entry",
           "compaction_key_drop_obsolete", "compaction_optimized_del_drop_obsolete"]
PERF = [("rocksdb", "compact"), ("rocksdb", "compact_range"),
        ("bluefs", "db_used_bytes"), ("bluefs", "bytes_written_sst"),
        ("bluefs", "bytes_written_wal"), ("bluestore", "onode_single_delete"),
        ("bluestore", "onode_sd_rewrite"), ("bluestore", "onode_sd_cleared"),
        ("bluestore", "onode_sd_probe"), ("bluestore", "onode_sd_ineligible"),
        ("bluestore", "omap_single_delete_count")]


def value(v):
    # a time counter is {avgcount, sum}: count the events
    if isinstance(v, dict):
        return v.get("avgcount", 0)
    return v


def load(d):
    tot = {}
    levels = []
    for f in sorted(glob.glob(f"{d}/osd.*.lsm.json")):
        j = json.load(open(f))
        lsm = j.get("rocksdb_lsm", j)
        t = lsm.get("totals", {})
        for k in LSM:
            tot[k] = tot.get(k, 0) + t.get(k, 0)
        for sec, names in (("counters", COUNTERS), ("tickers", TICKERS)):
            for k in names:
                tot[k] = tot.get(k, 0) + lsm.get(sec, {}).get(k, 0)
        for i, n in enumerate(t.get("files_per_level", [])):
            if len(levels) <= i:
                levels.append(0)
            levels[i] += n
    for f in sorted(glob.glob(f"{d}/osd.*.perf.json")):
        j = json.load(open(f))
        for sec, k in PERF:
            tot[f"{sec}.{k}"] = tot.get(f"{sec}.{k}", 0) + value(j.get(sec, {}).get(k, 0))
    tot["sst files per level"] = levels
    return tot


def main():
    a = load(sys.argv[1])
    if len(sys.argv) == 2:
        print(f"{os.path.basename(sys.argv[1].rstrip('/'))}, summed over the OSDs:")
        for k, v in a.items():
            print(f"  {k:40} {v}")
        return
    b = load(sys.argv[2])
    print(f"{'':40} {'A':>16} {'B':>16} {'B/A':>8}")
    for k in a:
        va, vb = a[k], b.get(k)
        if isinstance(va, list):
            print(f"{k:40} {str(va):>16} {str(vb):>16}")
            continue
        ratio = f"{vb / va:.3f}" if va and vb is not None else ""
        print(f"{k:40} {va:>16} {vb:>16} {ratio:>8}")


if __name__ == "__main__":
    main()
