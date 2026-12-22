#!/usr/bin/env bash
#
# Runs the I/O sequences of ceph_test_rados_io_sequence on erasure coded pools
# while reads of a shard fail and writes are cut short, and checks the parity.
# A write that is cut short takes an OSD down, so do not run this together with
# a thrasher. It needs at least 4 OSDs: the tool makes the pools, with k=2 m=2.

set -ex

for options in "" "--disable_pool_ec_optimizations"; do
    ceph_test_rados_io_sequence --testrecovery --checkconsistency \
        --km 2,2 --sequence 0,25 $options
done
