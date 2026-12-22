#!/usr/bin/env bash
#
# EC direct reads that the OSD trims to zero length, and reads that are sent to a
# shard that is not the primary.
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU Library Public License as published by
# the Free Software Foundation; either version 2, or (at your option)
# any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU Library Public License for more details.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7189" # git grep '\<7189\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# An OSD that crashed while serving the client's ops, as told by its log
function osd_crashes() {
    local dir=$1
    grep -E 'FAILED ceph_assert|Caught signal' $dir/osd.*.log
}

# Starts three OSDs, runs the tests of a program that match the filter, and
# checks that all OSDs are still up
function run_api_test() {
    local dir=$1
    local program=$2
    local filter=$3

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id --osd-heartbeat-interval=1 || return 1
    done
    wait_for_osd up 0 || return 1
    wait_for_osd up 1 || return 1
    wait_for_osd up 2 || return 1
    # An OSD can use the lease of a primary only after they have exchanged pings
    sleep 3

    # The test connects with CEPH_ARGS, but it must read a config file
    touch $dir/client.conf
    local ret=0
    CEPH_CONF=$dir/client.conf timeout 600 $program \
        --gtest_filter="$filter" || ret=1

    if osd_crashes $dir ; then
        echo "FAIL: an OSD crashed in $program $filter"
        grep -B2 -A12 -E 'FAILED ceph_assert|Caught signal' $dir/osd.*.log | head -60
        return 1
    fi
    test "$(ceph osd stat -f json | jq '.num_up_osds')" = 3 || return 1
    return $ret
}

# A direct sparse read of an empty object, or one that starts at the end of
# the object, is trimmed to zero length on the OSD. The OSD used to assert
# in interval_set::range_start() under do_sparse_read()
# (https://tracker.ceph.com/issues/83048).
#
# The reads are sent by the LibRadosSplitOpECPP.SparseRead* tests. They
# cannot tell that the OSD crashed: the client resends the read once the OSD
# is marked down, and gets the right (empty) answer from another OSD. Hence
# the OSD logs and the OSD map are checked here.
function TEST_direct_sparse_read_trimmed_to_zero() {
    local dir=$1

    run_api_test $dir ceph_test_rados_api_split_op_pp \
        '*LibRadosSplitOpECPP.SparseRead*' || return 1
}

# A shard that is not the primary serves only direct reads of its own data, and
# sends all others back
function plain_read_of_shard() {
    local dir=$1
    local pool_type=$2

    run_api_test $dir ceph_test_rados_api_ec_shard_read_pp \
        "*PlainRead*/$pool_type" || return 1

    # Two shards got eleven ops with two flags each. A shard without a lease
    # sends them back as well, so check that this was the reason.
    local num
    for i in $(seq 1 10) ; do
        num=$(cat $dir/osd.*.log | \
            grep -c "op must be processed by primary, returning EAGAIN")
        test $num -ge 44 && return 0
        sleep 1
    done
    echo "FAIL: only $num of 44 reads were sent back because of the shard"
    return 1
}

function TEST_plain_read_of_shard_fast_ec() {
    local dir=$1

    plain_read_of_shard $dir FastEC || return 1
}

function TEST_plain_read_of_shard_legacy_ec() {
    local dir=$1

    plain_read_of_shard $dir LegacyEC || return 1
}

function TEST_direct_read_of_shard() {
    local dir=$1

    run_api_test $dir ceph_test_rados_api_ec_shard_read_pp \
        '*.DirectRead/FastEC' || return 1
}

main test-erasure-direct-read "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh test-erasure-direct-read.sh"
# End:
