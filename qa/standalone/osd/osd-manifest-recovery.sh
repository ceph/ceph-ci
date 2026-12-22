#!/usr/bin/env bash
#
# Writes to a manifest object with chunks while the clone next to its head is
# missing on the primary.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7177" # git grep '\<7177\>' : there must be only one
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

# Creates the given objects in the pool manifest. Each has a chunk in its head
# and a clone for the snapshot s1. The primary, osd.$primary, misses both head
# and clone; osd.$replica has them. Only an op that needs an object recovers it.
function setup_objects() {
    local dir=$1
    shift

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 ; do
        run_osd $dir $id --osd_debug_op_order=true || return 1
    done
    for pool in manifest chunks ; do
        ceph osd pool create $pool 1 1 replicated || return 1
        ceph osd pool set $pool size 2 || return 1
        ceph osd pool set $pool min_size 1 || return 1
    done
    wait_for_clean || return 1

    echo -n 'at s1---' > $dir/first
    echo -n 'later---' > $dir/second
    for obj in $@ ; do
        rados -p manifest put $obj $dir/first || return 1
        rados -p chunks put $obj-chunk $dir/first || return 1
    done
    rados -p manifest mksnap s1 || return 1

    primary=$(get_primary manifest $1)
    replica=$(get_not_primary manifest $1)
    ceph osd set noout || return 1
    kill_daemons $dir TERM osd.$primary || return 1
    ceph osd down $primary || return 1
    for obj in $@ ; do
        rados -p manifest append $obj $dir/second || return 1
        rados -p manifest set-chunk $obj 0 8 --target-pool chunks $obj-chunk 0 \
            --with-reference || return 1
    done
    ceph osd set norecover || return 1
    ceph osd set nodown || return 1
    activate_osd $dir $primary --osd_debug_op_order=true || return 1
    test "$(get_primary manifest $1)" = $primary || return 1
    # waits until the PG is active
    rados -p manifest put other $dir/first || return 1
}

# Waits until that many ops on the primary wait, or have waited, for a missing
# object
function wait_for_waiters() {
    local count=$1

    for i in $(seq 1 300) ; do
        test "$(CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$primary) \
                dump_ops_in_flight |
                jq '[.ops[] | select(tostring | contains("waiting for missing object"))] | length')" = \
            $count && return 0
        sleep .1
    done
    return 1
}

# Waits until the primary has the latest map. The monitor sends a new one to one
# of the OSDs only, and the other one is stopped.
function wait_for_map() {
    local epoch=$(ceph osd dump --format=json | jq .epoch)

    for i in $(seq 1 100) ; do
        test "$(CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$primary) \
                status | jq -r .newest_map)" -ge $epoch && return 0
        ceph osd set noscrub || return 1
        ceph osd unset noscrub || return 1
    done
    return 1
}

# A rollback holds back newer writes to the head, because the clone is missing.
# Then the other OSD is the primary for a while and recovers the clone. The
# first OSD must not hold back writes when it is the primary again.
function TEST_new_interval_while_rollback_waits_for_clone() {
    local dir=$1
    local primary replica

    setup_objects $dir obj || return 1
    rados -p manifest mksnap s2 || return 1
    local replica_pid=$(cat $dir/osd.$replica.pid)

    # Recover the head alone: any op on it would then ask for the clone, but
    # not one whose client is gone
    kill -STOP $replica_pid || return 1
    rados -p manifest stat obj &
    local client=$!
    wait_for_waiters 1 || return 1
    kill -KILL $client || return 1
    wait $client
    sleep 1
    kill -CONT $replica_pid || return 1
    wait_for_waiters 0 || return 1

    # The head is what s2 has, but the chunk is counted with those of the clone
    kill -STOP $replica_pid || return 1
    timeout 300 rados -p manifest rollback obj s2 &
    local rollback=$!
    wait_for_waiters 1 || return 1
    ceph osd primary-affinity osd.$primary 0 || return 1
    wait_for_map || return 1
    wait_for_waiters 0 || return 1
    kill -CONT $replica_pid || return 1
    test "$(get_primary manifest obj)" = $replica || return 1
    ceph osd unset norecover || return 1
    ceph osd unset nodown || return 1
    wait $rollback || return 1
    wait_for_clean || return 1

    ceph osd primary-affinity osd.$primary 1 || return 1
    test "$(get_primary manifest obj)" = $primary || return 1
    wait_for_clean || return 1
    echo -n 'end' > $dir/third
    timeout 60 rados -p manifest append obj $dir/third || return 1
    timeout 60 rados -p manifest get obj $dir/got || return 1
    test "$(cat $dir/got)" = 'at s1---later---end' || return 1
}

main osd-manifest-recovery "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh osd-manifest-recovery.sh"
# End:
