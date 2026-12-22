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

# Creates the pools and the given objects in the pool manifest, and the snapshot
# s1. Sets primary and replica.
function setup_pools() {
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
}

# Creates the clone for s1 and a head with a chunk
function make_clone_and_chunk() {
    local dir=$1
    local obj=$2

    rados -p manifest append $obj $dir/second || return 1
    rados -p manifest set-chunk $obj 0 8 --target-pool chunks $obj-chunk 0 \
        --with-reference || return 1
}

function stop_primary() {
    local dir=$1

    kill_daemons $dir TERM osd.$primary || return 1
    ceph osd down $primary || return 1
}

# From now on only an op that needs an object recovers it
function start_primary() {
    local dir=$1

    ceph osd set norecover || return 1
    ceph osd set nodown || return 1
    activate_osd $dir $primary --osd_debug_op_order=true || return 1
    # waits until the PG is active
    rados -p manifest put other $dir/first || return 1
    test "$(get_primary manifest other)" = $primary || return 1
}

# The primary misses both the head and the clone of the given objects;
# osd.$replica has them
function setup_objects() {
    local dir=$1
    shift

    setup_pools $dir $@ || return 1
    stop_primary $dir || return 1
    for obj in $@ ; do
        make_clone_and_chunk $dir $obj || return 1
    done
    start_primary $dir || return 1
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

# The clone for which a rollback waits is lost and reverted to the version that
# the primary has. A newer write arrives when the primary can read the clone
# again, but before the push of it to the other OSD has ended.
function TEST_revert_of_clone_that_rollback_waits_for() {
    local dir=$1
    local primary replica

    setup_pools $dir obj || return 1
    make_clone_and_chunk $dir obj || return 1
    rados -p manifest mksnap s2 || return 1
    local pgid=$(get_pg manifest obj)

    # A chunk of the clone makes a new version, which only the replica has. That
    # loses it.
    stop_primary $dir || return 1
    rados -p chunks put clone-chunk $dir/first || return 1
    rados -p manifest --snap s1 set-chunk obj 0 8 --target-pool chunks clone-chunk 0 \
        --with-reference || return 1
    kill_daemons $dir TERM osd.$replica || return 1
    ceph osd down $replica || return 1
    local clone=$(_objectstore_tool_nodown $dir $replica --pgid $pgid --op list obj |
                  grep -v '"snapid":-2')
    test -n "$clone" || return 1
    _objectstore_tool_nodown $dir $replica "$clone" remove || return 1
    activate_osd $dir $replica --osd_debug_op_order=true || return 1
    start_primary $dir || return 1
    local replica_pid=$(cat $dir/osd.$replica.pid)

    timeout 300 rados -p manifest rollback obj s2 &
    local rollback=$!
    local unfound=0
    for i in $(seq 1 300) ; do
        unfound=$(ceph pg $pgid list_unfound | jq .num_unfound)
        test "$unfound" = 1 && break
        sleep .1
    done
    test "$unfound" = 1 || return 1
    wait_for_waiters 1 || return 1
    ceph pg $pgid mark_unfound_lost revert || return 1

    # The primary reverts the clone, and the push gets no answer
    kill -STOP $replica_pid || return 1
    ceph osd unset norecover || return 1
    wait_for_map || return 1
    local reverted=false
    for i in $(seq 1 300) ; do
        grep -q ' reverting .*:::obj:' $dir/osd.$primary.log && reverted=true && break
        sleep .1
    done
    $reverted || return 1
    echo -n 'end' > $dir/third
    timeout 60 rados -p manifest append obj $dir/third &
    local append=$!
    sleep 2
    kill -CONT $replica_pid || return 1
    wait $append || return 1
    wait $rollback || return 1
    ceph osd unset nodown || return 1
    wait_for_clean || return 1
    timeout 60 rados -p manifest get obj $dir/got || return 1
    test "$(cat $dir/got)" = 'at s1---later---end' || return 1
}

# A write waits for the clone. A rollback, which does not look at the clone at
# that point, and another write are sent behind it and must not overtake it.
# On the second object the rollback is the oldest op.
function TEST_rollback_among_writes_that_wait_for_clone() {
    local dir=$1
    local primary replica

    setup_objects $dir three two || return 1

    # All ops wait for the head. When that is recovered, the writes wait for the
    # clone and the rollback for the lock of the head.
    timeout 300 python3 - $primary $(cat $dir/osd.$primary.pid) \
        $(cat $dir/osd.$replica.pid) <<'EOP' || return 1
import json
import os
import signal
import sys
import threading
import time
import rados

primary, primary_pid, replica_pid = [int(arg) for arg in sys.argv[1:]]

def wait_for_waiters(count):
    for _ in range(300):
        ret, out, err = cluster.osd_command(
            primary, json.dumps({'prefix': 'dump_ops_in_flight'}), b'')
        if ret:
            sys.exit(err)
        if sum('waiting for missing object' in json.dumps(op)
               for op in json.loads(out)['ops']) == count:
            return
        time.sleep(.1)
    sys.exit('there are not %d ops that wait' % count)

def rollback(oid):
    thread = threading.Thread(
        target=ioctx.snap_rollback, args=(oid, 's1'), daemon=True)
    thread.start()
    return thread

def wait(done):
    for _ in range(600):
        if done():
            return
        try:
            os.kill(primary_pid, 0)
        except ProcessLookupError:
            sys.exit('the primary died')
        time.sleep(.1)
    sys.exit('an op does not complete')

cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx('manifest')
os.kill(replica_pid, signal.SIGSTOP)
try:
    ops = [ioctx.aio_append('three', b'old')]
    wait_for_waiters(1)
    threads = [rollback('three')]
    wait_for_waiters(2)
    ops.append(ioctx.aio_append('three', b'new'))
    wait_for_waiters(3)
    threads.append(rollback('two'))
    wait_for_waiters(4)
    ops.append(ioctx.aio_append('two', b'new'))
    wait_for_waiters(5)
finally:
    os.kill(replica_pid, signal.SIGCONT)
for op in ops:
    wait(op.is_complete)
for thread in threads:
    wait(lambda: not thread.is_alive())
for oid in 'three', 'two':
    got = ioctx.read(oid)
    if got != b'at s1---new':
        sys.exit('%s: got %s' % (oid, got))
ioctx.close()
cluster.shutdown()
EOP
    ! grep "bad op order" $dir/osd.*.log || return 1
    ceph osd unset norecover || return 1
    ceph osd unset nodown || return 1
    wait_for_clean || return 1
}

main osd-manifest-recovery "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh osd-manifest-recovery.sh"
# End:
