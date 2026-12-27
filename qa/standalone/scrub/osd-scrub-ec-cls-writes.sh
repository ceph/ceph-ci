#!/usr/bin/env bash
#
# Scrub an EC pool while an op that reads, then writes, waits for its read.
#
# An optimized EC CALL op reads (cls_cxx_read) in a coroutine, and an EC
# CMPEXT+WRITE op waits for async reads; both wait without the PG lock,
# after write_blocked_by_scrub(). A scrub chunk selected meanwhile must wait
# until the op's write is logged, or the shards' maps are built on either
# side of the write and the scrub reports "object info inconsistent", or
# "object info version incorrect" for a shard that partial writes left behind.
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

    export CEPH_MON="127.0.0.1:7168" # git grep '\<7168\>' : there must be only one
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

function _write_client() {
    local path=$1

    cat > $path <<'EOF'
import os
import sys
import threading

import rados

# client.py POOL OBJ OP STOP_FILE THREADS
#   OP call: cls hello.turn_it_to_11 (a read, then a write_full)
#   OP cmpext: CMPEXT of the first 16 bytes, then WRITE_FULL of 1100 bytes
#   STOP_FILE -: one op; otherwise ops from THREADS threads until it exists
pool, obj, kind = sys.argv[1], sys.argv[2], sys.argv[3]
stop_file, nthreads = sys.argv[4], int(sys.argv[5])

cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(pool)


def one_op():
    if kind == 'call':
        ioctx.execute(obj, 'hello', 'turn_it_to_11', b'')
        return
    op = ioctx.create_write_op()
    try:
        op.cmpext(b'a' * 16, 0)
        op.write_full(b'a' * 1100)
        ioctx.operate_write_op(op, obj)
    finally:
        ioctx.release_write_op(op)


calls = [0] * nthreads
errors = []


def worker(n):
    while True:
        try:
            one_op()
            calls[n] += 1
        except Exception as e:
            errors.append(repr(e))
            return
        if stop_file == '-' or os.path.exists(stop_file):
            return


threads = [threading.Thread(target=worker, args=(n,)) for n in range(nthreads)]
for t in threads:
    t.start()
for t in threads:
    t.join()
ioctx.close()
cluster.shutdown()
print(f'{kind}: ops {sum(calls)} errors {len(errors)} {errors[:3]}')
sys.exit(1 if errors or not sum(calls) else 0)
EOF
}

function _op_started() {
    local osd=$1

    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$osd) \
        dump_ops_in_flight | \
        jq -e '[.ops[].type_data.events[].event] | index("started") != null' \
        > /dev/null
}

function _pg_inconsistent() {
    local pgid=$1

    if ceph pg $pgid query | jq -r '.state' | grep -q inconsistent ; then
        rados list-inconsistent-obj $pgid --format=json-pretty
        grep -h "log \[ERR\]" $dir/osd.*.log | head -3
        return 0
    fi
    return 1
}

function _wait_for_primary() {
    local poolname=$1
    local obj=$2
    local primary=$3

    local i
    for ((i=0; i < $TIMEOUT; i++)); do
        test "$(get_primary $poolname $obj)" = $primary && return 0
        sleep 1
    done
    return 1
}

# Hold the op's read by stopping both OSDs that are not the primary, and
# request a scrub. Then let the OSD that serves the read go, so that the op
# writes, and then the last OSD, which took the scrub request before the
# write. With no scrub preemption left, as after osd_scrub_max_preemptions
# writes, the last OSD cannot restart the chunk. Without the fix the last
# OSD maps the object before or after the write, so the test repeats.
function _scrub_during_held_read() {
    local dir=$1
    local optimized=$2
    local kind=$3
    local behind=${4:-false}
    local rounds=${ROUNDS:-5}
    local poolname=ecpool
    local obj=obj

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id --osd_scrub_max_preemptions=0 || return 1
    done
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1

    create_ec_pool $poolname true k=2 m=1 || return 1
    if [ $optimized = true ] ; then
        ceph osd pool set $poolname allow_ec_optimizations true || return 1
    fi
    # reads of [0, 1100) need shard 0 alone, which is local on a shard 0
    # primary: make the parity shard the primary
    local acting=($(ceph --format json osd map $poolname $obj | jq '.acting[]'))
    local first=${acting[0]}
    local last=${acting[1]}
    local primary=${acting[2]}
    ceph osd primary-affinity osd.$first 0 || return 1
    ceph osd primary-affinity osd.$last 0 || return 1
    _wait_for_primary $poolname $obj $primary || return 1
    wait_for_clean || return 1
    _write_client $dir/client.py
    head -c 16 /dev/zero | tr '\0' 'a' > $dir/data16
    local pgid=$(get_pg $poolname $obj)

    local round i
    for ((round=1; round <= $rounds; round++)); do
        # three stripe units, so that the op's write_full changes every shard
        head -c 12288 /dev/zero | tr '\0' 'a' > $dir/data
        rados -p $poolname put $obj $dir/data || return 1
        if [ $behind = true ] ; then
            # a partial write of shard 0: shard 1, the last to map, keeps
            # the older version
            rados -p $poolname put $obj $dir/data16 --offset 0 || return 1
        fi
        local last_update=$(ceph pg $pgid query | jq -r '.info.last_update')
        local last_scrub=$(get_last_scrub_stamp $pgid)
        local maps=$(grep -c 'state -->> .*WaitReplicas' $dir/osd.$primary.log)

        kill -STOP $(cat $dir/osd.$first.pid) || return 1
        kill -STOP $(cat $dir/osd.$last.pid) || return 1
        timeout 300 python3 $dir/client.py $poolname $obj $kind - 1 \
            > $dir/client.out 2>&1 &
        local client_pid=$!
        for ((i=0; i < $TIMEOUT; i++)); do
            _op_started $primary && break
            sleep 1
        done
        _op_started $primary || return 1

        ceph pg scrub $pgid || return 1
        # without the fix the primary maps its shard before the op writes
        for ((i=0; i < 5; i++)); do
            test $(grep -c 'state -->> .*WaitReplicas' $dir/osd.$primary.log) \
                -gt $maps && break
            sleep 1
        done

        kill -CONT $(cat $dir/osd.$first.pid) || return 1
        for ((i=0; i < $TIMEOUT; i++)); do
            test "$(ceph pg $pgid query | jq -r '.info.last_update')" != \
                "$last_update" && break
            sleep 1
        done
        kill -CONT $(cat $dir/osd.$last.pid) || return 1

        wait $client_pid
        local client_rc=$?
        cat $dir/client.out
        test $client_rc = 0 || return 1
        wait_for_scrub $pgid "$last_scrub" || return 1
        if _pg_inconsistent $pgid ; then
            echo "round $round of $rounds: inconsistent"
            return 1
        fi
    done
}

function TEST_scrub_during_ec_call_read() {
    _scrub_during_held_read $1 true call
}

function TEST_scrub_during_ec_call_read_shard_behind() {
    _scrub_during_held_read $1 true call true
}

function TEST_scrub_during_ec_cmpext_write() {
    _scrub_during_held_read $1 true cmpext
}

function TEST_scrub_during_legacy_ec_cmpext_write() {
    _scrub_during_held_read $1 false cmpext
}

# A CALL op on an optimized EC pool runs in a coroutine, also when the PG
# drops it before it sets the op's flags: two CALLs to a degraded object,
# sent together, and check_backoff() drops the second once the first has
# set a backoff. The coroutine's completion must not read the flags.
function TEST_ec_call_dropped_by_backoff() {
    local dir=$1
    local poolname=ecpool
    local obj=obj

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id --osd_backoff_on_degraded=true || return 1
    done
    create_ec_pool $poolname true k=2 m=1 || return 1
    ceph osd pool set $poolname allow_ec_optimizations true || return 1
    ceph osd pool set $poolname min_size 2 || return 1
    wait_for_clean || return 1
    head -c 12288 /dev/zero | tr '\0' 'a' > $dir/data
    rados -p $poolname put $obj $dir/data || return 1

    # the object misses a write on osd.$other, and recovery waits for an op
    local primary=$(get_primary $poolname $obj)
    local other=$(get_not_primary $poolname $obj)
    ceph osd set noout || return 1
    ceph osd set norecover || return 1
    kill_daemons $dir TERM osd.$other || return 1
    ceph osd down osd.$other || return 1
    wait_for_peered || return 1
    rados -p $poolname put $obj $dir/data || return 1
    activate_osd $dir $other --osd_backoff_on_degraded=true || return 1
    wait_for_osd up $other || return 1
    wait_for_peered || return 1

    cat > $dir/calls.py <<'EOF'
import sys

import rados

cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
comps = [ioctx.aio_execute(sys.argv[2], 'hello', 'turn_it_to_11', b'')
         for _ in range(2)]
rets = []
for c in comps:
    c.wait_for_complete()
    rets.append(c.get_return_value())
ioctx.close()
cluster.shutdown()
print(f'returns {rets}')
sys.exit(0 if rets == [0, 0] else 1)
EOF
    timeout 120 python3 $dir/calls.py $poolname $obj || return 1
    grep -q "check_backoff .* has backoff .*call hello.turn_it_to_11" \
        $dir/osd.$primary.log || return 1
    ceph tell osd.$primary version || return 1
    ceph osd unset norecover || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
}

# Scrubs complete, and find nothing, while ops that read and then write keep
# coming: replicated, legacy EC and optimized EC pools.
function TEST_scrub_during_write_load() {
    local dir=$1
    local scrubs=${SCRUBS:-5}

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    # file-backed BlueStore does not give space back, and under this load
    # each block file grows by over 1 GB a minute; 4 GiB leaves room for
    # the RocksDB WAL (max_total_wal_size 1 GiB)
    for id in 0 1 2 ; do
        run_osd $dir $id --debug-osd=5 --debug-ms=0 \
            --bluestore_block_size=4294967296 || return 1
    done
    ceph osd set noscrub || return 1
    ceph osd set nodeep-scrub || return 1

    create_pool rep 1 1 || return 1
    ceph osd pool set rep size 3 || return 1
    create_ec_pool ecl true k=2 m=1 || return 1
    create_ec_pool eco true k=2 m=1 || return 1
    ceph osd pool set eco allow_ec_optimizations true || return 1
    wait_for_clean || return 1

    _write_client $dir/client.py
    head -c 12288 /dev/zero | tr '\0' 'a' > $dir/data
    local load
    local pids=""
    # legacy EC pools cannot read in a class method
    for load in rep:call rep:cmpext ecl:cmpext eco:call eco:cmpext ; do
        local pool=${load%:*}
        local kind=${load#*:}
        rados -p $pool put $kind $dir/data || return 1
        timeout 900 python3 $dir/client.py $pool $kind $kind $dir/stop 2 \
            > $dir/client.$pool.$kind.out 2>&1 &
        pids+=" $!"
    done

    # not i: wait_for_scrub sets the caller's i
    local pool n
    for pool in rep ecl eco ; do
        local pgid=$(get_pg $pool call)
        for ((n=0; n < $scrubs; n++)); do
            pg_scrub $pgid || return 1
            ! _pg_inconsistent $pgid || return 1
        done
    done

    touch $dir/stop
    local pid
    local rc=0
    for pid in $pids ; do
        wait $pid || rc=1
    done
    cat $dir/client.*.out
    return $rc
}

main osd-scrub-ec-cls-writes "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && \
#    ../qa/run-standalone.sh osd-scrub-ec-cls-writes.sh"
# End:
