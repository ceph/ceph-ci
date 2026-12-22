#!/usr/bin/env bash
#
# The writes of a client to an object are executed in the order in which they
# were sent, although an older one was released from a waiting list of the PG
# while newer ones waited in lists that are checked earlier. The OSDs check
# the order (osd_debug_op_order) and abort when it is wrong.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7175" # git grep '\<7175\>' : there must be only one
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

function check_order() {
    local dir=$1
    ! grep "bad op order" $dir/osd.*.log || return 1
}

# A coroutine of an optimized EC pool waits for a read from a stopped OSD.
# Meanwhile, on one object: a write waits for the same OSD to commit, a class
# method for the lock, a write for the coroutine and another one for a map that
# the primary does not have yet. The class method gets the lock first.
#
# The primary can get the map from another OSD too early, so try a few times.
function TEST_lock_coroutine_and_map_waiters() {
    local dir=$1

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id --osd_debug_op_order=true || return 1
    done
    ceph osd erasure-code-profile set order21 k=2 m=1 crush-failure-domain=osd || return 1
    ceph osd pool create ecorder 1 1 erasure order21 || return 1
    ceph osd pool set ecorder allow_ec_overwrites true || return 1
    ceph osd pool set ecorder allow_ec_optimizations true || return 1
    wait_for_clean || return 1

    # the shards with the first and the second chunk
    local -a osds=($(get_osds ecorder obj))
    timeout 300 python3 - $(cat $dir/mon.a.pid) $(cat $dir/osd.${osds[0]}.pid) \
        $(cat $dir/osd.${osds[1]}.pid) <<'EOP' || return 1
import json
import os
import signal
import sys
import time
import rados

mon, primary, shard = [int(pid) for pid in sys.argv[1:]]

def stop(pid):
    os.kill(pid, signal.SIGSTOP)

def cont(pid):
    os.kill(pid, signal.SIGCONT)

def wait(completions):
    end = time.time() + 60
    while not all(c.is_complete() for c in completions):
        if time.time() > end:
            sys.exit('ops do not complete')
        try:
            os.kill(primary, 0)
        except ProcessLookupError:
            sys.exit('the primary died')
        time.sleep(.1)

def coroutine(oid):
    # the comparison reads the second chunk; the method then finds that the
    # object exists and fails, which does not matter
    with rados.WriteOpCtx() as op:
        op.cmpext(data[4096:], 4096)
        op.execute('hello', 'record_hello', b'x')
        return ioctx.operate_aio_write_op(op, oid)

cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx('ecorder')
data = b'x' * 8192
others = ['other%d' % i for i in range(100)]
for oid in others:
    ioctx.write_full(oid, data)
for i in range(10):
    ioctx.write_full('obj', data)
    try:
        stop(shard)
        ops = [ioctx.aio_write_full('obj', data)]
        time.sleep(.2)
        ops.append(ioctx.aio_execute('obj', 'hello', 'turn_it_to_11', b''))
        time.sleep(.2)
        ops += [coroutine(oid) for oid in others]
        ops.append(ioctx.aio_write_full('obj', b'waits for the coroutine'))
        time.sleep(.5)
        stop(primary)
        cluster.mon_command(json.dumps(
            {'prefix': 'osd unset' if i % 2 else 'osd set', 'key': 'noout'}), b'')
        cluster.wait_for_latest_osdmap()
        stop(mon)
        ops.append(ioctx.aio_write_full('obj', b'waits for the map'))
        time.sleep(.2)
        cont(primary)
        time.sleep(.3)
        cont(shard)
        time.sleep(1)
    finally:
        for pid in (shard, primary, mon):
            try:
                cont(pid)
            except ProcessLookupError:
                pass
    wait(ops)
    got = ioctx.read('obj')
    if got != b'waits for the map':
        sys.exit('round %d: got %s' % (i, got))
ioctx.close()
cluster.shutdown()
EOP
    check_order $dir || return 1
}

# A rollback waits for the clone, which is being backfilled. Then the backfill
# gets to the head, and a write waits for that. The clone is done first.
function TEST_rollback_waits_for_backfill() {
    local dir=$1
    local osd_args="--osd_debug_op_order=true --osd_op_queue=wpq --osd_recovery_sleep=1"
    osd_args+=" --osd_recovery_max_chunk=1048576 --osd_min_pg_log_entries=2 --osd_max_pg_log_entries=4"
    osd_args+=" --osd_pg_log_trim_min=1"

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id $osd_args || return 1
    done
    ceph balancer off || return 1
    ceph osd pool create backfill 1 1 replicated || return 1
    ceph osd pool set backfill size 2 || return 1
    local pgid=$(get_pg backfill obj)
    ceph osd pg-upmap $pgid 0 1 || return 1
    wait_for_clean || return 1

    # trims the log, so that osd.2 cannot recover from it
    echo log > $dir/log
    for i in $(seq 1 20) ; do
        rados -p backfill put log $dir/log || return 1
    done
    # each push to osd.2 takes a while
    ceph tell osd.2 config set osd_debug_inject_dispatch_delay_duration 0.05 || return 1
    ceph tell osd.2 config set osd_debug_inject_dispatch_delay_probability 1 || return 1

    timeout 300 python3 - $pgid $dir/osd.0.log <<'EOP' || return 1
import json
import re
import sys
import threading
import time
import rados

pgid, log = sys.argv[1:]
clone, head = r':::obj:[0-9a-f]+ ', ':::obj:head '

def logged(pattern):
    with open(log, errors='replace') as f:
        return any(re.search(pattern, line) for line in f)

def wait_for(pattern):
    for _ in range(600):
        if logged(pattern):
            return
        time.sleep(.1)
    sys.exit('nothing like "%s" in the log' % pattern)

cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx('backfill')
size = 32 << 20
ioctx.write_full('obj', b'1' * size)
snap = ioctx.create_self_managed_snap()
ioctx.set_self_managed_snap_write([snap])
ioctx.write_full('obj', b'2' * size)

ret, _, err = cluster.mon_command(json.dumps(
    {'prefix': 'osd pg-upmap', 'pgid': pgid, 'id': [0, 2]}), b'')
if ret:
    sys.exit(err)
wait_for('BACKFILL pushing .*' + clone)
rollback = threading.Thread(
    target=ioctx.rollback_self_managed_snap, args=('obj', snap))
rollback.start()
wait_for('BACKFILL pushing .*' + head)
write = ioctx.aio_write_full('obj', b'3')
time.sleep(.2)
if logged('pushed .*' + clone + 'to all replicas') or not rollback.is_alive():
    sys.exit('the clone was backfilled before the write was sent')
rollback.join(120)
write.wait_for_complete()
if rollback.is_alive():
    sys.exit('the rollback does not complete')
got = ioctx.read('obj')
if got != b'3':
    sys.exit('got %s' % got[:20])
ioctx.remove_self_managed_snap(snap)
ioctx.close()
cluster.shutdown()
EOP
    check_order $dir || return 1
    ceph tell osd.2 config set osd_debug_inject_dispatch_delay_probability 0 || return 1
    wait_for_clean || return 1
}

main osd-op-order "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh osd-op-order.sh"
# End:
