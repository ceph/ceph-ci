#!/usr/bin/env bash
#
# The cached state of an object (its context, snapset and watches) must not
# outlive its use in the PG. If it does, the PG is still referenced when the OSD
# is stopped, and the OSD aborts, or an old snapset is used in place of the one
# on disk.
#
# An OSD only frees its PGs when it is stopped without the fast shutdown.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

pool=refs
osd_args="--osd_fast_shutdown=false --osd_shutdown_pgref_assert=true"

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

# Starts three OSDs and creates a pool with one PG
function start_cluster() {
    local dir=$1

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in 0 1 2 ; do
        run_osd $dir $id $osd_args || return 1
    done
    create_pool $pool 1 1 replicated || return 1
    ceph osd pool set $pool pg_autoscale_mode off || return 1
    wait_for_clean || return 1
}

# Works on the object x:
#   snap_io create-snap           prints the id of a new self-managed snap
#   snap_io remove-snap SNAP
#   snap_io write DATA [SNAP...]  with a snap context of these snaps
#   snap_io read [SNAP]           prints the data
#   snap_io delete
function snap_io() {
    python3 - $pool "$@" <<'EOF'
import sys
import rados
cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
cmd, args = sys.argv[2], sys.argv[3:]
if cmd == 'create-snap':
    print(ioctx.create_self_managed_snap())
elif cmd == 'remove-snap':
    ioctx.remove_self_managed_snap(int(args[0]))
elif cmd == 'write':
    ioctx.set_self_managed_snap_write(args[1:])
    ioctx.write_full('x', args[0].encode())
elif cmd == 'read':
    if args:
        ioctx.set_read(int(args[0]))
    print(ioctx.read('x').decode())
elif cmd == 'delete':
    ioctx.remove_object('x')
else:
    sys.exit('unknown command ' + cmd)
ioctx.close()
cluster.shutdown()
EOF
}

function wait_for_clones() {
    local expected=$1
    local clones
    for i in $(seq 1 120) ; do
        clones=$(rados -p $pool listsnaps x --format=json | \
            jq '[.clones[] | select(.id != "head")] | length')
        test "$clones" = "$expected" && return 0
        sleep 1
    done
    return 1
}

function wait_for_primary() {
    local expected=$1
    for i in $(seq 1 60) ; do
        test "$(get_primary $pool x)" = "$expected" && return 0
        sleep 1
    done
    return 1
}

# Stops an OSD, which must free all its PGs and not abort
function stop_osd() {
    local dir=$1
    local id=$2

    kill_daemons $dir TERM osd.$id || return 1
    grep -q "osd_fast_shutdown = 0" $dir/osd.$id.log || return 1
    ! grep -E "has ref count of|FAILED ceph_assert|Caught signal" $dir/osd.$id.log || return 1
}

# Clones x twice under the same name. A clone is named after the newest snap of
# the snap context. The first clone is trimmed because that snap is removed.
# Then x is deleted, and created without a snap context, and written by a client
# that still has the old one. Sets older to a snap that remains.
function reuse_clone_name() {
    local newer
    older=$(snap_io create-snap) || return 1
    newer=$(snap_io create-snap) || return 1

    snap_io write one $older || return 1
    snap_io write two $newer $older || return 1
    wait_for_clones 1 || return 1
    snap_io remove-snap $newer || return 1
    wait_for_clones 0 || return 1

    snap_io delete || return 1
    snap_io write three || return 1
    snap_io write four $newer $older || return 1
    wait_for_clones 1 || return 1
    test "$(snap_io read $older)" = three || return 1
}

function TEST_stop_after_clone_name_reused() {
    local dir=$1

    start_cluster $dir || return 1
    reuse_clone_name || return 1
    stop_osd $dir $(get_primary $pool x) || return 1
}

# An OSD that becomes the primary again must not use the snapset that it had
# when it was the primary before
function TEST_snapset_after_clone_name_reused() {
    local dir=$1
    local older

    start_cluster $dir || return 1
    reuse_clone_name || return 1

    local first=$(get_primary $pool x)
    local second
    ceph osd primary-affinity osd.$first 0 || return 1
    for i in $(seq 1 60) ; do
        second=$(get_primary $pool x)
        test "$second" != "$first" && break
        sleep 1
    done
    test "$second" != "$first" || return 1
    wait_for_clean || return 1

    local snap
    snap=$(snap_io create-snap) || return 1
    snap_io write five $snap $older || return 1
    wait_for_clones 2 || return 1
    test "$(snap_io read $snap)" = four || return 1

    ceph osd primary-affinity osd.$first 1 || return 1
    wait_for_primary $first || return 1
    wait_for_clean || return 1
    test "$(snap_io read $snap)" = four || return 1
    snap_io write six $snap $older || return 1
    test "$(snap_io read)" = six || return 1
    test "$(snap_io read $snap)" = four || return 1
    test "$(snap_io read $older)" = three || return 1
    wait_for_clones 2 || return 1

    stop_osd $dir $first || return 1
}

# Watches x, sets watcher to the process id. The timeout must be longer than
# degrade_x takes. teardown kills the client if the test fails.
function start_watch() {
    local dir=$1

    python3 -u - $pool > $dir/watch.out 2>&1 <<'EOF' &
import sys
import time
import rados
cluster = rados.Rados()
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
watch = ioctx.watch('x', lambda *args: None, timeout=120)
print('watching')
time.sleep(600)
EOF
    watcher=$!
    echo $watcher > $dir/watcher.pid
    wait_for_string $dir/watch.out watching || return 1
}

# Makes x missing on a replica, without a new interval. It stays so until
# norecover is unset, but only if no write reaches x meanwhile: the OSD recovers
# an object at once for a write that waits for it, and also for the ping of a
# watch. So the client that watches x must be silent before.
function degrade_x() {
    local dir=$1

    ceph osd set norecover || return 1
    wait_for_string $dir/osd.$(get_primary $pool x).log "pausing recovery" || return 1
    inject_eio rep data $pool x $dir 1 || return 1
    repair $(get_pg $pool x) || return 1
}

# The timeout of a watch waits until the object is recovered. The OSD is stopped
# before that.
function TEST_stop_while_watch_timeout_waits() {
    local dir=$1
    local watcher

    start_cluster $dir || return 1
    snap_io write one || return 1
    local primary=$(get_primary $pool x)
    start_watch $dir || return 1
    kill -KILL $watcher
    degrade_x $dir || return 1
    wait_for_string $dir/osd.$primary.log \
        "handle_watch_timeout waiting for degraded on obj" || return 1

    # the map that marks the OSD down would start a new interval, which drops
    # the timeouts that wait
    ceph osd set nodown || return 1
    stop_osd $dir $primary || return 1
}

# A notify disconnects a watch that is past its timeout. The client is still
# connected when the OSD is stopped.
function TEST_stop_after_notify_disconnects_watch() {
    local dir=$1
    local watcher

    start_cluster $dir || return 1
    snap_io write one || return 1
    local primary=$(get_primary $pool x)
    start_watch $dir || return 1
    # it does not ping any more, but its connection stays
    kill -STOP $watcher
    degrade_x $dir || return 1
    wait_for_string $dir/osd.$primary.log \
        "handle_watch_timeout waiting for degraded on obj" || return 1
    rados -p $pool notify x hello
    wait_for_string $dir/osd.$primary.log "< cutoff .*, disconnecting" || return 1

    # now the watch is removed
    ceph osd unset norecover || return 1
    wait_for_clean || return 1
    test -z "$(rados -p $pool listwatchers x)" || return 1

    local ret=0
    stop_osd $dir $primary || ret=1
    kill -KILL $watcher
    return $ret
}

main osd-object-context-refs "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && \
#   ../qa/run-standalone.sh osd-object-context-refs.sh"
# End:
