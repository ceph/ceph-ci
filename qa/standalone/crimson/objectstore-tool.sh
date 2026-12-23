#!/usr/bin/env bash
# ceph-objectstore-tool on the BlueStore of a crimson OSD: moves PGs with
# clones out of the store and back, and removes objects. A crimson OSD keeps
# the snap mapper of a PG in the PG, not in one object for all PGs.
# SeaStore has a tool of its own, which can not do this.
# Run from build/:
#   ../qa/run-standalone.sh crimson/objectstore-tool.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/split-merge-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7365" # git grep '\<7365\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    STORE=bluestore
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# Creates a pool of type $2 with one PG. Each object has a clone in snap1.
function start_with_clones() {
    local dir=$1
    local type=$2

    start_cluster $dir $type 1 1 || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    ceph osd pool mksnap $POOL snap1 || return 1
    write_objects $dir new 1 $OBJECTS || return 1
    wait_for_clean || return 1
}

# Sets $osd to the primary of the PG, and $pgid to the PG with the shard that
# this OSD has. The caller must declare them.
function find_primary() {
    local type=$1

    osd=$(get_pool_primary) || return 1
    pgid=$(ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[0].pgid') || return 1
    if [ $type = erasure ]; then
        pgid+=s$(ceph pg ls-by-pool $POOL -f json |
            jq ".pg_stats[0].acting | index($osd)") || return 1
    fi
    echo "osd.$osd has $pgid"
}

# Stops the primary of the PG, see find_primary.
function stop_primary() {
    local dir=$1
    local type=$2

    find_primary $type || return 1
    ceph osd set noout || return 1
    save_command_lines $dir
    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
}

# list_mappings <dir> <file>: the keys in the snap mapper of $pgid
function list_mappings() {
    local dir=$1
    local file=$2
    store_op $dir $osd --pgid $pgid snapmapper list-omap > $file || return 1
}

# A clone has two keys: one with its snapshots, one for the snapshot.
function check_mappings() {
    local file=$1
    local expected=$2
    local n=$(grep -c 'obj[0-9]' $file)
    if [ $n != $expected ]; then
        cat $file
        echo "the snap mapper has $n keys, not $expected"
        return 1
    fi
}

# waits until osd.$1 is the primary again
function wait_for_primary() {
    local try
    for try in $(seq 1 30); do
        [ "$(get_pool_primary)" = $1 ] && return 0
        sleep 2
    done
    echo "osd.$1 is not the primary"
    return 1
}

# after the OSD has started again: reads all, and trims the clones
function check_pool() {
    local dir=$1
    wait_for_clean || return 1
    wait_for_primary $osd || return 1
    check_clones $OBJECTS || return 1
    check_objects $dir old snap1 || return 1
    remove_snap snap1 || return 1
    check_objects $dir new || return 1
    check_no_crash $dir || return 1
}

function move_pg() {
    local dir=$1
    local type=$2
    local osd pgid

    start_with_clones $dir $type || return 1
    stop_primary $dir $type || return 1

    store_op $dir $osd --op list > $dir/list 2> $dir/list.err || return 1
    if grep 'Error getting attr' $dir/list.err; then
        echo "the list has an object that the tool does not know"
        return 1
    fi
    list_mappings $dir $dir/before || return 1
    check_mappings $dir/before $((2 * OBJECTS)) || return 1

    store_op $dir $osd --pgid $pgid --op export-remove --file $dir/export ||
        return 1
    if store_op $dir $osd --op list-pgs | grep -Fx $pgid; then
        echo "$pgid is still there"
        return 1
    fi
    store_op $dir $osd --op import --file $dir/export || return 1
    list_mappings $dir $dir/after || return 1
    cmp $dir/before $dir/after || return 1

    start_osds $osd || return 1
    check_pool $dir || return 1
}

function TEST_move_replicated_pg() {
    move_pg $1 replicated || return 1
}

function TEST_move_ec_pg() {
    move_pg $1 erasure || return 1
}

# Writes that only this shard has must be undone, also after the PG was moved.
# See ec-rollback.sh for how to get them.
function TEST_move_ec_pg_with_writes() {
    local dir=$1
    local OSD_ARGS="--debug-osd=20"
    local osd pgid id

    start_cluster $dir erasure 1 1 || return 1
    ceph osd pool set $POOL allow_ec_overwrites true || return 1
    write_objects $dir old 1 $OBJECTS || return 1
    wait_for_clean || return 1
    find_primary erasure || return 1
    save_command_lines $dir
    ceph osd set noout || return 1
    # the stopped OSDs miss their heartbeats
    ceph osd set nodown || return 1
    # let the roll-forward of the writes finish
    sleep 5

    for id in $OSDS; do
        [ $id = $osd ] || kill -STOP $(cat $dir/osd.$id.pid) || return 1
    done
    local committed='transaction commited!'
    local before=$(grep -c "$committed" $dir/osd.$osd.log)
    local -a clients=()
    head -c 50000 /dev/urandom > $dir/new
    rados -p $POOL put obj1 $dir/new &
    clients+=($!)
    rados -p $POOL rm obj2 &
    clients+=($!)
    local try
    for try in $(seq 1 100); do
        [ $(grep -c "$committed" $dir/osd.$osd.log) -ge $((before + 2)) ] &&
            break
        sleep 0.2
    done
    # The other OSDs first: they must never see the writes. The clients must
    # not send them again.
    for id in $OSDS; do
        [ $id = $osd ] || kill -KILL $(cat $dir/osd.$id.pid)
    done
    kill -KILL ${clients[@]}
    kill -KILL $(cat $dir/osd.$osd.pid)
    wait ${clients[@]} 2> /dev/null

    store_op $dir $osd --pgid $pgid --op list > $dir/before || return 1
    if ! grep '"generation"' $dir/before; then
        echo "SETUP FAILED: the shard has nothing to roll back"
        return 1
    fi
    store_op $dir $osd --pgid $pgid --op export-remove --file $dir/export ||
        return 1
    store_op $dir $osd --op import --file $dir/export || return 1
    store_op $dir $osd --pgid $pgid --op list > $dir/after || return 1
    cmp $dir/before $dir/after || return 1

    start_osds $OSDS || return 1
    ceph osd unset nodown || return 1
    wait_for_clean || return 1
    check_objects $dir old || return 1
    check_no_crash $dir || return 1
}

# An import that fails leaves a PG that has a part of the objects. The OSD must
# remove it, and get all of the PG from the others.
function TEST_interrupted_import() {
    local dir=$1
    local osd pgid

    start_with_clones $dir replicated || return 1
    stop_primary $dir replicated || return 1

    store_op $dir $osd --pgid $pgid --op export-remove --file $dir/export ||
        return 1
    head -c $(($(stat -c %s $dir/export) / 2)) $dir/export > $dir/half
    if store_op $dir $osd --op import --file $dir/half; then
        echo "half of an export was imported"
        return 1
    fi
    if ! store_op $dir $osd --op list-pgs | grep -Fx $pgid; then
        echo "SETUP FAILED: the import left nothing behind"
        return 1
    fi

    if ! start_osds $osd; then
        echo "WRONG: osd.$osd does not start with a part of $pgid"
        return 1
    fi
    grep "removing $pgid, ceph-objectstore-tool did not finish" \
        $dir/osd.$osd.log || return 1
    check_pool $dir || return 1
}

# The tool is killed while it removes the PG. First the tool, then the OSD must
# remove the rest, and the OSD gets the PG from the others.
function TEST_interrupted_removal() {
    local dir=$1
    local osd pgid

    start_with_clones $dir replicated || return 1
    timeout 600 rados -p $POOL bench 600 write -b 4096 -t 64 \
        --max-objects 4000 --run-name many --no-cleanup > $dir/bench.out ||
        return 1
    stop_primary $dir replicated || return 1

    interrupt_pg_removal $dir $osd $pgid || return 1
    # Not a success: when the rest is gone, there is no PG to remove.
    store_op $dir $osd --pgid $pgid --op remove --force
    if store_op $dir $osd --op list-pgs | grep -Fx $pgid; then
        echo "the tool did not remove the rest of $pgid"
        return 1
    fi
    start_osds $osd || return 1
    wait_for_clean || return 1
    wait_for_primary $osd || return 1

    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    interrupt_pg_removal $dir $osd $pgid || return 1
    start_osds $osd || return 1
    grep "removing $pgid, ceph-objectstore-tool did not finish" \
        $dir/osd.$osd.log || return 1
    check_pool $dir || return 1
    timeout 600 rados -p $POOL bench 600 seq -t 64 --run-name many \
        > $dir/bench.out || return 1
}

# An older version of the tool could leave a PG without its metadata when it
# was interrupted. The tool must be able to remove the rest.
function TEST_remove_pg_without_metadata() {
    local dir=$1
    local osd pgid

    start_with_clones $dir replicated || return 1
    stop_primary $dir replicated || return 1

    # the object without a name has the metadata
    store_op $dir $osd --pgid $pgid --force '' remove || return 1
    store_op $dir $osd --pgid $pgid --op remove --force || return 1
    if store_op $dir $osd --op list-pgs | grep -Fx $pgid; then
        echo "$pgid is still there"
        return 1
    fi

    start_osds $osd || return 1
    check_pool $dir || return 1
}

# The snap mapper must forget the clones of an object that is removed.
function TEST_remove_object() {
    local dir=$1
    local osd pgid

    start_with_clones $dir replicated || return 1
    stop_primary $dir replicated || return 1

    local head
    head=$(store_op $dir $osd --pgid $pgid --head --op list obj1) || return 1
    store_op $dir $osd "$head" removeall || return 1
    list_mappings $dir $dir/after || return 1
    check_mappings $dir/after $((2 * (OBJECTS - 1))) || return 1

    # the same for a clone alone
    local clone
    clone=$(store_op $dir $osd --pgid $pgid --op list obj2 |
        grep '"snapid":[0-9]') || return 1
    store_op $dir $osd "$clone" remove || return 1
    list_mappings $dir $dir/after || return 1
    check_mappings $dir/after $((2 * (OBJECTS - 2))) || return 1
}

# A PG from before a split must not come back if the OSD has what was split
# from it.
function TEST_import_before_split() {
    local dir=$1
    local osd pgid

    start_with_clones $dir replicated || return 1
    stop_primary $dir replicated || return 1
    store_op $dir $osd --pgid $pgid --op export --file $dir/export || return 1
    start_osds $osd || return 1
    wait_for_clean || return 1

    set_pg_num 2 || return 1
    wait_for_clean || return 1

    kill_daemons $dir TERM osd.$osd || return 1
    wait_for_osd down $osd || return 1
    if [ $(store_op $dir $osd --op list-pgs | grep -c "^${pgid%.*}\.") != 2 ]; then
        echo "SETUP FAILED: osd.$osd does not have both PGs"
        return 1
    fi
    store_op $dir $osd --pgid $pgid --op remove --force || return 1
    store_op $dir $osd --op import --file $dir/export
    local ret=$?
    if [ $ret != 12 ]; then
        echo "the import returned $ret, not 12"
        return 1
    fi

    # the OSD gets the PG from the others
    start_osds $osd || return 1
    check_pool $dir || return 1
}

main objectstore-tool "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/objectstore-tool.sh"
# End:
