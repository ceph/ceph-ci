#!/usr/bin/env bash
#
# The snapset or the object_info of an object is missing or cannot be decoded, in
# some of its copies or in all of them. A client must get EIO: ENOENT would be a
# hole for RBD. No OSD may abort, and recovery must use and restore a good copy if
# there is one. If there is none, the object is unfound.

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

pool=damaged

# the primary reports an OSD that sent a damaged copy
damaged_copy="sent a copy of .*:::x:head with attributes that are missing or cannot"

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7169" # git grep '\<7169\>' : there must be only one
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

# start_cluster DIR NUM_OSDS [OSD ARGS...]
function start_cluster() {
    local dir=$1
    local num_osds=$2
    shift 2
    osd_args="$@"

    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    for id in $(seq 0 $(expr $num_osds - 1)) ; do
        run_osd $dir $id $osd_args || return 1
    done
    ceph osd set noout || return 1
}

function create_replicated() {
    create_pool $pool 1 1 replicated || return 1
    ceph osd pool set $pool pg_autoscale_mode off || return 1
    wait_for_clean || return 1
}

# Works on the object x, and exits with 5 if the result is EIO:
#   snap_io create-snap           prints the id of a new self-managed snap
#   snap_io write DATA [SNAP...]  with a snap context of these snaps
#   snap_io write-full-try DATA [SNAP...]
#                                 the same, and the OSD must not drop it if it is
#                                 full
#   snap_io read [SNAP]           prints the data
#   snap_io balanced-reads [SNAP] prints the different results of 20 reads that
#                                 any OSD may serve
#   snap_io rollback SNAP
function snap_io() {
    timeout 120 python3 - $pool "$@" <<'EOF'
import sys
import rados
cluster = rados.Rados()
cluster.conf_parse_env()
cmd, args = sys.argv[2], sys.argv[3:]
if cmd == 'balanced-reads':
    cluster.conf_set('rados_replica_read_policy', 'balance')
cluster.connect()
ioctx = cluster.open_ioctx(sys.argv[1])
try:
    if cmd == 'create-snap':
        print(ioctx.create_self_managed_snap())
    elif cmd in ('write', 'write-full-try'):
        if cmd == 'write-full-try':
            ioctx.set_osdmap_full_try()
        ioctx.set_self_managed_snap_write(args[1:])
        ioctx.write_full('x', args[0].encode())
    elif cmd == 'read':
        if args:
            ioctx.set_read(int(args[0]))
        print(ioctx.read('x').decode())
    elif cmd == 'balanced-reads':
        # In one process: the choice of the OSDs is the same in each new one.
        if args:
            ioctx.set_read(int(args[0]))
        print(*sorted({ioctx.read('x').decode() for _ in range(20)}))
    elif cmd == 'rollback':
        ioctx.set_self_managed_snap_write(args)
        ioctx.rollback_self_managed_snap('x', int(args[0]))
    else:
        sys.exit('unknown command ' + cmd)
except rados.IOError as e:
    print(e, file=sys.stderr)
    sys.exit(5)
ioctx.close()
cluster.shutdown()
EOF
}

function expect_eio() {
    "$@"
    test $? = 5
}

# Sets snap. x is "one" at that snap, and "two" now.
function write_x() {
    snap_io write one || return 1
    snap=$(snap_io create-snap) || return 1
    snap_io write two $snap || return 1
    check_x || return 1
}

function check_x() {
    test "$(snap_io read)" = two || return 1
    test "$(snap_io read $snap)" = one || return 1
}

# damage_attr DIR OSD OBJECT ATTR [remove]
# OBJECT is a line of ceph-objectstore-tool --op list, and the OSD is stopped.
function damage_attr() {
    local dir=$1
    local id=$2
    local object=$3
    local attr=$4
    local how=$5

    if test "$how" = remove ; then
        _objectstore_tool_nodown $dir $id "$object" rm-attr $attr || return 1
    else
        echo -n bad > $dir/bad
        _objectstore_tool_nodown $dir $id "$object" set-attr $attr $dir/bad || return 1
    fi
}

# damage DIR OSD SNAPID ATTR [remove]
# Damages the attribute "snapset" or "_", the object_info, in one copy of x, or
# removes it. The SNAPID of the head is -2. The OSD is restarted.
function damage() {
    local dir=$1
    local id=$2
    local snapid=$3
    local attr=$4
    local how=$5
    local object

    kill_daemons $dir TERM osd.$id || return 1
    object=$(_objectstore_tool_nodown $dir $id --op list x | \
        grep "\"snapid\":$snapid,") || return 1
    damage_attr $dir $id "$object" $attr $how || return 1
    activate_osd $dir $id $osd_args || return 1
}

# damage_all DIR SNAPID ATTR [remove], for a cluster of three OSDs
function damage_all() {
    local dir=$1
    shift

    for id in 0 1 2 ; do
        damage $dir $id "$@" || return 1
        wait_for_clean || return 1
    done
}

function no_osd_aborted() {
    local dir=$1
    ! grep -E "FAILED ceph_assert|Caught signal" $dir/osd.*.log || return 1
}

# Each request must fail like the first one. The read at the snap comes first: if
# it leaves an empty snapset behind, the next read finds that and returns data.
function snapset_damaged_everywhere() {
    local dir=$1
    local how=$2
    local snap

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    damage_all $dir -2 snapset $how || return 1

    for i in 1 2 ; do
        expect_eio snap_io read $snap || return 1
        expect_eio snap_io read || return 1
        expect_eio snap_io write three $snap || return 1
    done
    wait_for_string $dir/log \
        "attributes of .*:::x:head are missing or cannot be decoded" || return 1
    no_osd_aborted $dir || return 1
}

function TEST_snapset_damaged_everywhere() {
    snapset_damaged_everywhere $1 || return 1
}

function TEST_snapset_missing_everywhere() {
    snapset_damaged_everywhere $1 remove || return 1
}

# The snapset of the head is good, so the clone can still be read
function head_object_info_damaged_everywhere() {
    local dir=$1
    local how=$2
    local snap
    local newer

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    newer=$(snap_io create-snap) || return 1
    damage_all $dir -2 _ $how || return 1

    for i in 1 2 ; do
        expect_eio snap_io read $newer || return 1
        expect_eio snap_io read || return 1
        expect_eio snap_io write three $snap || return 1
        test "$(snap_io read $snap)" = one || return 1
    done
    no_osd_aborted $dir || return 1
}

function TEST_head_object_info_damaged_everywhere() {
    head_object_info_damaged_everywhere $1 || return 1
}

function TEST_head_object_info_missing_everywhere() {
    head_object_info_damaged_everywhere $1 remove || return 1
}

# ENOENT would mean that there was no object at the snap, and a rollback to that
# deletes the head
function rollback_to_damaged_clone() {
    local dir=$1
    local how=$2
    local snap

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    damage_all $dir $snap _ $how || return 1

    expect_eio snap_io read $snap || return 1
    expect_eio snap_io rollback $snap || return 1
    test "$(snap_io read)" = two || return 1
    no_osd_aborted $dir || return 1
}

function TEST_rollback_to_damaged_clone() {
    rollback_to_damaged_clone $1 || return 1
}

function TEST_rollback_to_clone_without_object_info() {
    rollback_to_damaged_clone $1 remove || return 1
}

# A replica with a damaged copy must send the client to the primary. Reads of the
# head and at the snap have a test each, because one can hide what the other left
# behind in the replica.
function start_with_damaged_replica() {
    local dir=$1

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    replica=$(get_not_primary $pool x)
    damage $dir $replica -2 snapset || return 1
    wait_for_clean || return 1
}

# balanced_reads DIR RESULT [SNAP]
# Reads until the replica has found that its copy is damaged, and once more, because
# the second read can use what the first one left. An OSD that was restarted has no
# read lease for some seconds. Until then it sends the client to the primary without
# looking at x.
function balanced_reads() {
    local dir=$1
    local result=$2
    local snap=$3

    for i in $(seq 1 60) ; do
        test "$(snap_io balanced-reads $snap)" = "$result" || return 1
        if grep "copy of .*:::x:.* is damaged, bouncing to primary" \
            $dir/osd.$replica.log ; then
            test "$(snap_io balanced-reads $snap)" = "$result" || return 1
            return 0
        fi
        sleep 1
    done
    return 1
}

function TEST_balanced_snap_reads_with_damaged_replica() {
    local dir=$1
    local snap
    local replica

    start_with_damaged_replica $dir || return 1
    balanced_reads $dir one $snap || return 1
    no_osd_aborted $dir || return 1
}

# The write brings a good snapset, so the replica must have dropped the other one
function TEST_write_after_balanced_reads_with_damaged_replica() {
    local dir=$1
    local snap
    local replica

    start_with_damaged_replica $dir || return 1
    balanced_reads $dir two || return 1
    snap_io write three $snap || return 1
    wait_for_clean || return 1
    test "$(snap_io balanced-reads)" = three || return 1
    test "$(snap_io balanced-reads $snap)" = one || return 1
    no_osd_aborted $dir || return 1
}

# The failed reads must not leave anything behind that hides the good copy. The
# order matters: a second read can remove what the first one left.
function repair_after_reads() {
    local dir=$1
    shift
    local snap
    local what

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    local primary=$(get_primary $pool x)
    damage $dir $primary -2 snapset || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1
    for what in "$@" ; do
        if test $what = snap ; then
            expect_eio snap_io read $snap || return 1
        else
            expect_eio snap_io read || return 1
        fi
    done

    repair $(get_pg $pool x) || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

function TEST_repair_after_reads() {
    repair_after_reads $1 snap head || return 1
}

function TEST_repair_after_one_read() {
    repair_after_reads $1 head || return 1
}

# $pool is the cache tier of the pool base
function create_cache_tier() {
    create_replicated || return 1
    create_pool base 1 1 replicated || return 1
    ceph osd pool set base pg_autoscale_mode off || return 1
    wait_for_clean || return 1
    ceph osd tier add base $pool || return 1
    ceph osd tier cache-mode $pool writeback || return 1
    ceph osd tier set-overlay base $pool || return 1
}

# The clone was not flushed yet. If the cache tier takes it for one that is not
# there, it flushes and evicts the head, and the data of the clone is lost.
function TEST_cache_tier_keeps_damaged_clone() {
    local dir=$1
    local snap

    start_cluster $dir 3 || return 1
    create_cache_tier || return 1

    # without a hit set, each write is done in the cache tier
    local cache=$pool
    local pool=base
    write_x || return 1
    rados -p $cache ls | grep -qx x || return 1
    damage $dir $(get_primary $cache x) $snap _ || return 1
    wait_for_clean || return 1

    ! rados -p $cache cache-flush x || return 1
    repair $(get_pg $cache x) || return 1
    wait_for_clean || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

# A cache tier removes old hit sets, whatever state they are in
function cache_tier_removes_damaged_hit_set() {
    local dir=$1
    local how=$2

    start_cluster $dir 3 || return 1
    create_cache_tier || return 1
    ceph osd pool set $pool hit_set_count 1 || return 1
    ceph osd pool set $pool hit_set_period 1 || return 1
    ceph osd pool set $pool hit_set_type explicit_object || return 1
    local primary=$(get_primary $pool x)

    # A request that comes after the period stores a hit set
    for i in 1 2 3 ; do
        rados -p $pool put y $dir/ceph.conf || return 1
        sleep 2
    done
    kill_daemons $dir TERM osd.$primary || return 1
    local object
    object=$(_objectstore_tool_nodown $dir $primary --op list | \
        grep '"oid":"hit_set_') || return 1
    damage_attr $dir $primary "$object" snapset $how || return 1
    activate_osd $dir $primary $osd_args || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1

    local log=$dir/osd.$primary.log
    local before=$(grep -c "hit_set_trim removing" $log)
    for i in $(seq 1 60) ; do
        rados -p $pool put y $dir/ceph.conf || return 1
        test $(grep -c "hit_set_trim removing" $log) -gt $before && break
        sleep 2
    done
    test $(grep -c "hit_set_trim removing" $log) -gt $before || return 1
    grep "get_snapset_context Can't .* snapset" $log || return 1

    # The statistics are still right
    pg_deep_scrub $(get_pg $pool x) || return 1
    ! grep "stat mismatch" $log || return 1
    no_osd_aborted $dir || return 1
}

function TEST_cache_tier_removes_damaged_hit_set() {
    cache_tier_removes_damaged_hit_set $1 || return 1
}

function TEST_cache_tier_removes_hit_set_without_snapset() {
    cache_tier_removes_damaged_hit_set $1 remove || return 1
}

# The primary misses x. The only other OSD has a damaged copy, until a third one
# comes back.
function pull_damaged_copy() {
    local dir=$1
    local how=$2
    local snap

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    snap_io write zero || return 1
    local -a osds=($(get_osds $pool x))
    local primary=${osds[0]}

    kill_daemons $dir TERM osd.$primary || return 1
    wait_for_osd down $primary || return 1
    write_x || return 1
    kill_daemons $dir TERM osd.${osds[2]} || return 1
    wait_for_osd down ${osds[2]} || return 1
    damage $dir ${osds[1]} -2 snapset $how || return 1
    activate_osd $dir $primary $osd_args || return 1
    wait_for_string $dir/osd.$primary.log "$damaged_copy" || return 1

    activate_osd $dir ${osds[2]} $osd_args || return 1
    wait_for_clean || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

function TEST_pull_damaged_copy() {
    pull_damaged_copy $1 || return 1
}

function TEST_pull_copy_without_snapset() {
    pull_damaged_copy $1 remove || return 1
}

# Waits until the PG has one unfound object
function wait_for_unfound() {
    local pgid=$1

    for i in $(seq 1 120) ; do
        test "$(timeout 30 ceph pg $pgid list_unfound 2> /dev/null | \
            jq '.num_unfound')" = 1 && return 0
        sleep 1
    done
    return 1
}

# No OSD has a good copy when a new one needs x. The PG cannot recover it, but
# must go on without it.
function TEST_unfound_without_snapset() {
    local dir=$1
    local snap

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    local pgid=$(get_pg $pool x)
    local -a osds=($(get_osds $pool x))
    damage_all $dir -2 snapset remove || return 1

    # The primary stays the same
    ceph osd set norecover || return 1
    run_osd $dir 3 $osd_args || return 1
    ceph osd set-require-min-compat-client luminous || return 1
    ceph osd pg-upmap $pgid ${osds[0]} ${osds[1]} 3 || return 1
    ceph osd unset norecover || return 1

    wait_for_unfound $pgid || return 1
    grep "missing primary copy of .*:::x:head" $dir/osd.${osds[0]}.log || return 1
    grep "$damaged_copy" $dir/osd.${osds[0]}.log || return 1
    no_osd_aborted $dir || return 1
}

# Waits until the PG is active with this number of OSDs
function wait_for_active() {
    local pgid=$1
    local num=$2

    for i in $(seq 1 120) ; do
        timeout 30 ceph pg $pgid query 2> /dev/null | \
            jq -e "(.state | startswith(\"active\")) and (.acting | length == $num)" && \
            return 0
        sleep 1
    done
    return 1
}

# start_with_damaged_older_version DIR SIZE [OSD ARGS...]
# The newest version of x is lost. The primary has the version before that, which
# is the file "one", but its copy is damaged, so to revert x it has to use the one
# of the other OSD. Sets pgid, and osds: the primary, the other one and the lost one.
function start_with_damaged_older_version() {
    local dir=$1
    local size=$2
    local version
    shift 2

    start_cluster $dir 3 "$@" || return 1
    create_replicated || return 1
    ceph osd pool set $pool min_size 1 || return 1
    for version in one two ; do
        dd if=/dev/urandom of=$dir/$version bs=$size count=1 || return 1
    done
    rados -p $pool put x $dir/one || return 1
    pgid=$(get_pg $pool x)
    osds=($(get_osds $pool x))

    # Only the last OSD gets this write
    ceph osd set norecover || return 1
    for id in ${osds[0]} ${osds[1]} ; do
        kill_daemons $dir TERM osd.$id || return 1
        wait_for_osd down $id || return 1
    done
    rados -p $pool put x $dir/two || return 1

    # The others know of it when the last OSD goes away
    for id in ${osds[0]} ${osds[1]} ; do
        activate_osd $dir $id $osd_args || return 1
    done
    wait_for_active $pgid 3 || return 1
    kill_daemons $dir TERM osd.${osds[2]} || return 1
    wait_for_osd down ${osds[2]} || return 1
    ceph osd lost ${osds[2]} --yes-i-really-mean-it || return 1

    damage $dir ${osds[0]} -2 snapset || return 1
    wait_for_active $pgid 2 || return 1
    test "$(get_primary $pool x)" = "${osds[0]}" || return 1
    wait_for_unfound $pgid || return 1
}

function revert_x() {
    local dir=$1

    ceph pg $pgid mark_unfound_lost revert || return 1
    ceph osd unset norecover || return 1
    wait_for_string $dir/osd.${osds[0]}.log "need to pull prior_version" || return 1
}

# The same with a pull of 128 rounds. Each takes at least 0.15 seconds, because the
# OSD that sends x waits three times before it handles a request. The pull has begun
# when this returns: the primary has a context with the good snapset, while its
# damaged copy is still on disk.
function revert_x_slowly() {
    local dir=$1

    start_with_damaged_older_version $dir 512K --osd_recovery_max_chunk=4096 || return 1
    set_config osd ${osds[1]} osd_debug_inject_dispatch_delay_duration 0.05 || return 1
    set_config osd ${osds[1]} osd_debug_inject_dispatch_delay_probability 1 || return 1
    revert_x $dir || return 1
    wait_for_string $dir/osd.${osds[0]}.log "handle_pull_response .*:::x:head" || return 1
}

# x and its snapset are good on all OSDs, also on the one that was lost
function check_reverted_x() {
    local dir=$1

    activate_osd $dir ${osds[2]} $osd_args || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "${osds[0]}" || return 1
    rados -p $pool get x $dir/x || return 1
    cmp $dir/one $dir/x || return 1
    pg_deep_scrub $pgid || return 1
    ! ceph pg dump pgs | grep "^$pgid.*inconsistent" || return 1
    no_osd_aborted $dir || return 1
}

function TEST_revert_with_damaged_primary() {
    local dir=$1
    local pgid
    local -a osds

    start_with_damaged_older_version $dir 4096 || return 1
    revert_x $dir || return 1
    check_reverted_x $dir || return 1
}

# The primary looks at x again before the pull is complete, because each new osdmap
# queues the recovery of the PG.
function TEST_revert_with_damaged_primary_and_new_maps() {
    local dir=$1
    local pgid
    local -a osds

    revert_x_slowly $dir || return 1
    local log=$dir/osd.${osds[0]}.log
    local again="recover_primary .*:::x:head .*(recovering)"
    for i in $(seq 1 30) ; do
        ceph osd set noscrub || return 1
        ceph osd unset noscrub || return 1
        grep -q "$again" $log && break
    done
    grep "$again" $log || return 1

    # The return of the last OSD would start the pull again
    wait_for_string $log "pushed .*:::x:head to all replicas" || return 1
    check_reverted_x $dir || return 1
}

# The pull fails after its first round. The primary then has only its own copy.
function TEST_revert_with_damaged_primary_and_failed_pull() {
    local dir=$1
    local pgid
    local -a osds

    revert_x_slowly $dir || return 1
    local log=$dir/osd.${osds[0]}.log
    inject_eio rep data $pool x $dir 1 || return 1
    wait_for_string $log "on_failed_pull .*:::x:head from shard" || return 1
    wait_for_string $log " reverting .*:::x:head to" || return 1
    wait_for_string $log "pushed .*:::x:head to all replicas" || return 1
    check_reverted_x $dir || return 1
}

# wait_for_damaged_shard DIR PRIMARY DAMAGED FOUND_BY
# Waits until the log says that the attributes from the OSD DAMAGED are bad. FOUND_BY
# is who has to notice it: this OSD ("shard"), the "primary", or "either" of them.
function wait_for_damaged_shard() {
    local dir=$1
    local primary=$2
    local damaged=$3
    local found_by=$4

    for i in $(seq 1 $TIMEOUT) ; do
        if test $found_by != shard ; then
            grep "$damaged_copy" $dir/osd.$primary.log && return 0
        fi
        if test $found_by != primary ; then
            grep "object info attribute for .*:::x:head" \
                $dir/osd.$damaged.log && return 0
        fi
        sleep 1
    done
    return 1
}

# The primary misses x, and asks the OSD "damaged" for the attributes
function ec_recovery_reads_damaged_shard() {
    local dir=$1
    local primary=$2
    local damaged=$3
    local found_by=$4
    local attr=$5
    local how=$6
    local snap

    snap_io write zero || return 1
    kill_daemons $dir TERM osd.$primary || return 1
    wait_for_osd down $primary || return 1
    write_x || return 1
    damage $dir $damaged -2 $attr $how || return 1
    activate_osd $dir $primary $osd_args || return 1
    wait_for_damaged_shard $dir $primary $damaged $found_by || return 1
    wait_for_clean || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

function fast_ec_recovery_reads_damaged_shard() {
    local dir=$1
    shift

    start_cluster $dir 4 --osd_pool_default_flag_ec_optimizations=true || return 1
    create_ec_pool $pool true k=2 m=2 || return 1
    ceph osd pool set $pool allow_ec_optimizations true || return 1
    ceph osd pool set $pool pg_autoscale_mode off || return 1
    test "$(ceph osd pool get $pool supports_omap --format=json | \
            jq -r '.supports_omap')" = "true" || return 1
    wait_for_clean || return 1

    # shard 0 is rebuilt from 1 and 2, and shard 1 has no snapset
    local -a osds=($(get_osds $pool x))
    ec_recovery_reads_damaged_shard $dir ${osds[0]} ${osds[2]} "$@" || return 1
}

function TEST_ec_recovery_reads_damaged_snapset() {
    fast_ec_recovery_reads_damaged_shard $1 primary snapset || return 1
}

function TEST_ec_recovery_reads_shard_without_snapset() {
    fast_ec_recovery_reads_damaged_shard $1 primary snapset remove || return 1
}

function TEST_ec_recovery_reads_damaged_object_info() {
    fast_ec_recovery_reads_damaged_shard $1 shard _ || return 1
}

function TEST_ec_recovery_reads_shard_without_object_info() {
    fast_ec_recovery_reads_damaged_shard $1 shard _ remove || return 1
}

function legacy_ec_recovery_reads_damaged_shard() {
    local dir=$1
    shift

    start_cluster $dir 4 || return 1
    create_ec_pool $pool true k=2 m=2 || return 1
    test "$(ceph osd pool get $pool allow_ec_optimizations --format=json | \
            jq -r '.allow_ec_optimizations')" = "false" || return 1
    ceph osd pool set $pool pg_autoscale_mode off || return 1
    wait_for_clean || return 1

    # shard 0 is rebuilt from 1 and 2, and the OSD with the lower id sends the
    # attributes
    local -a osds=($(get_osds $pool x))
    local damaged=${osds[1]}
    test ${osds[2]} -lt $damaged && damaged=${osds[2]}
    ec_recovery_reads_damaged_shard $dir ${osds[0]} $damaged "$@" || return 1
}

function TEST_legacy_ec_recovery_reads_damaged_snapset() {
    legacy_ec_recovery_reads_damaged_shard $1 primary snapset || return 1
}

function TEST_legacy_ec_recovery_reads_shard_without_snapset() {
    legacy_ec_recovery_reads_damaged_shard $1 primary snapset remove || return 1
}

# In a legacy pool the shard may send its object_info without a look at it. Then the
# primary finds the damage.
function TEST_legacy_ec_recovery_reads_damaged_object_info() {
    legacy_ec_recovery_reads_damaged_shard $1 either _ || return 1
}

function TEST_legacy_ec_recovery_reads_shard_without_object_info() {
    legacy_ec_recovery_reads_damaged_shard $1 either _ remove || return 1
}

# Another OSD has to get x from the primary, whose copy is damaged
function replace_damaged_primary() {
    local dir=$1
    local how=$2

    local primary=$(get_primary $pool x)
    damage $dir $primary -2 snapset $how || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1

    ceph osd out $(get_not_primary $pool x) || return 1
    wait_for_string $dir/osd.$primary.log \
        "missing primary copy of .*:::x:head, will try copies on" || return 1
    wait_for_clean || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

function recovery_replaces_damaged_primary() {
    local dir=$1
    local how=$2
    local snap

    start_cluster $dir 4 || return 1
    create_replicated || return 1
    write_x || return 1
    replace_damaged_primary $dir $how || return 1
}

function TEST_recovery_replaces_damaged_primary() {
    recovery_replaces_damaged_primary $1 || return 1
}

function TEST_recovery_replaces_primary_without_snapset() {
    recovery_replaces_damaged_primary $1 remove || return 1
}

function backfill_replaces_damaged_primary() {
    local dir=$1
    local how=$2
    local snap

    # with a short log the new OSD cannot use it
    start_cluster $dir 4 \
        --osd_min_pg_log_entries=1 --osd_max_pg_log_entries=2 || return 1
    create_replicated || return 1
    write_x || return 1
    for i in $(seq 1 150) ; do
        rados -p $pool put y$i $dir/ceph.conf || return 1
    done
    local primary=$(get_primary $pool x)
    replace_damaged_primary $dir $how || return 1
    grep -q "recover_backfill (" $dir/osd.$primary.log || return 1
}

function TEST_backfill_replaces_damaged_primary() {
    backfill_replaces_damaged_primary $1 || return 1
}

function TEST_backfill_replaces_primary_without_snapset() {
    backfill_replaces_damaged_primary $1 remove || return 1
}

# Another OSD misses x, the copy of the primary is damaged, and recovery of the PG
# has to wait. Sets snap and primary.
function start_degraded_with_damaged_primary() {
    local dir=$1

    start_cluster $dir 3 || return 1
    create_replicated || return 1
    write_x || return 1
    primary=$(get_primary $pool x)
    local other=$(get_not_primary $pool x)

    ceph osd set norecover || return 1
    kill_daemons $dir TERM osd.$other || return 1
    wait_for_osd down $other || return 1
    snap_io write two $snap || return 1
    damage $dir $primary -2 snapset || return 1
    activate_osd $dir $other $osd_args || return 1
    test "$(get_primary $pool x)" = "$primary" || return 1
}

# x is "three" now
function check_recovered_x() {
    local dir=$1

    wait_for_clean || return 1
    test "$(snap_io read)" = three || return 1
    test "$(snap_io read $snap)" = one || return 1
    no_osd_aborted $dir || return 1
}

# A write to an object that is not on all OSDs recovers it first, also if
# recovery of the PG has to wait
function TEST_write_recovers_damaged_primary() {
    local dir=$1
    local snap
    local primary

    start_degraded_with_damaged_primary $dir || return 1
    snap_io write three $snap || return 1
    ceph osd unset norecover || return 1
    check_recovered_x $dir || return 1
}

# An OSD that is over osd_failsafe_full_ratio aborts when it gets the data of an
# object. So it must not ask for the good copy, and the write waits until there is
# space and recovery gets it. There is only one write, because the next one would
# find x missing, which is another case.
function TEST_write_with_damaged_primary_that_is_full() {
    local dir=$1
    local snap
    local primary

    start_degraded_with_damaged_primary $dir || return 1
    ceph tell osd.$primary injectfull failsafe || return 1
    wait_for_health OSD_FULL || return 1
    snap_io write-full-try three $snap &
    local writer=$!
    wait_for_string $dir/osd.$primary.log \
        ":::x:head .*, not recovering, out of space (failsafe)" || return 1

    # The OSD counts as full until it looks at its space again, and recovery before
    # that would abort it. The write would get ENOSPC as long as the pool is full.
    ceph tell osd.$primary injectfull none || return 1
    wait_for_health_gone OSD_FULL || return 1
    ceph osd unset norecover || return 1
    wait $writer || return 1
    check_recovered_x $dir || return 1
}

# An OSD that is backfilled has a damaged copy
function TEST_backfill_replaces_damaged_target() {
    local dir=$1
    local snap

    # with a short log the OSD cannot use it
    start_cluster $dir 3 \
        --osd_min_pg_log_entries=1 --osd_max_pg_log_entries=2 || return 1
    create_replicated || return 1
    write_x || return 1
    local target=$(get_not_primary $pool x)

    kill_daemons $dir TERM osd.$target || return 1
    wait_for_osd down $target || return 1
    for i in $(seq 1 150) ; do
        rados -p $pool put y$i $dir/ceph.conf || return 1
    done
    damage $dir $target -2 _ || return 1
    wait_for_clean || return 1
    grep "scan_range_replica: can't read object_info of .*:::x:head" \
        $dir/osd.$target.log || return 1

    local pgid=$(get_pg $pool x)
    pg_deep_scrub $pgid || return 1
    ! ceph pg dump pgs | grep "^$pgid.*inconsistent" || return 1
    check_x || return 1
    no_osd_aborted $dir || return 1
}

# The objects must stay in the source pool
function pool_migration_stops() {
    local dir=$1
    local attr=$2
    local snap

    start_cluster $dir 3 || return 1
    ceph config set global enable_experimental_unrecoverable_data_corrupting_features poolmigration || return 1
    ceph osd set-require-min-compat-client vampire || return 1
    create_replicated || return 1
    write_x || return 1
    damage_all $dir -2 $attr || return 1

    ceph osd pool migrate $pool --pool_type replicated --yes-i-really-mean-it || return 1
    local stopped=false
    for i in $(seq 1 120) ; do
        if ceph pg dump pgs_brief 2> /dev/null | grep migration_error ; then
            stopped=true
            break
        fi
        sleep 1
    done
    $stopped || return 1
    wait_for_string $dir/log "cannot migrate .*:::x:head, its attributes" || return 1
    no_osd_aborted $dir || return 1
}

function TEST_pool_migration_stops_at_damaged_snapset() {
    pool_migration_stops $1 snapset || return 1
}

function TEST_pool_migration_stops_at_damaged_object_info() {
    pool_migration_stops $1 _ || return 1
}

main osd-damaged-snapset "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && \
#   ../qa/run-standalone.sh osd-damaged-snapset.sh"
# End:
