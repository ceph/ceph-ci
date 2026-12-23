#!/usr/bin/env bash
#
# Copyright (C) 2017 Red Hat <contact@redhat.com>
#
#
# Author: Kefu Chai <kchai@redhat.com>
# Author: David Zafman <dzafman@redhat.com>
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

warnings=10

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7140" # git grep '\<7140\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "


    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
	# set warning amount in case default changes
        run_mon $dir a --mon_osd_warn_num_repaired=$warnings || return 1
	run_mgr $dir x || return 1
	ceph osd pool create foo 8 || return 1

        $func $dir || return 1
        teardown $dir || return 1
    done
}

function setup_osds() {
    local count=$1
    shift
    local type=$1

    for id in $(seq 0 $(expr $count - 1)) ; do
        run_osd${type} $dir $id || return 1
    done
    wait_for_clean || return 1
}

function get_state() {
    local pgid=$1
    local sname=state
    ceph --format json pg dump pgs 2>/dev/null | \
        jq -r ".pg_stats | .[] | select(.pgid==\"$pgid\") | .$sname"
}

function rados_put() {
    local dir=$1
    local poolname=$2
    local objname=${3:-SOMETHING}

    for marker in AAA BBB CCCC DDDD ; do
        printf "%*s" 1024 $marker
    done > $dir/ORIGINAL
    #
    # get and put an object, compare they are equal
    #
    rados --pool $poolname put $objname $dir/ORIGINAL || return 1
}

function rados_get() {
    local dir=$1
    local poolname=$2
    local objname=${3:-SOMETHING}
    local expect=${4:-ok}

    #
    # Expect a failure to get object
    #
    if [ $expect = "fail" ];
    then
        ! rados --pool $poolname get $objname $dir/COPY
        return
    fi
    #
    # Expect hang trying to get object
    #
    if [ $expect = "hang" ];
    then
        timeout 5 rados --pool $poolname get $objname $dir/COPY
        test "$?" = "124"
        return
    fi
    #
    # get an object, compare with $dir/ORIGINAL
    #
    rados --pool $poolname get $objname $dir/COPY || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    rm $dir/COPY
}

function rados_get_data() {
    local inject=$1
    shift
    local dir=$1

    local poolname=pool-rep
    local objname=obj-$inject-$$
    local pgid=$(get_pg $poolname $objname)

    rados_put $dir $poolname $objname || return 1
    inject_$inject rep data $poolname $objname $dir 0 || return 1
    rados_get $dir $poolname $objname || return 1

    wait_for_clean
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1
    flush_pg_stats
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "1" || return 1

    local object_osds=($(get_osds $poolname $objname))
    local primary=${object_osds[0]}
    local bad_peer=${object_osds[1]}
    inject_$inject rep data $poolname $objname $dir 0 || return 1
    inject_$inject rep data $poolname $objname $dir 1 || return 1
    # Force primary to pull from the bad peer, so we can repair it too!
    set_config osd $primary osd_debug_feed_pullee $bad_peer || return 1
    rados_get $dir $poolname $objname || return 1

    # Wait until automatic repair of bad peer is done
    wait_for_clean || return 1

    inject_$inject rep data $poolname $objname $dir 0 || return 1
    inject_$inject rep data $poolname $objname $dir 2 || return 1
    rados_get $dir $poolname $objname || return 1

    wait_for_clean
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "3" || return 1
    flush_pg_stats
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "4" || return 1

    inject_$inject rep data $poolname $objname $dir 0 || return 1
    inject_$inject rep data $poolname $objname $dir 1 || return 1
    inject_$inject rep data $poolname $objname $dir 2 || return 1
    rados_get $dir $poolname $objname hang || return 1

    wait_for_clean
    # After hang another repair couldn't happen, so count stays the same
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "3" || return 1
    flush_pg_stats
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "4" || return 1
}

function TEST_rados_get_with_eio() {
    local dir=$1

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1
    rados_get_data eio $dir || return 1

    delete_pool $poolname
}

# The source of a copy_from has a bad copy on the primary
function TEST_rados_copy_with_eio() {
    local dir=$1

    setup_osds 4 || return 1

    # one PG, so that the source and the target of a copy share it
    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local objname=obj-copy-$$
    local pgid=$(get_pg $poolname $objname)
    local object_osds=($(get_osds $poolname $objname))
    local primary=${object_osds[0]}
    local replica=${object_osds[1]}

    rados_put $dir $poolname $objname || return 1
    # copy in more than one step
    set_config osd $primary osd_copyfrom_max_chunk 1024 || return 1

    # The object is repaired, and the copy goes on.  With recovery paused this
    # only works if the op that finds the error starts the repair: nothing else
    # does, and no other op may touch the object before the copy is done.
    ceph osd set norecover || return 1
    inject_eio rep data $poolname $objname $dir 0 || return 1
    timeout 60 rados --pool $poolname cp $objname $objname-1 || return 1
    ceph osd unset norecover || return 1
    rados_get $dir $poolname $objname-1 || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1

    # A PG that is not clean cannot repair the object.  The copy must fail
    # then: it must not wait, with its target locked, for the PG to be clean.
    ceph osd set noout || return 1
    kill_daemons $dir TERM osd.$replica || return 1
    ceph osd down $replica || return 1
    for i in $(seq 1 60) ; do
        get_state $pgid | grep -q undersized && break
        sleep 1
    done
    get_state $pgid | grep -q undersized || return 1
    inject_eio rep data $poolname $objname $dir 0 || return 1
    timeout 60 rados --pool $poolname cp $objname $objname-2 2> $dir/cp.err
    test $? = 1 || return 1
    grep -q "Input/output error" $dir/cp.err || return 1

    activate_osd $dir $replica || return 1
    ceph osd unset noout || return 1
    wait_for_clean || return 1
    timeout 60 rados --pool $poolname cp $objname $objname-2 || return 1
    rados_get $dir $poolname $objname-2 || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "2" || return 1

    delete_pool $poolname
}

# An OSD that is over osd_failsafe_full_ratio must not get an object from
# another one: it aborts when the data arrives.
function TEST_rados_eio_failsafe_full() {
    local dir=$1

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local objname=obj-full-$$
    local primary=$(get_primary $poolname $objname)
    rados_put $dir $poolname $objname || return 1
    set_config osd $primary osd_recovery_retry_interval 2 || return 1

    # A pool for the target of the copy.  A pool is full, so that clients cannot
    # write to it, if its CRUSH rule can reach a full OSD, wherever its PGs are.
    # So this one needs a rule of its own, for an OSD that does not get full.
    local other=$(expr \( $primary + 1 \) % 4)
    ceph osd crush rm-device-class osd.$other || return 1
    ceph osd crush set-device-class other osd.$other || return 1
    ceph osd crush rule create-replicated other default osd other || return 1
    ceph config set global mon_allow_pool_size_one true || return 1
    create_pool target 1 1 replicated other || return 1
    ceph osd pool set target size 1 --yes-i-really-mean-it || return 1
    wait_for_clean || return 1

    inject_eio rep data $poolname $objname $dir 0 || return 1
    ceph tell osd.$primary injectfull failsafe || return 1
    # Recovery looks at the map to see which OSD is full
    local is_full=".osds[] | select(.osd == $primary) | .state | index(\"full\")"
    for i in $(seq 1 60) ; do
        ceph osd dump --format=json | jq -e "$is_full" > /dev/null && break
        sleep 1
    done
    ceph osd dump --format=json | jq -e "$is_full" > /dev/null || return 1

    # the copy fails, and does not wait with its target locked
    timeout 60 rados --pool $poolname --target-pool target \
        cp $objname $objname 2> $dir/cp.err
    test $? = 1 || return 1
    grep -q "Input/output error" $dir/cp.err || return 1

    # A read waits for space: the one that finds the error, and one that finds
    # the object missing
    rados_get $dir $poolname $objname hang || return 1
    rados_get $dir $poolname $objname hang || return 1
    kill -0 $(cat $dir/osd.$primary.pid) || return 1
    # both have got to the OSD
    COUNT=$(grep -c "object .*$objname.*, not recovering, out of space" \
        $dir/osd.$primary.log)
    test "$COUNT" -ge 2 || return 1

    ceph tell osd.$primary injectfull none || return 1
    rados_get $dir $poolname $objname || return 1
    test "$(get_primary $poolname $objname)" = "$primary" || return 1
    wait_for_clean || return 1
}

# The copy on the primary can be read, but it is not what was written
function TEST_rados_copy_with_bad_digest() {
    local dir=$1

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local objname=obj-digest-$$
    local pgid=$(get_pg $poolname $objname)
    local primary=$(get_primary $poolname $objname)

    rados_put $dir $poolname $objname || return 1
    printf "%*s" $(stat -c %s $dir/ORIGINAL) BAD > $dir/CORRUPT
    objectstore_tool $dir $primary $objname set-bytes $dir/CORRUPT || return 1
    test "$(get_primary $poolname $objname)" = "$primary" || return 1

    timeout 60 rados --pool $poolname cp $objname $objname-1 || return 1
    grep -q "full-object read crc .* on .*$objname" $dir/osd.$primary.log || return 1
    rados_get $dir $poolname $objname-1 || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1
    rados_get $dir $poolname $objname || return 1

    delete_pool $poolname
}

# Wait until an op on the object has an event with this text
function wait_for_op_event() {
    local osd=$1
    local objname=$2
    local text=$3

    for i in $(seq 1 60) ; do
        ceph tell osd.$osd dump_ops_in_flight | jq -e ".ops[] |
            select(.description | contains(\"$objname\")) |
            select(tostring | contains(\"$text\"))" > /dev/null && return 0
        sleep 1
    done
    return 1
}

# Wait until the log has this text so many times
function wait_for_log() {
    local log=$1
    local text=$2
    local count=$3

    for i in $(seq 1 60) ; do
        test $(grep -c -e "$text" $log) -ge $count && return 0
        sleep 1
    done
    return 1
}

# A cache flush reads the object from the cache pool without a lock.  While a
# write of the object is not committed, the object cannot be repaired.
function TEST_cache_flush_with_eio() {
    local dir=$1
    # The primary answers no reads once the lease from the stopped OSD is over.
    # Make it 100 seconds long.
    local -x CEPH_ARGS="$CEPH_ARGS --osd_pool_default_read_lease_ratio=5"

    setup_osds 4 || return 1

    ceph config set global mon_allow_pool_size_one true || return 1
    create_pool base 8 8 || return 1
    ceph osd pool set base size 1 --yes-i-really-mean-it || return 1
    create_pool cache 1 1 || return 1
    ceph osd tier add base cache || return 1
    ceph osd tier cache-mode cache writeback || return 1
    ceph osd tier set-overlay base cache || return 1
    wait_for_clean || return 1

    local cache_osds=($(get_osds cache obj))
    local primary=${cache_osds[0]}
    local replica=${cache_osds[1]}
    local stopped=${cache_osds[2]}
    # the base pool must work without the OSD that will be stopped
    local objname
    for i in $(seq 1 100) ; do
        objname=obj-flush-$i
        test "$(get_osds base $objname)" != "$stopped" && break
    done
    local pgid=$(get_pg cache $objname)

    rados_put $dir cache $objname || return 1
    inject_eio rep data cache $objname $dir 0 || return 1
    # a repair would be done before the stopped OSD commits the write
    set_config osd $primary osd_debug_feed_pullee $replica || return 1

    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$stopped.pid) || return 1
    timeout 120 rados --pool cache setxattr $objname key value &
    local write_pid=$!
    wait_for_op_event $primary $objname "waiting for subops" || return 1
    timeout 60 rados --pool cache cache-try-flush $objname 2> $dir/flush.err
    test $? = 1 || return 1
    grep -q "Device or resource busy" $dir/flush.err || return 1

    kill -CONT $(cat $dir/osd.$stopped.pid) || return 1
    wait $write_pid || return 1
    ceph osd unset nodown || return 1
    grep -q "rep_repair_primary_object .*$objname.* is in use" $dir/osd.$primary.log || return 1

    # now it can be repaired
    timeout 60 rados --pool cache cache-flush $objname || return 1
    rados_get $dir cache $objname || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1
}

# A pool with one PG whose objects can be flushed to the pool "chunks"
function create_dedup_pool() {
    local poolname=$1

    create_pool chunks 8 8 || return 1
    create_pool $poolname 1 1 || return 1
    ceph osd pool set $poolname fingerprint_algorithm sha1 || return 1
    ceph osd pool set $poolname dedup_chunk_algorithm fastcdc || return 1
    ceph osd pool set $poolname dedup_cdc_chunk_size 4096 || return 1
    ceph osd pool set $poolname dedup_tier chunks || return 1
    wait_for_clean || return 1
}

# A dedup flush must not make chunks from a copy that can be read, but is not
# what was written: once the object is evicted they are all that is left.
function TEST_tier_flush_with_bad_digest() {
    local dir=$1

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_dedup_pool $poolname || return 1

    local objname=obj-digest-$$
    local pgid=$(get_pg $poolname $objname)
    local primary=$(get_primary $poolname $objname)

    rados_put $dir $poolname $objname || return 1
    printf "%*s" $(stat -c %s $dir/ORIGINAL) BAD > $dir/CORRUPT
    objectstore_tool $dir $primary $objname set-bytes $dir/CORRUPT || return 1
    test "$(get_primary $poolname $objname)" = "$primary" || return 1

    timeout 60 rados --pool $poolname tier-flush $objname || return 1
    test -n "$(rados --pool chunks ls)" || return 1
    timeout 60 rados --pool $poolname tier-evict $objname || return 1
    # this gets the data from the chunks
    rados_get $dir $poolname $objname || return 1

    grep -q "full-object read crc .* on .*$objname" $dir/osd.$primary.log || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1

    # If all copies are the same and only the digest does not match, a repair
    # does not help.  No OSD sees that if it sends the object in pieces.  The
    # flush must fail then, and not repair the object again and again.
    local object_osds=($(get_osds $poolname $objname-2))
    rados_put $dir $poolname $objname-2 || return 1
    for osd in ${object_osds[@]} ; do
        objectstore_tool $dir $osd $objname-2 set-bytes $dir/CORRUPT || return 1
    done
    for osd in ${object_osds[@]} ; do
        set_config osd $osd osd_recovery_max_chunk 1024 || return 1
    done
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    timeout 60 rados --pool $poolname tier-flush $objname-2 2> $dir/flush.err
    test $? = 1 || return 1
    grep -q "Input/output error" $dir/flush.err || return 1
    wait_for_clean || return 1
    test "$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')" = \
        "$(expr $COUNT + 1)" || return 1
}

# A dedup flush reads the object to cut it into chunks
function TEST_tier_flush_with_eio() {
    local dir=$1
    # as in TEST_cache_flush_with_eio
    local -x CEPH_ARGS="$CEPH_ARGS --osd_pool_default_read_lease_ratio=5"

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_dedup_pool $poolname || return 1

    local objname=obj-flush-$$
    local pgid=$(get_pg $poolname $objname-1)
    local object_osds=($(get_osds $poolname $objname-1))
    local primary=${object_osds[0]}
    local replica=${object_osds[1]}
    local stopped=${object_osds[2]}

    rados_put $dir $poolname $objname-1 || return 1
    inject_eio rep data $poolname $objname-1 $dir 0 || return 1
    timeout 60 rados --pool $poolname tier-flush $objname-1 || return 1
    test -n "$(rados --pool chunks ls)" || return 1
    rados_get $dir $poolname $objname-1 || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "1" || return 1

    # The flush shares the write lock with a write that is not committed yet.
    # The repair has to wait for that.
    rados_put $dir $poolname $objname-2 || return 1
    inject_eio rep data $poolname $objname-2 $dir 0 || return 1
    # a repair would be done before the stopped OSD commits the write
    set_config osd $primary osd_debug_feed_pullee $replica || return 1
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$stopped.pid) || return 1
    timeout 120 rados --pool $poolname setxattr $objname-2 key value &
    local write_pid=$!
    wait_for_op_event $primary $objname-2 "waiting for subops" || return 1
    timeout 60 rados --pool $poolname tier-flush $objname-2 &
    local flush_pid=$!
    wait_for_op_event $primary $objname-2 "waiting for rw locks" || return 1
    kill -CONT $(cat $dir/osd.$stopped.pid) || return 1
    wait $write_pid || return 1
    wait $flush_pid || return 1
    ceph osd unset nodown || return 1
    grep -q "rep_repair_primary_object .*$objname-2.* is in use" $dir/osd.$primary.log || return 1
    rados_get $dir $poolname $objname-2 || return 1
    wait_for_clean || return 1
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "2" || return 1
}

# A read finds a bad copy on the primary while the PG is repaired, and waits. The
# repair has found another bad copy there.
function TEST_rados_get_with_eio_during_repair() {
    local dir=$1

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local badobj=obj-bad-$$
    local lostobj=obj-lost-$$
    local pgid=$(get_pg $poolname $badobj)
    local primary=$(get_primary $poolname $badobj)
    local log=$dir/osd.$primary.log
    local asok=$(get_asok_path osd.$primary)

    rados_put $dir $poolname $badobj || return 1
    rados_put $dir $poolname $lostobj || return 1
    inject_eio rep data $poolname $badobj $dir 0 || return 1
    # no copy of this one can be read, so that the read is still waiting when
    # the repair ends
    for i in 0 1 2 ; do
        inject_eio rep data $poolname $lostobj $dir $i || return 1
    done

    # The repair begins, and waits before it looks at the objects
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid block || return 1
    ceph pg repair $pgid || return 1
    for i in $(seq 1 60) ; do
        grep -q "state -->> Session/Act/RangeBlocked" $log && break
        sleep 1
    done
    grep -q "state -->> Session/Act/RangeBlocked" $log || return 1

    rados_get $dir $poolname $lostobj hang || return 1
    grep -q "rep_repair_primary_object .*$lostobj" $log || return 1

    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid unblock || return 1
    for i in $(seq 1 60) ; do
        grep -q "$pgid repair .* errors, .* fixed" $log && break
        kill -0 $(cat $dir/osd.$primary.pid) || return 1
        sleep 1
    done
    grep -q "$pgid repair .* errors, .* fixed" $log || return 1

    # It was the repair that got the other object back, and not this read
    rados_get $dir $poolname $badobj || return 1
    ! grep -q "rep_repair_primary_object .*$badobj" $log || return 1
    kill -0 $(cat $dir/osd.$primary.pid) || return 1

    for i in $(seq 1 60) ; do
        ceph pg $pgid list_unfound | grep -q $lostobj && break
        sleep 1
    done
    ceph pg $pgid mark_unfound_lost delete || return 1
    wait_for_clean || return 1
}

# A repair has found bad copies.  Before it ends, the objects are overwritten or
# deleted.
function TEST_rados_change_during_repair() {
    local dir=$1
    # the repair looks at 5 objects first, and then at the rest
    local -x CEPH_ARGS="$CEPH_ARGS --osd_scrub_chunk_min=5 --osd_scrub_chunk_max=5"

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    for i in $(seq 1 8) ; do
        rados_put $dir $poolname obj-$i || return 1
    done
    # these are listed in the order in which they are scrubbed
    local -a objs=($(rados --pool $poolname ls))
    test ${#objs[@]} = 8 || return 1
    local written=${objs[0]}
    local deleted=${objs[1]}
    local deleted_rep=${objs[2]}

    local pgid=$(get_pg $poolname $written)
    local -a object_osds=($(get_osds $poolname $written))
    local primary=${object_osds[0]}
    local stopped=${object_osds[2]}
    local log=$dir/osd.$primary.log
    local asok=$(get_asok_path osd.$primary)

    inject_eio rep data $poolname $written $dir 0 || return 1
    inject_eio rep data $poolname $deleted $dir 0 || return 1
    inject_eio rep data $poolname $deleted_rep $dir 1 || return 1

    # The repair waits before it looks at the first objects ...
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid block || return 1
    ceph pg repair $pgid || return 1
    wait_for_log $log "state -->> Session/Act/RangeBlocked" 1 || return 1

    # ... and again when it has compared them.  The stopped OSD keeps it from
    # going on before it is told to wait.
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$stopped.pid) || return 1
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid unblock || return 1
    wait_for_log $log "state -->> Session/Act/WaitReplicas" 1 || return 1
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid block || return 1
    kill -CONT $(cat $dir/osd.$stopped.pid) || return 1
    ceph osd unset nodown || return 1
    wait_for_log $log "state -->> Session/Act/RangeBlocked" 2 || return 1

    echo "written during the repair" > $dir/CHANGED
    timeout 60 rados --pool $poolname put $written $dir/CHANGED || return 1
    timeout 60 rados --pool $poolname rm $deleted || return 1
    timeout 60 rados --pool $poolname rm $deleted_rep || return 1
    test $(grep -c "object_changed: " $log) -ge 3 || return 1

    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid unblock || return 1
    wait_for_log $log "$pgid repair .* errors, .* fixed" 1 || return 1

    # Nothing is unfound, and it was the repair that got the new data back
    timeout 60 rados --pool $poolname get $written $dir/COPY || return 1
    cmp $dir/CHANGED $dir/COPY || return 1
    ! grep -q "rep_repair_primary_object .*$written" $log || return 1
    timeout 60 rados --pool $poolname ls > $dir/LIST || return 1
    test $(wc -l < $dir/LIST) = 6 || return 1
    timeout 60 rados --pool $poolname put $deleted $dir/CHANGED || return 1
    timeout 60 rados --pool $poolname put $deleted_rep $dir/CHANGED || return 1
    wait_for_clean || return 1
    ! grep -q "unfound? 1" $log || return 1
    kill -0 $(cat $dir/osd.$primary.pid) || return 1
}

# A repair has found a bad copy of a hit set.  Before it ends, the hit set is
# replaced by a newer one.
function TEST_hit_set_trim_during_repair() {
    local dir=$1
    # the repair looks at 5 objects first, and then at the rest
    local -x CEPH_ARGS="$CEPH_ARGS --osd_scrub_chunk_min=5 --osd_scrub_chunk_max=5"

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    # only a tier can have hit sets
    ceph osd tier add foo $poolname || return 1
    wait_for_clean || return 1

    for i in $(seq 1 8) ; do
        rados_put $dir $poolname obj-$i || return 1
    done
    local pgid=$(get_pg $poolname obj-1)
    local -a object_osds=($(get_osds $poolname obj-1))
    local primary=${object_osds[0]}
    local replica=${object_osds[1]}
    local stopped=${object_osds[2]}
    local log=$dir/osd.$primary.log
    local asok=$(get_asok_path osd.$primary)

    ceph osd pool set $poolname hit_set_count 2 || return 1
    ceph osd pool set $poolname hit_set_period 1 || return 1
    ceph osd pool set $poolname hit_set_type bloom || return 1

    # The first op after each period writes a hit set.  They are scrubbed before
    # the other objects.  A listing of the pool does not have them.
    for i in $(seq 1 30) ; do
        rados_put $dir $poolname obj-1 || return 1
        sleep 2
        test $(grep -c "hit_set_persist archive " $log) = 2 && break
    done
    test $(grep -c "hit_set_persist archive " $log) = 2 || return 1
    # there are spaces in the name, and colons, which are escaped in the log
    local logged="$(sed -n 's/.*hit_set_persist archive .*:\(hit_set_.*\):head$/\1/p' $log | head -1)"
    local oldest="${logged//%3a/:}"

    echo "not a hit set" > $dir/CORRUPT
    objectstore_tool $dir $replica "$oldest" set-bytes $dir/CORRUPT || return 1
    test "$(get_primary $poolname obj-1)" = "$primary" || return 1

    # as in TEST_rados_change_during_repair
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid block || return 1
    ceph pg repair $pgid || return 1
    wait_for_log $log "state -->> Session/Act/RangeBlocked" 1 || return 1
    ceph osd set nodown || return 1
    kill -STOP $(cat $dir/osd.$stopped.pid) || return 1
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid unblock || return 1
    wait_for_log $log "state -->> Session/Act/WaitReplicas" 1 || return 1
    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid block || return 1
    kill -CONT $(cat $dir/osd.$stopped.pid) || return 1
    ceph osd unset nodown || return 1
    wait_for_log $log "state -->> Session/Act/RangeBlocked" 2 || return 1

    ! grep -q "hit_set_trim removing " $log || return 1
    # a write could have to wait for the scrub
    timeout 60 rados --pool $poolname get obj-1 $dir/COPY || return 1
    wait_for_log $log "hit_set_trim removing .*$logged" 1 || return 1

    CEPH_ARGS='' ceph --admin-daemon $asok scrubdebug $pgid unblock || return 1
    wait_for_log $log "$pgid repair .* errors, .* fixed" 1 || return 1

    wait_for_clean || return 1
    grep -q "force_object_missing .*hit_set_.* has been deleted" $log || return 1
    ! grep -q "unfound? 1" $log || return 1
    kill -0 $(cat $dir/osd.$primary.pid) || return 1
}

function TEST_rados_repair_warning() {
    local dir=$1
    local OBJS=$(expr $warnings + 1)

    setup_osds 4 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    local poolname=pool-rep
    local objbase=obj-warn
    local inject=eio

   for i in $(seq 1 $OBJS)
    do
      rados_put $dir $poolname ${objbase}-$i || return 1
      inject_$inject rep data $poolname ${objbase}-$i $dir 0 || return 1
      rados_get $dir $poolname ${objbase}-$i || return 1
    done
    local pgid=$(get_pg $poolname ${objbase}-1)

    local object_osds=($(get_osds $poolname ${objbase}-1))
    local primary=${object_osds[0]}
    local bad_peer=${object_osds[1]}

    wait_for_clean
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "$OBJS" || return 1
    flush_pg_stats
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "$OBJS" || return 1

    ceph health | grep -q "Too many repaired reads on 1 OSDs" || return 1
    ceph health detail | grep -q "osd.$primary had $OBJS reads repaired" || return 1

    ceph health mute OSD_TOO_MANY_REPAIRS
    set -o pipefail
    # Should mute this
    ceph health | $(! grep -q "Too many repaired reads on 1 OSDs") || return 1
    set +o pipefail

    ceph health unmute OSD_TOO_MANY_REPAIRS
    ceph tell osd.$primary clear_shards_repaired
    sleep 10

    set -o pipefail
    # Should clear this
    ceph health | $(! grep -q "Too many repaired reads on 1 OSDs") || return 1
    set +o pipefail

    ceph tell osd.$primary clear_shards_repaired $OBJS
    sleep 10

    for i in $(seq 1 $OBJS)
     do
       inject_$inject rep data $poolname ${objbase}-$i $dir 0 || return 1
       inject_$inject rep data $poolname ${objbase}-$i $dir 1 || return 1
       # Force primary to pull from the bad peer, so we can repair it too!
       set_config osd $primary osd_debug_feed_pullee $bad_peer || return 1
       rados_get $dir $poolname ${objbase}-$i || return 1
    done

    wait_for_clean
    COUNT=$(ceph pg $pgid query | jq '.info.stats.stat_sum.num_objects_repaired')
    test "$COUNT" = "$(expr $OBJS \* 2)" || return 1
    flush_pg_stats
    COUNT=$(ceph pg dump --format=json-pretty | jq ".pg_map.osd_stats_sum.num_shards_repaired")
    test "$COUNT" = "$(expr $OBJS \* 3)" || return 1

    # Give mon a chance to notice additional OSD and reset num_shards_repaired
    # The default tick time is 5 seconds
    CHECKTIME=10
    LOOPS=0
    while(true)
    do
      sleep 1
      if ceph health | grep -q "Too many repaired reads on 2 OSDs"
      then
	      break
      fi
      LOOPS=$(expr $LOOPS + 1)
      if test "$LOOPS" = "$CHECKTIME"
      then
	      echo "Too many repaired reads not seen after $CHECKTIME seconds"
	      return 1
      fi
    done
    ceph health detail | grep -q "osd.$primary had $(expr $OBJS \* 2) reads repaired" || return 1
    ceph health detail | grep -q "osd.$bad_peer had $OBJS reads repaired" || return 1

    delete_pool $poolname
}

function dump_ops_in_flight() {
    CEPH_ARGS='' ceph --admin-daemon $(get_asok_path osd.$1) dump_ops_in_flight
}

# A read waits for the PG to get clean, so that the object can be repaired.
# When another OSD becomes the primary, the client sends the read to that one,
# and the first one must not keep it.
function TEST_rep_repair_wait_new_primary() {
    local dir=$1
    local waits="waiting for clean to repair"

    setup_osds 3 || return 1

    local poolname=pool-rep
    create_pool $poolname 1 1 || return 1
    # one more than there are OSDs: the PG does not get clean
    ceph osd pool set $poolname size 4 || return 1
    rados_put $dir $poolname obj || return 1
    local pgid=$(get_pg $poolname obj)
    for i in $(seq 1 60) ; do
        get_state $pgid | grep -q active+undersized && break
        sleep 1
    done
    get_state $pgid | grep -q active+undersized || return 1

    local primary=$(get_primary $poolname obj)
    inject_eio rep data $poolname obj $dir 0 || return 1
    timeout 120 rados --pool $poolname get obj $dir/COPY &
    local client=$!
    for i in $(seq 1 60) ; do
        dump_ops_in_flight $primary | grep -q "$waits" && break
        sleep 1
    done
    dump_ops_in_flight $primary | grep -q "$waits" || return 1

    ceph osd primary-affinity osd.$primary 0 || return 1
    wait $client || return 1
    diff $dir/ORIGINAL $dir/COPY || return 1
    test "$(get_primary $poolname obj)" != "$primary" || return 1
    dump_ops_in_flight $primary > $dir/ops || return 1
    ! grep "$waits" $dir/ops || return 1

    rm -f $dir/ORIGINAL $dir/COPY $dir/ops
    delete_pool $poolname
}

# Test backfill with unfound object
function TEST_rep_backfill_unfound() {
    local dir=$1
    local objname=myobject
    local lastobj=300
    # Must be between 1 and $lastobj
    local testobj=obj250

    export CEPH_ARGS
    CEPH_ARGS+=' --osd_min_pg_log_entries=5 --osd_max_pg_log_entries=10'
    setup_osds 3 || return 1

    local poolname=test-pool
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    ceph pg dump pgs

    rados_put $dir $poolname $objname || return 1

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    kill_daemons $dir TERM osd.${last_osd} 2>&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    ceph pg dump pgs

    dd if=/dev/urandom of=${dir}/ORIGINAL bs=1024 count=4
    for i in $(seq 1 $lastobj)
    do
      rados --pool $poolname put obj${i} $dir/ORIGINAL || return 1
    done

    inject_eio rep data $poolname $testobj $dir 0 || return 1
    inject_eio rep data $poolname $testobj $dir 1 || return 1

    activate_osd $dir ${last_osd} || return 1
    ceph osd in ${last_osd} || return 1

    sleep 15

    for tmp in $(seq 1 360); do
      state=$(get_state 2.0)
      echo $state | grep backfill_unfound
      if [ "$?" = "0" ]; then
        break
      fi
      echo "$state "
      sleep 1
    done

    ceph pg dump pgs
    ceph pg 2.0 list_unfound | grep -q $testobj || return 1

    # Command should hang because object is unfound
    timeout 5 rados -p $poolname get $testobj $dir/CHECK
    test $? = "124" || return 1

    ceph pg 2.0 mark_unfound_lost delete

    wait_for_clean || return 1

    for i in $(seq 1 $lastobj)
    do
      if [ obj${i} = "$testobj" ]; then
        # Doesn't exist anymore
        ! rados -p $poolname get $testobj $dir/CHECK || return 1
      else
        rados --pool $poolname get obj${i} $dir/CHECK || return 1
        diff -q $dir/ORIGINAL $dir/CHECK || return 1
      fi
    done

    rm -f ${dir}/ORIGINAL ${dir}/CHECK

    delete_pool $poolname
}

# Test recovery with unfound object
function TEST_rep_recovery_unfound() {
    local dir=$1
    local objname=myobject
    local lastobj=100
    # Must be between 1 and $lastobj
    local testobj=obj75

    setup_osds 3 || return 1

    local poolname=test-pool
    create_pool $poolname 1 1 || return 1
    wait_for_clean || return 1

    ceph pg dump pgs

    rados_put $dir $poolname $objname || return 1

    local -a initial_osds=($(get_osds $poolname $objname))
    local last_osd=${initial_osds[-1]}
    kill_daemons $dir TERM osd.${last_osd} 2>&2 < /dev/null || return 1
    ceph osd down ${last_osd} || return 1
    ceph osd out ${last_osd} || return 1

    ceph pg dump pgs

    dd if=/dev/urandom of=${dir}/ORIGINAL bs=1024 count=4
    for i in $(seq 1 $lastobj)
    do
      rados --pool $poolname put obj${i} $dir/ORIGINAL || return 1
    done

    inject_eio rep data $poolname $testobj $dir 0 || return 1
    inject_eio rep data $poolname $testobj $dir 1 || return 1

    activate_osd $dir ${last_osd} || return 1
    ceph osd in ${last_osd} || return 1

    sleep 15

    for tmp in $(seq 1 100); do
      state=$(get_state 2.0)
      echo $state | grep -v recovering
      if [ "$?" = "0" ]; then
        break
      fi
      echo "$state "
      sleep 1
    done

    ceph pg dump pgs
    ceph pg 2.0 list_unfound | grep -q $testobj || return 1

    # Command should hang because object is unfound
    timeout 5 rados -p $poolname get $testobj $dir/CHECK
    test $? = "124" || return 1

    ceph pg 2.0 mark_unfound_lost delete

    wait_for_clean || return 1

    for i in $(seq 1 $lastobj)
    do
      if [ obj${i} = "$testobj" ]; then
        # Doesn't exist anymore
        ! rados -p $poolname get $testobj $dir/CHECK || return 1
      else
        rados --pool $poolname get obj${i} $dir/CHECK || return 1
        diff -q $dir/ORIGINAL $dir/CHECK || return 1
      fi
    done

    rm -f ${dir}/ORIGINAL ${dir}/CHECK

    delete_pool $poolname
}

main osd-rep-recov-eio.sh "$@"

# Local Variables:
# compile-command: "cd ../../../build ; make -j4 && ../qa/run-standalone.sh osd-rep-recov-eio.sh"
# End:
