#!/usr/bin/env bash
# A write that is past the check for a scrub can take long before it gets a
# version, and a scrub cannot find it in the log until then. The scrub has to
# wait for it, or it can see the object before the write on one OSD and after
# it on another.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/scrub-running-write.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7268" # git grep '\<7268\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

OSDS="0 1 2"

# The pools rep and ec with one PG each
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in $OSDS; do
        # The options for injectdataerr must be there when the OSD starts.
        run_store_osd $dir $id --debug-osd=20 \
            --bluestore-debug-inject-read-err=true \
            --seastore-debug-inject-read-err=true || return 1
    done
    # The first 16 KiB of an object are on shard 0, the next on shard 1.
    ceph osd erasure-code-profile set ecprofile k=2 m=1 stripe_unit=16K \
        crush-failure-domain=osd || return 1
    create_pool ec 1 1 erasure ecprofile || return 1
    ceph osd pool set ec allow_ec_overwrites true || return 1
    ceph osd pool set ec min_size 2 || return 1
    create_pool rep 1 1 || return 1
    wait_for_clean || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep -l 'Stopping all shards\|ceph_assert\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

function same_data() {
    local file=$1
    local pool=$2
    local out=$(mktemp)
    timeout 60 rados -p $pool get obj $out && cmp $file $out
    local rc=$?
    rm -f $out
    [ $rc = 0 ] || echo "WRONG: obj in pool $pool has the wrong data"
    return $rc
}

function scrub_is_clean() {
    local pool=$1
    if ! pg_deep_scrub $(get_pg $pool obj); then
        echo "WRONG: the scrub does not end"
        return 1
    fi
    if ceph pg ls-by-pool $pool | grep inconsistent; then
        echo "WRONG: pool $pool is inconsistent"
        return 1
    fi
}

# lines <file> <text> [<text>]: how many lines have the text, or both
function lines() {
    grep -F -- "$2" $1 | grep -c -F -- "${3:-$2}"
}

# wait_for_line <number> <file> <text> [<text>]: until there are more than that
function wait_for_line() {
    local before=$1
    shift
    local i
    for ((i = 0; i < 40; i++)); do
        [ $(lines "$@") -gt $before ] && return 0
        sleep 1
    done
    return 1
}

# scrub_during_write <pool> <log of the primary> <command that lets the write
# go on> <write>...
#
# Start a scrub while the write has no version yet.
function scrub_during_write() {
    local pool=$1
    local log=$2
    local go_on=$3
    shift 3
    local pgid=$(get_pg $pool obj)

    local writes=$(lines $log ':::obj:' 'past scrub blocker')
    "$@" &
    local client=$!
    if ! wait_for_line $writes $log ':::obj:' 'past scrub blocker'; then
        echo "SETUP FAILED: the write did not start"
        return 1
    fi
    local stamp=$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)
    local waits=$(lines $log 'waiting for in-flight writes to [')
    ceph pg deep-scrub $pgid || return 1
    local result=0
    if ! wait_for_line $waits $log 'waiting for in-flight writes to ['; then
        echo "WRONG: the scrub did not wait for the write"
        result=1
    elif ! kill -0 $client; then
        echo "SETUP FAILED: the write was done before the scrub"
        result=1
    fi
    $go_on || return 1
    if ! wait $client; then
        echo "WRONG: the write failed"
        result=1
    fi
    [ $result = 0 ] || return 1
    wait_for_clean || return 1
    # An interval change ends the scrub, so it may be this one or a new one.
    if [ "$go_on" != repeer_and_continue ] &&
            ! wait_for_scrub $pgid "$stamp" last_deep_scrub_stamp; then
        echo "WRONG: the scrub does not end"
        return 1
    fi
    if ceph pg ls-by-pool $pool | grep inconsistent; then
        echo "WRONG: pool $pool is inconsistent"
        return 1
    fi
}

# The option delays each request after the check for a scrub.
function delayed_write_test() {
    local dir=$1
    local pool=$2

    setup_cluster $dir || return 1
    dd if=/dev/urandom of=$dir/old bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/new bs=1024 count=64 2>/dev/null
    timeout 60 rados -p $pool put obj $dir/old || return 1
    scrub_is_clean $pool || return 1

    local primary=$(get_primary $pool obj)
    ceph tell osd.$primary config set \
        osd_debug_inject_dispatch_delay_duration 60 || return 1
    ceph tell osd.$primary config set \
        osd_debug_inject_dispatch_delay_probability 1 || return 1
    local result=0
    scrub_during_write $pool $dir/osd.$primary.log true \
        timeout 200 rados -p $pool put obj $dir/new || result=1
    ceph tell osd.$primary config set \
        osd_debug_inject_dispatch_delay_probability 0 || return 1
    [ $result = 0 ] || return 1

    same_data $dir/new $pool || result=1
    scrub_is_clean $pool || result=1
    no_osd_crashed $dir || result=1
    return $result
}

function TEST_scrub_waits_for_write_replicated() {
    delayed_write_test $1 rep
}

function TEST_scrub_waits_for_write_ec() {
    delayed_write_test $1 ec
}

function continue_osd() {
    kill -CONT $STOPPED || return 1
}

function repeer_and_continue() {
    ceph pg repeer $(get_pg ec obj) || return 1
    # The primary gets the new map while the shard still does not answer. It has
    # to ask: the monitor may have sent the map to the stopped OSD only.
    timeout 90 ceph tell osd.$(get_primary ec obj) get_latest_osdmap || return 1
    sleep 5
    continue_osd
}

# After a read error, a partial write to an EC pool first tries to read what it
# needs. Stop a shard to let that take long.
function TEST_scrub_waits_for_read_check() {
    local dir=$1

    setup_cluster $dir || return 1
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    dd if=/dev/urandom of=$dir/patch bs=4096 count=1 2>/dev/null
    local name
    for name in obj bad; do
        timeout 60 rados -p ec put $name $dir/data || return 1
    done
    local -a acting=($(get_osds ec obj))
    local shard
    for shard in 1 2; do
        local out=$(CEPH_ARGS='' timeout 60 ceph --admin-daemon \
            $(get_asok_path osd.${acting[$shard]}) injectdataerr ec bad $shard)
        [ "$out" = ok ] || return 1
    done
    # otherwise the write finds the data in the cache of the primary
    ceph pg repeer $(get_pg ec obj) || return 1
    sleep 5
    wait_for_clean || return 1
    if timeout 60 rados -p ec put bad $dir/patch --offset 4096; then
        echo "SETUP FAILED: the write of the bad object worked"
        return 1
    fi
    # a scrub would find its errors
    timeout 60 rados -p ec rm bad || return 1
    wait_for_clean || return 1
    [ "$(get_primary ec obj)" = ${acting[0]} ] || return 1

    # a stopped OSD misses its heartbeats
    ceph osd set nodown || return 1
    local STOPPED=$(cat $dir/osd.${acting[1]}.pid)
    local offset=4096
    local go_on
    for go_on in continue_osd repeer_and_continue; do
        kill -STOP $STOPPED || return 1
        if ! scrub_during_write ec $dir/osd.${acting[0]}.log $go_on \
                timeout 200 rados -p ec put obj $dir/patch --offset $offset; then
            kill -CONT $STOPPED
            return 1
        fi
        dd if=$dir/patch of=$dir/data bs=1 seek=$offset conv=notrunc 2>/dev/null
        same_data $dir/data ec || return 1
        scrub_is_clean ec || return 1
        offset=8192
    done
    no_osd_crashed $dir || return 1
}

# The OSD itself removes a watcher that has gone away, and that is a write, too.
# Let it happen while the primary has not scanned the object yet, but the
# replicas have.
function watch_timeout_test() {
    local dir=$1
    local preemptions=$2

    setup_cluster $dir || return 1
    dd if=/dev/urandom of=$dir/data bs=1024 count=64 2>/dev/null
    local name
    for name in w1 w2 w3; do
        timeout 60 rados -p rep put $name $dir/data || return 1
    done
    # The objects are listed in the order in which they are scanned.
    local -a names=($(timeout 60 rados -p rep ls))
    [ ${#names[@]} = 3 ] || return 1
    local first=${names[0]}
    local last=${names[2]}

    local primary=$(get_primary rep $last)
    local log=$dir/osd.$primary.log
    local pgid=$(get_pg rep $last)
    ceph tell osd.$primary config set osd_scrub_max_preemptions $preemptions ||
        return 1
    # longer than the time between two pings of the client
    ceph tell osd.$primary config set osd_client_watch_timeout 12 || return 1
    # Before each step of a deep scan, of which each object has at least two.
    ceph tell osd.$primary config set osd_debug_deep_scrub_sleep 15 || return 1

    # it ends when it can read something
    mkfifo $dir/stdin || return 1
    sleep 1000 > $dir/stdin &
    local writer=$!
    rados -p rep watch $last < $dir/stdin &
    local watcher=$!
    local i
    for ((i = 0; i < 30; i++)); do
        timeout 60 rados -p rep listwatchers $last | grep -q '^watcher=' && break
        sleep 1
    done
    if [ $i = 30 ]; then
        echo "SETUP FAILED: there is no watcher"
        kill $writer $watcher
        return 1
    fi

    local result=0
    local scans=$(lines $log ":::$first:" 'sleeping for')
    local scanned=$(lines $log ":::$last:" 'stat complete')
    local timeouts=$(lines $log 'InternalClientRequest: got')
    local stamp=$(get_last_scrub_stamp $pgid last_deep_scrub_stamp)
    ceph pg deep-scrub $pgid || result=1
    if ! wait_for_line $scans $log ":::$first:" 'sleeping for'; then
        echo "SETUP FAILED: the scrub did not start"
        result=1
    fi
    kill -9 $watcher
    kill $writer
    if ! wait_for_line $timeouts $log 'InternalClientRequest: got'; then
        echo "SETUP FAILED: the watch did not time out"
        result=1
    fi
    # for the write, if nothing holds it back
    sleep 3
    if [ $(lines $log ":::$last:" 'stat complete') != $scanned ]; then
        echo "SETUP FAILED: the scan was faster than the timeout"
        result=1
    fi
    ceph tell osd.$primary config set osd_debug_deep_scrub_sleep 0 || return 1
    [ $result = 0 ] || return 1

    if ! wait_for_scrub $pgid "$stamp" last_deep_scrub_stamp; then
        echo "WRONG: the scrub does not end"
        return 1
    fi
    if ceph pg ls-by-pool rep | grep inconsistent; then
        echo "WRONG: pool rep is inconsistent"
        return 1
    fi
    if timeout 60 rados -p rep listwatchers $last | grep '^watcher='; then
        echo "WRONG: the watcher is still there"
        return 1
    fi
    scrub_is_clean rep || return 1
    no_osd_crashed $dir || return 1
}

function TEST_watch_timeout_preempts_scrub() {
    watch_timeout_test $1 5
}

function TEST_watch_timeout_waits_for_scrub() {
    watch_timeout_test $1 0
}

main scrub-running-write "$@"
