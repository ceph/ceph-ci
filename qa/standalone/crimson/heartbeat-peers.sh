#!/usr/bin/env bash
# Two OSDs with consecutive ids die. Each OSD watches the next and the previous
# one, so only one of these two is left for each dead OSD. A monitor wants two
# reports before it marks an OSD down. The other one has to come from a PG that
# needs the dead OSD.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/heartbeat-peers.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7672" # git grep '\<7672\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool

# With the default of 10 heartbeat peers, each of the 8 OSDs would watch all of
# the others.
function setup_cluster() {
    local dir=$1
    local pgs=$2
    local size=$3

    run_mon $dir a --osd_pool_default_crimson=true \
        --mon_osd_reporter_subtree_level=osd || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2 3 4 5 6 7; do
        run_store_osd $dir $id --osd-heartbeat-min-peers=1 || return 1
    done
    ceph balancer off || return 1
    create_pool $POOL $pgs $pgs replicated || return 1
    ceph osd pool set $POOL size $size || return 1
    wait_for_clean || return 1
}

# is_marked_down <osd>: in time for what PGs can wait, and long before the 15
# minutes after which a monitor does it without a report
function is_marked_down() {
    local id=$1
    local i
    for ((i = 0; i < 90; i++)); do
        if ceph osd dump -f json |
                jq -e ".osds[] | select(.osd == $id) | .up == 0" > /dev/null; then
            echo "osd.$id is down after $i s"
            return 0
        fi
        sleep 1
    done
    ceph pg ls-by-pool $POOL
    echo "WRONG: osd.$id is dead for 90 s, and still up in the osdmap"
    return 1
}

# The dead OSDs are marked out at once. So they leave the up and the acting set
# of their PGs. But these still need to hear from them what they have.
function TEST_peering_waits_for_dead_osds() {
    local dir=$1
    setup_cluster $dir 16 3 || return 1

    local id
    for id in 3 4; do
        local primaries
        primaries=$(ceph pg ls-by-pool $POOL -f json |
            jq --argjson osd $id '[.pg_stats[] | select(.acting | index($osd)) |
                .acting[] | select(. != 3 and . != 4)] | unique | length')
        if [ $primaries -lt 3 ]; then
            echo "SETUP FAILED: osd.$id has PGs with only $primaries other OSDs"
            return 1
        fi
    done
    timeout 120 rados -p $POOL bench 10 write -b 4096 --max-objects 64 \
        --no-cleanup || return 1

    kill_daemons $dir KILL osd.3 || return 1
    kill_daemons $dir KILL osd.4 || return 1
    ceph osd out 3 4 || return 1
    is_marked_down 3 || return 1
    is_marked_down 4 || return 1
    wait_for_clean || return 1
}

# osd.2 is replaced by osd.5, which recovers from the log of the PG. So osd.2 is
# in neither set while that goes on, but the primary can still need it.
function TEST_stray_dies() {
    local dir=$1
    setup_cluster $dir 1 2 || return 1

    local pgid
    pgid=$(ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[0].pgid') || return 1
    ceph osd set-require-min-compat-client luminous || return 1
    ceph osd pg-upmap $pgid 0 2 || return 1
    wait_for_sets $pgid '[0,2]' || return 1
    wait_for_clean || return 1
    local i
    for ((i = 0; i < 20; i++)); do
        rados -p $POOL put obj$i /etc/passwd || return 1
    done

    # no recovery starts
    ceph tell osd.\* config set osd_max_backfills 0 || return 1
    ceph osd pg-upmap $pgid 0 5 || return 1
    wait_for_sets $pgid '[0,5]' || return 1
    sleep 5
    local state
    state=$(ceph pg $pgid query | jq -r .state) || return 1
    if [[ $state != *active* || $state == *clean* ]]; then
        echo "SETUP FAILED: $pgid is $state, so it does not need osd.2"
        return 1
    fi

    kill_daemons $dir KILL osd.2 || return 1
    kill_daemons $dir KILL osd.3 || return 1
    is_marked_down 2 || return 1
}

# wait_for_sets <pgid> <osds>: until these are the up and the acting set
function wait_for_sets() {
    local pgid=$1
    local osds=$2
    local i
    for ((i = 0; i < 60; i++)); do
        ceph pg map $pgid -f json |
            jq -e --argjson osds $osds '.up == $osds and .acting == $osds' \
            > /dev/null && return 0
        sleep 1
    done
    ceph pg map $pgid
    echo "SETUP FAILED: $pgid is not on $osds"
    return 1
}

main heartbeat-peers "$@"
