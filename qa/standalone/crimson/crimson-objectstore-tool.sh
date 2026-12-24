#!/usr/bin/env bash
# crimson-objectstore-tool on the SeaStore of an OSD that has a shard of an
# erasure coded PG, or a replicated PG.
source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7334" # git grep '\<7334\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "
    # crimson requires msgr2
    CEPH_ARGS+="--ms-bind-msgr2=true --ms-bind-msgr1=false "
    CEPH_ARGS+="--osd_pool_default_crimson=true "
    CEPH_ARGS+="--osd_pool_default_pg_autoscale_mode=off "

    export -n CEPH_CLI_TEST_DUP_COMMAND
    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    for func in $funcs ; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# store_tool <dir> <osd> <argument>...
function store_tool() {
    local dir=$1
    local id=$2
    shift 2
    crimson-objectstore-tool --type seastore --data-path $dir/$id "$@"
}

function TEST_ec_shard() {
    local dir=$1
    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --seastore-device-size=16G --crimson-reactor-backend=epoll || return 1
    done
    ceph osd erasure-code-profile set profile plugin=isa k=2 m=1 \
        crush-failure-domain=osd || return 1
    create_pool ecpool 1 1 erasure profile || return 1
    wait_for_clean || return 1
    dd if=/dev/urandom of=$dir/data bs=4096 count=8 || return 1
    rados -p ecpool put obj $dir/data || return 1

    local -a acting=($(get_osds ecpool obj))
    local pg=$(get_pg ecpool obj)
    local shard=2
    local id=${acting[$shard]}
    local pgid=${pg}s$shard
    kill_daemons $dir TERM osd.$id || return 1

    local result=0
    if ! store_tool $dir $id --pgid $pgid --op info > $dir/info ||
            [ "$(jq -r .pgid $dir/info)" != $pgid ]; then
        echo "WRONG info: --pgid $pgid --op info does not print the PG as JSON"
        head -3 $dir/info
        result=1
    fi
    # without a shard: all shards of the PG on this OSD
    local p
    for p in $pgid $pg; do
        if ! store_tool $dir $id --pgid $p --op list | grep '"obj"'; then
            echo "WRONG list: --pgid $p --op list does not have the object"
            result=1
        fi
    done
    if store_tool $dir $id --pgid ${pg}s0 --op list | grep '"obj"'; then
        echo "WRONG list: the OSD has no shard 0"
        result=1
    fi
    local json=$(store_tool $dir $id --op list | grep '"obj"')
    if ! store_tool $dir $id "$json" get-bytes $dir/bytes || ! [ -s $dir/bytes ]; then
        echo "WRONG object: cannot read $json"
        result=1
    fi
    return $result
}

function TEST_pg_info() {
    local dir=$1
    run_mon $dir a || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1; do
        run_crimson_osd $dir $id --osd-objectstore=seastore \
            --seastore-device-size=16G --crimson-reactor-backend=epoll || return 1
    done
    create_pool reppool 1 1 replicated || return 1
    ceph osd pool set reppool size 2 || return 1
    wait_for_clean || return 1
    dd if=/dev/urandom of=$dir/data bs=4096 count=1 || return 1
    local i
    for ((i = 0; i < 10; i++)); do
        rados -p reppool put obj $dir/data || return 1
    done
    flush_pg_stats || return 1
    local pg=$(get_pg reppool obj)
    local version=$(ceph pg ls-by-pool reppool -f json | jq -r '.pg_stats[0].version')
    kill_daemons $dir TERM osd.1 || return 1

    local result=0
    store_tool $dir 1 --pgid $pg --op info > $dir/info || return 1
    local updated=$(sed -n 's/.*"last_update": "\(.*\)".*/\1/p' $dir/info | head -1)
    echo "PG $pg: version $version, last_update $updated"
    if [ "$updated" != "$version" ]; then
        echo "WRONG last_update: --op info does not print what is on disk"
        result=1
    fi
    local pgs=$(store_tool $dir 1 --op list-pgs)
    if [ "$pgs" != $pg ]; then
        echo "WRONG list-pgs: the OSD has the PG $pg, not:" $pgs
        result=1
    fi
    return $result
}

main crimson-objectstore-tool "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh crimson/crimson-objectstore-tool.sh"
# End:
