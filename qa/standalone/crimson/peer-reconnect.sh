#!/usr/bin/env bash
# The other OSDs connect again to a crimson OSD with two cores. The OSD keeps
# the connection, but it can be on the other core from then on. What the peer
# sends must still be handled, and in order.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/peer-reconnect.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7671" # git grep '\<7671\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    run_on_stores $dir "$@"
}

POOL=testpool
OBJECTS=16

# Three crimson OSDs with two cores each. Each PG is on all of them.
function setup_cluster() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id --crimson_cpu_num=2 --debug-osd=20 \
            --debug-ms=1 || return 1
    done
    create_pool $POOL 8 8 replicated || return 1
    ceph osd pool set $POOL size 3 || return 1
    ceph osd set noout || return 1
    wait_for_clean || return 1
}

function no_osd_crashed() {
    local dir=$1
    if grep 'Stopping all shards\|Assertion .* failed' $dir/osd.*.log; then
        echo "WRONG: an OSD crashed"
        return 1
    fi
}

# some_have_moved <dir>: the test is of no use if every connection has come back
# to the core that it was on before
function some_have_moved() {
    local dir=$1
    if ! grep -q 'dispatch_on_home_core: .* is number ' $dir/osd.*.log; then
        echo "SETUP FAILED: no connection has moved to another core"
        return 1
    fi
}

# overwrite <seconds>: writes to the same objects again and again, with 8 writes
# to each object on the way at any time. Then reads what is there.
function overwrite() {
    timeout $(($1 + 300)) python3 - $POOL $OBJECTS $1 <<'END'
import sys
import time
import rados

SIZE = 8192
pool, objects, seconds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
cluster = rados.Rados(conffile='')
cluster.conf_parse_env('CEPH_ARGS')
cluster.connect()
ioctx = cluster.open_ioctx(pool)


def data(i, version):
    return (b'%d.%d ' % (i, version)).ljust(32, b'.') * (SIZE // 32)


end = time.time() + seconds
version = 0
while time.time() < end:
    writes = []
    for _ in range(8):
        version += 1
        writes += [ioctx.aio_write(f'obj{i}', data(i, version))
                   for i in range(objects)]
    for write in writes:
        write.wait_for_complete()
        if write.get_return_value() < 0:
            sys.exit(f'WRONG: a write failed: {write.get_return_value()}')
print(f'{version} writes to each object')
for i in range(objects):
    if ioctx.read(f'obj{i}', SIZE) != data(i, version):
        sys.exit(f'WRONG: obj{i} does not have its last write')
END
}

# copies_are_equal: also on the OSDs that no client reads from
function copies_are_equal() {
    local pg
    for pg in $(ceph pg ls-by-pool $POOL -f json | jq -r '.pg_stats[].pgid'); do
        pg_deep_scrub $pg || return 1
        if [ "$(timeout 60 rados list-inconsistent-obj $pg | jq '.inconsistents | length')" != 0 ]; then
            rados list-inconsistent-obj $pg | jq .
            echo "WRONG: the copies of $pg are different"
            return 1
        fi
    done
}

# The OSD is marked down. So the others close their connections to it, and open
# new ones once it is up again.
function TEST_marked_down() {
    local dir=$1
    setup_cluster $dir || return 1

    local round id
    for round in 1 2 3; do
        for id in 0 1 2; do
            if ! comes_up_again $id; then
                no_osd_crashed $dir
                return 1
            fi
            no_osd_crashed $dir || return 1
            if ! wait_for_clean; then
                no_osd_crashed $dir
                return 1
            fi
        done
        overwrite 5 || return 1
    done
    no_osd_crashed $dir || return 1
    copies_are_equal || return 1
}

# osd.2 has no PG when it is marked down, so it has nothing to say when it is up
# again. Then it gets PGs. The first that the others hear from it is that it
# does not have them. If that is lost, their peering never ends.
function TEST_first_message_after_marked_down() {
    local dir=$1
    setup_cluster $dir || return 1
    ceph osd pool set $POOL size 2 || return 1
    wait_for_clean || return 1

    local round log absent before
    log=$dir/osd.2.log
    absent='pg absent, did not create'
    for round in 1 2 3; do
        ceph osd out 2 || return 1
        wait_for_clean || return 1
        if [ -n "$(ceph pg ls-by-osd 2 -f json | jq -r '.pg_stats[]?.pgid')" ]; then
            echo "SETUP FAILED: osd.2 still has PGs"
            return 1
        fi
        # until the others have told it to remove what it had
        sleep 5
        before=$(grep -c "$absent" $log)
        comes_up_again 2 || return 1
        ceph osd in 2 || return 1
        if ! wait_for_clean; then
            no_osd_crashed $dir
            echo "WRONG: the PGs do not get clean, an answer of osd.2 was lost"
            return 1
        fi
        if [ $(grep -c "$absent" $log) -le $before ]; then
            echo "SETUP FAILED: nobody has asked osd.2 for a PG that it does not have"
            return 1
        fi
    done
    overwrite 5 || return 1
    no_osd_crashed $dir || return 1
    copies_are_equal || return 1
}

# Connections fail while clients write. The OSDs continue where they were on a
# new socket, and send again what the other one has not got.
function TEST_connections_fail_during_writes() {
    local dir=$1
    setup_cluster $dir || return 1

    local id
    for id in 0 1 2; do
        CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$id) \
            config set ms_inject_socket_failures 2000 || return 1
    done
    local result=0
    overwrite 60 || result=1
    no_osd_crashed $dir || return 1
    [ $result = 0 ] || return 1
    for id in 0 1 2; do
        CEPH_ARGS='' timeout 60 ceph --admin-daemon $(get_asok_path osd.$id) \
            config set ms_inject_socket_failures 0 || return 1
    done
    wait_for_clean || return 1
    no_osd_crashed $dir || return 1
    some_have_moved $dir || return 1
    copies_are_equal || return 1
}

main peer-reconnect "$@"
