#!/usr/bin/env bash
#
# What an OSD that is over osd_failsafe_full_ratio does with the ops of clients.
#

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7207" # git grep '\<7207\>' : there must be only one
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

# A client that watches an object, and sends a write and an ordered read while
# the OSD is full.
function write_client() {
    cat > $1 <<EOF
import subprocess, sys, time
import rados

def ceph(*args):
    subprocess.run(['ceph', *args], check=True)

def watchers():
    return subprocess.run(['rados', '-p', 'foo', 'listwatchers', 'watched'],
                          check=True, stdout=subprocess.PIPE,
                          text=True).stdout.splitlines()

def wait(what, seconds=60):
    for _ in range(seconds):
        if what():
            return
        time.sleep(1)
    sys.exit('timeout')

cluster = rados.Rados(conffile='')
cluster.conf_parse_env()
cluster.connect()
ioctx = cluster.open_ioctx('foo')
ioctx.write_full('watched', b'')
ioctx.write_full('obj', b'old')
watch = ioctx.watch('watched', lambda *args: None)
assert len(watchers()) == 1

ceph('tell', 'osd.0', 'injectfull', 'failsafe')
write = ioctx.aio_write_full('obj', b'new')
with rados.ReadOpCtx() as op:
    op.cmpext(b'new')
    read = ioctx.operate_aio_read_op(
        op, 'obj', flag=rados.LIBRADOS_OPERATION_ORDER_READS_WRITES)
    # longer than osd_client_watch_timeout
    time.sleep(25)
    assert len(watchers()) == 1, 'the watch has expired'
    # The write was dropped, and the read must not overtake it
    assert not write.is_complete()
    assert not read.is_complete()

    # The client sends both again when the PG peers again
    ceph('tell', 'osd.0', 'injectfull', 'none')
    ceph('osd', 'down', '0')
    wait(lambda: write.is_complete() and read.is_complete())
    assert write.get_return_value() == 0
    assert read.get_return_value() == 0
watch.close()
ioctx.close()
cluster.shutdown()
EOF
}

function TEST_watch_and_ordered_ops() {
    local dir=$1

    run_mon $dir a --osd_pool_default_size=1 --mon_allow_pool_size_one=true || return 1
    run_mgr $dir x || return 1
    run_osd $dir 0 --osd_client_watch_timeout=10 || return 1
    create_pool foo 1 1 || return 1
    wait_for_clean || return 1

    write_client $dir/client.py
    timeout 300 python3 $dir/client.py || return 1
}

main osd-failsafe-full "$@"

# Local Variables:
# compile-command: "cd build ; make -j4 && ../qa/run-standalone.sh osd-failsafe-full.sh"
# End:
