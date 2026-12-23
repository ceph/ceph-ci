#!/usr/bin/env bash
# Another daemon answers where a heartbeat peer of a crimson OSD was. The OSD
# must pause between its attempts to connect.
#
# Run from build/:
#   ../qa/run-standalone.sh crimson/heartbeat-wrong-peer.sh

source $CEPH_ROOT/qa/standalone/ceph-helpers.sh
# the store makes no difference here: only the default of store-helpers.sh
source $CEPH_ROOT/qa/standalone/crimson/store-helpers.sh

function run() {
    local dir=$1
    shift

    export CEPH_MON="127.0.0.1:7279" # git grep '\<7279\>' : there must be only one
    export CEPH_ARGS
    CEPH_ARGS+="--fsid=$(uuidgen) --auth_cluster_required=none --auth_service_required=none --auth_client_required=none "
    CEPH_ARGS+="--mon-host=$CEPH_MON "

    local funcs=${@:-$(set | sed -n -e 's/^\(TEST_[0-9a-z_]*\) .*/\1/p')}
    local func
    for func in $funcs; do
        setup $dir || return 1
        $func $dir || return 1
        teardown $dir || return 1
    done
}

# the address and port where the OSD takes heartbeats on the front network
function heartbeat_addr() {
    ceph osd dump -f json | jq -r ".osds[] | select(.osd == $1) |
        .heartbeat_front_addrs.addrvec[] | select(.type == \"v2\") | .addr"
}

# forward <address> <other address>: until killed, pass on what comes to the
# first one, once it is free
function forward() {
    exec python3 - "$1" "$2" <<'PYTHON'
import socket
import sys
import threading
import time


def address(arg):
    host, port = arg.rsplit(':', 1)
    return host, int(port)


def copy(source, target):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    for s in source, target:
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
while True:
    try:
        server.bind(address(sys.argv[1]))
        break
    except OSError:
        time.sleep(0.1)
server.listen(100)
while True:
    client = server.accept()[0]
    peer = socket.create_connection(address(sys.argv[2]))
    for ends in (client, peer), (peer, client):
        threading.Thread(target=copy, args=ends, daemon=True).start()
PYTHON
}

# how often osd.0 has found a daemon there that is no OSD
function failed_attempts() {
    grep -c 'connection peer type does not match' $1/osd.0.log
}

function TEST_heartbeat_to_wrong_peer() {
    local dir=$1

    run_mon $dir a --osd_pool_default_crimson=true || return 1
    run_mgr $dir x || return 1
    local id
    for id in 0 1 2; do
        run_store_osd $dir $id || return 1
    done
    create_pool test 8 8 || return 1
    wait_for_clean || return 1
    local from=$(heartbeat_addr 1)
    local to=$(ceph mgr dump -f json |
        jq -r '.active_addrs.addrvec[] | select(.type == "v2") | .addr')
    echo "osd.1 takes heartbeats at $from, the manager listens at $to"
    [ -n "$from" ] && [ -n "$to" ] || return 1

    # osd.1 has to stay in the map. If nobody is there, the connection is
    # refused, and then the messenger does the pause. So let the manager
    # answer.
    ceph osd set nodown || return 1
    kill_daemons $dir KILL osd.1 || return 1
    forward $from $to &
    local forwarder=$!

    local i
    for ((i = 0; i < 60; i++)); do
        [ $(failed_attempts $dir) -gt 0 ] && break
        sleep 1
    done
    sleep 10
    local attempts=$(failed_attempts $dir)
    kill $forwarder
    echo "$attempts attempts in 10 seconds"
    if [ $attempts = 0 ]; then
        echo "SETUP FAILED: osd.0 has not tried to connect"
        return 1
    fi
    if [ $attempts -gt 50 ]; then
        echo "WRONG: osd.0 does not pause between its attempts"
        return 1
    fi
    kill -0 $(cat $dir/osd.0.pid) || return 1
}

main heartbeat-wrong-peer "$@"
