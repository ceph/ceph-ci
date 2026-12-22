#!/bin/bash -ex
#
# Exercise the mgr modules and the C++ code that serves them, for runs with
# ceph-mgr under valgrind.
#
# Every module used here must be in "mgr initial modules": enabling a module
# later makes ceph-mgr exec itself, and valgrind does not follow the exec.

active_gid() {
    ceph mgr dump -f json |
        python3 -c 'import json, sys; print(json.load(sys.stdin)["active_gid"])'
}

gid=$(active_gid)

ceph osd pool create mgr_memcheck 8
ceph osd pool application enable mgr_memcheck rbd
rbd pool init mgr_memcheck
rbd create --size 16M mgr_memcheck/img
rbd bench --io-type write --io-total 4M mgr_memcheck/img

# the C++ interface: everything once, then in a loop to find references that
# are never dropped (valgrind reports those blocks as reachable)
ceph mgr self-test run
ceph mgr self-test refleaks

for m in balancer crash devicehealth iostat orchestrator prometheus telegraf telemetry
do
    ceph mgr self-test module $m
done

ceph balancer status
ceph balancer eval
ceph crash ls
ceph device ls
ceph device scrape-health-metrics
ceph insights
ceph osd df
ceph osd perf
ceph osd pool autoscale-status
ceph osd status
ceph pg dump
ceph progress json
ceph telemetry preview-all

# rbd_support: its own RADOS client, and OSD perf queries
ceph rbd perf image stats mgr_memcheck
ceph rbd task add remove mgr_memcheck/img
while ceph rbd task list | grep mgr_memcheck
do
    sleep 5
done

# error paths
if ceph mgr self-test module idontexist; then exit 1; fi
if ceph balancer eval idontexist; then exit 1; fi

url=$(ceph mgr services | python3 -c 'import json, sys; print(json.load(sys.stdin)["prometheus"])')
for _ in 1 2 3
do
    curl -sSf -o /dev/null ${url}metrics
done

ceph mgr self-test background start command_spam
sleep 60
ceph mgr self-test background stop

ceph osd pool rm mgr_memcheck mgr_memcheck --yes-i-really-really-mean-it

# a mgr that respawned or failed over has left valgrind without a leak check
[ "$(active_gid)" = "$gid" ]

echo OK
