#!/usr/bin/env bash
set -ex -o pipefail

# Group QoS end to end: ceph-qos daemons share one group IOPS budget
# between the group's open images, and a new daemon takes over from one
# that is killed.

POOL=rbd
GROUP=qos_group$$
LIMIT=200
TOLERANCE_PRCNT=25
QOS_PIDS=
TMP=$(mktemp)

cleanup() {
    for pid in ${QOS_PIDS}; do
        kill -9 ${pid} || true
    done
    rm -f ${TMP}*
    rbd group remove ${POOL}/${GROUP} || true
    for img in img1 img2 img3 img4; do
        rbd remove ${POOL}/${GROUP}_${img} || true
    done
}
trap cleanup EXIT

start_qos() {
    ceph-qos -f --id ${CEPH_ID:-admin} &
    QOS_PIDS="${QOS_PIDS} $!"
}

# prints the steady IOPS of a time-limited 4K write bench, from its
# per-second lines after the first 5 seconds: a new client's first IOs can
# run before it has joined the group. --foreground signals rbd only once, so
# it closes the image instead of dying with the exclusive lock still held
bench_iops() {
    local image=$1
    local seconds=$2
    timeout --foreground -k 30 --preserve-status ${seconds} \
        rbd bench ${POOL}/${image} --io-type write --io-size 4K \
              --io-threads 16 --io-total 100G --rbd-cache=false |
        awk '$1 ~ /^[0-9]+$/ && NF >= 4 && $1 > 5 {
                 if (!first_sec) { first_sec = $1; first_ops = $2 }
                 last_sec = $1; last_ops = $2
             }
             END {
                 if (last_sec > first_sec)
                     print int((last_ops - first_ops) / (last_sec - first_sec))
                 else
                     print 0
             }'
}

within() {
    local value=$1
    local target=$2
    test ${value} -ge $((target * (100 - TOLERANCE_PRCNT) / 100)) &&
        test ${value} -le $((target * (100 + TOLERANCE_PRCNT) / 100))
}

status_field() {
    rbd group qos status ${POOL}/${GROUP} --format json |
        python3 -c "import json, sys; print(json.load(sys.stdin).get('$1', ''))"
}

wait_for_owner() {
    for i in $(seq 60); do
        if [ -n "$(status_field owner)" ] &&
           [ "$(status_field last_tick_age)" -lt 10 ]; then
            return 0
        fi
        sleep 1
    done
    return 1
}

rbd group create ${POOL}/${GROUP}
for img in img1 img2 img3 img4; do
    rbd create ${POOL}/${GROUP}_${img} -s 1G
    rbd group image add ${POOL}/${GROUP} ${POOL}/${GROUP}_${img}
done
rbd group qos set ${POOL}/${GROUP} --iops-limit ${LIMIT}
start_qos
wait_for_owner

# 2, 3 and 4 clients share it, after 15 seconds that settle the cap (wait
# for the benches only: ceph-qos runs in the background too)
for n in 2 3 4; do
    pids=
    for i in $(seq ${n}); do
        (bench_iops ${GROUP}_img${i} 15 > /dev/null
         bench_iops ${GROUP}_img${i} 30 > ${TMP}.${i}) &
        pids="${pids} $!"
    done
    for pid in ${pids}; do
        wait ${pid}
    done
    # every client must have run, not only the sum add up
    grep -qx 0 ${TMP}.? && exit 1
    within $(cat ${TMP}.? | awk '{s += $1} END {print s}') ${LIMIT}
done

# a second daemon takes over from one that is killed
epoch=$(status_field owner_epoch)
kill -9 ${QOS_PIDS}
QOS_PIDS=
start_qos
for i in $(seq 90); do
    if [ "$(status_field owner_epoch)" -gt ${epoch} ] &&
       [ "$(status_field last_tick_age)" -lt 10 ]; then
        break
    fi
    sleep 1
done
test "$(status_field owner_epoch)" -gt ${epoch}
bench_iops ${GROUP}_img1 15
iops=$(bench_iops ${GROUP}_img1 30)
within ${iops} ${LIMIT}

# removing group QoS lifts the cap
rbd group qos remove ${POOL}/${GROUP}
bench_iops ${GROUP}_img1 10
iops=$(bench_iops ${GROUP}_img1 15)
test ${iops} -gt $((LIMIT * 2))

echo OK
