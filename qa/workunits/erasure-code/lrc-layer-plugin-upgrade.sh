#!/usr/bin/env bash
#
# Helper for qa/suites/upgrade/squid-x/lrc-layer-plugin (tracker 81369).
# Runs the steps named in LRC_STEPS, in order, against the cluster:
#
#   seed                     keyless LRC profile and pool, as a release
#                            without layer-plugin support creates them, and
#                            objects obj-0..obj-8
#   expect-key:<value|none>  the profile records layer-plugin=<value>, or none
#   set-key:<value>          re-specify the profile with layer-plugin=<value>
#   restart-osds             restart every OSD with ceph orch, wait until clean
#   verify                   every object in the pool reads back intact
#   degraded:<obj>:<match|mismatch>
#                            stop the OSDs holding shards 0 and 1, read <obj>
#                            and expect the right (or, for a negative control,
#                            corrupt) data
#   write:<prefix>           write objects <prefix>-0..<prefix>-2
#   require-release          raise require_osd_release to the running release
#
# Object contents are derived from their names, so any step can check any
# object without state carried between workunit runs.

set -ex

: "${LRC_STEPS:?set LRC_STEPS}"
PROFILE=lrc-upgrade-prof
POOL=lrc-upgrade-pool
LRC_ARGS="plugin=lrc k=4 m=2 l=3 crush-failure-domain=osd"
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

pyj(){ python3 -c "import sys, json; d = json.load(sys.stdin); $1"; }

wait_until(){ # tries delay cmd...
    local tries=$1 delay=$2; shift 2
    while [ "$tries" -gt 0 ]; do
        "$@" && return 0
        sleep "$delay"; tries=$((tries-1))
    done
    return 1
}

# deterministic contents: <name>-0 is 4MB, the others 1MB
gen(){
    python3 - "$1" <<'EOF'
import random, sys
name = sys.argv[1]
n = 4194304 if name.endswith('-0') else 1048576
sys.stdout.buffer.write(random.Random(name).getrandbits(n * 8).to_bytes(n, 'little'))
EOF
}

_all_clean(){
    ceph pg ls-by-pool "$POOL" -f json | pyj '
pgs = d["pg_stats"] if isinstance(d, dict) else d
sys.exit(0 if pgs and all(p["state"] == "active+clean" for p in pgs) else 1)'
}
wait_clean(){ wait_until 120 5 _all_clean || { ceph -s; ceph pg ls-by-pool "$POOL"; return 1; }; }

_osd_up_is(){ # id 0|1
    [ "$(ceph osd dump -f json | pyj "print([o['up'] for o in d['osds'] if o['osd'] == $1][0])")" = "$2" ]
}
_all_up(){ ceph osd stat -f json | pyj 'sys.exit(0 if d["num_up_osds"] == d["num_osds"] else 1)'; }

_pg_active(){
    ceph pg ls-by-pool "$POOL" -f json | pyj "
pgs = d['pg_stats'] if isinstance(d, dict) else d
s = [p['state'] for p in pgs if p['pgid'] == '$1']
sys.exit(0 if s and 'active' in s[0].split('+') else 1)"
}

profile_get(){ ceph osd erasure-code-profile get "$PROFILE"; }

step_seed(){
    ceph osd erasure-code-profile set "$PROFILE" $LRC_ARGS
    ceph osd pool create "$POOL" 8 8 erasure "$PROFILE"
    ceph osd pool set "$POOL" pg_autoscale_mode off
    ceph osd pool application enable "$POOL" rados
    wait_clean
    step_write obj 9
}

step_write(){ # prefix [count]
    local prefix=$1 n=${2:-3} i
    for i in $(seq 0 $((n-1))); do
        gen "$prefix-$i" > "$TMP/obj"
        rados -p "$POOL" put "$prefix-$i" "$TMP/obj"
    done
}

step_verify(){
    local obj n=0
    for obj in $(rados -p "$POOL" ls | sort); do
        gen "$obj" > "$TMP/want"
        timeout 120 rados -p "$POOL" get "$obj" "$TMP/got"
        cmp "$TMP/want" "$TMP/got" || { echo "$obj does not match"; return 1; }
        n=$((n+1))
    done
    [ "$n" -gt 0 ]
    echo "verified $n objects"
}

step_expect_key(){ # value|none
    profile_get
    if [ "$1" = none ]; then
        ! profile_get | grep -q '^layer-plugin='
    else
        profile_get | grep -qx "layer-plugin=$1"
    fi
}

step_set_key(){ # value: re-specifies the whole profile, as the docs say
    ceph osd erasure-code-profile set "$PROFILE" $LRC_ARGS "layer-plugin=$1" \
        --force --yes-i-really-mean-it
    step_expect_key "$1"
}

step_restart_osds(){
    local id
    ceph osd set noout
    for id in $(ceph osd ls); do ceph orch daemon restart "osd.$id"; done
    sleep 10
    wait_until 120 5 _all_up
    ceph osd unset noout
    wait_clean
}

# For k=4 m=2 l=3 the layout is DD__DD__ (global layer DDc_DDc_). Shards 0 and
# 1 are both data chunks of the first local group, whose local layer can
# rebuild only one chunk, so the read must decode through the global layer
# with its second coding chunk (position 6), the only place jerasure and isa
# differ.
step_degraded(){ # obj match|mismatch
    local obj=$1 expect=$2 a0 a1 pgid rc=0
    read -r a0 a1 _ <<< "$(ceph osd map "$POOL" "$obj" -f json | pyj 'print(" ".join(str(x) for x in d["acting"]))')"
    pgid=$(ceph osd map "$POOL" "$obj" -f json | pyj 'print(d["pgid"])')
    [ "$a0" -lt 2147483647 ]
    [ "$a1" -lt 2147483647 ]
    echo "degraded read of $obj in pg $pgid: stopping osd.$a0 and osd.$a1"
    ceph osd set noout; ceph osd set norecover; ceph osd set nobackfill
    ceph orch daemon stop "osd.$a0"; ceph orch daemon stop "osd.$a1"
    wait_until 60 5 _osd_up_is "$a0" 0
    wait_until 60 5 _osd_up_is "$a1" 0
    wait_until 60 5 _pg_active "$pgid"
    gen "$obj" > "$TMP/want"
    timeout 120 rados -p "$POOL" get "$obj" "$TMP/got" || rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "degraded read failed"
    elif [ "$expect" = match ]; then
        cmp "$TMP/want" "$TMP/got" || { echo "degraded read returned CORRUPT data"; rc=1; }
    else
        if cmp -s "$TMP/want" "$TMP/got"; then
            echo "wrong sub-plugin still read correctly; the read cannot detect the bug"; rc=1
        else
            echo "wrong sub-plugin returned corrupt data, as expected"
        fi
    fi
    ceph orch daemon start "osd.$a0"; ceph orch daemon start "osd.$a1"
    wait_until 60 5 _osd_up_is "$a0" 1
    wait_until 60 5 _osd_up_is "$a1" 1
    ceph osd unset norecover; ceph osd unset nobackfill; ceph osd unset noout
    wait_clean
    return "$rc"
}

step_require_release(){
    local rel
    rel=$(ceph versions -f json | pyj 'print(list(d["overall"])[0].split()[4])')
    ceph osd require-osd-release "$rel" || \
        ceph osd require-osd-release "$rel" --yes-i-really-mean-it
    [ "$(ceph osd dump -f json | pyj 'print(d["require_osd_release"])')" = "$rel" ]
}

ceph versions
for step in $LRC_STEPS; do
    echo "**** lrc-layer-plugin step: $step"
    IFS=: read -r name a b <<< "$step"
    case "$name" in
        seed)            step_seed ;;
        expect-key)      step_expect_key "$a" ;;
        set-key)         step_set_key "$a" ;;
        restart-osds)    step_restart_osds ;;
        verify)          step_verify ;;
        degraded)        step_degraded "$a" "$b" ;;
        write)           step_write "$a" ;;
        require-release) step_require_release ;;
        *) echo "unknown step $step"; exit 1 ;;
    esac
done
echo OK
