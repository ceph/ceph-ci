"""
Load the mgr with a large map, using OSDs that store nothing.
"""

import json
import logging
import os
import random
import threading
import time

from teuthology import misc
from teuthology.exceptions import CommandFailedError
from teuthology.orchestra import run
from teuthology.task import Task

log = logging.getLogger(__name__)

# $1 dir, $2 count. Every ceph call is a slow round trip, so split the
# OSDs between parallel workers.
CREATE_SCRIPT = '''
set -e
command -v ceph_test_mgr_fake_osd >/dev/null || {
    echo 'ceph_test_mgr_fake_osd is not installed: this ceph build' \\
        'predates the ceph-test install rule for it' >&2
    exit 1
}
dir=$1 count=$2 workers=16
mkdir -p $dir
add() {
    for ((i = 0; i < $1; i++)); do
        uuid=$(uuidgen)
        id=$(ceph osd new $uuid)
        ceph auth get-or-create osd.$id mon 'allow profile osd' \\
            mgr 'allow profile osd' osd 'allow *' -o $dir/osd.$id.keyring
        ceph osd crush add osd.$id 1.0 host=fakehost-$id root=fake
        echo $id $uuid >> $dir/osds
    done
}
pids=
for ((w = 0; w < workers; w++)); do
    add $((count / workers + (w < count % workers))) &
    pids="$pids $!"
done
for p in $pids; do wait $p; done
'''

# $1 dir. Runs under daemon-helper --kill-group, so closing stdin stops
# every OSD.
START_SCRIPT = '''
while read id uuid; do
    ceph_test_mgr_fake_osd -i $id --osd-uuid $uuid \\
        --keyring $1/osd.$id.keyring \\
        --log-file /var/log/ceph/fake-osd.$id.log --log-to-stderr=false \\
        --err-to-stderr=false --debug-ms 0 &
done < $1/osds
wait
'''


class FakeOSDs(Task):
    """
    Add OSDs (ceph_test_mgr_fake_osd) that boot and report PG stats to
    the mgr but have no object store, so the mgr sees a map far larger
    than the real OSDs can give it.

    They live under their own CRUSH root with a pool of their own, so the
    real OSDs keep every other pool and real I/O never reaches them. They
    do not answer heartbeats, and real OSDs pick heartbeat peers from any
    root, so nodown stays set for the rest of the job.

    Config:
      client          role whose host runs the fake OSDs (default client.1)
      count           fake OSDs (default 100)
      pgs             PGs in their pool (default 16384)
      churn_interval  seconds between marking churn_percent of them out
                      and back in, 0 for none (default 0)
      churn_percent   (default 10)

    Example:

        tasks:
        - fake_osds:
            count: 100
            pgs: 16384
            churn_interval: 120
    """

    def setup(self):
        super(FakeOSDs, self).setup()
        self.count = int(self.config.get('count', 100))
        self.pgs = int(self.config.get('pgs', 16384))
        self.churn_interval = float(self.config.get('churn_interval', 0))
        self.churn_percent = float(self.config.get('churn_percent', 10))
        role = self.config.get('client', 'client.1')
        (self.remote,) = self.ctx.cluster.only(role).remotes.keys()
        self.dir = os.path.join(misc.get_testdir(self.ctx), 'fake-osd')
        self.ids = []
        self._proc = None
        self._stop = threading.Event()
        self._thread = None

    def _ceph(self, *args):
        return self.remote.sh(['sudo', 'ceph'] + [str(a) for a in args])

    def _ceph_json(self, *args):
        return json.loads(self._ceph(*args, '--format=json'))

    @staticmethod
    def _wait(what, check, timeout=1200):
        deadline = time.time() + timeout
        while not check():
            if time.time() > deadline:
                raise RuntimeError('fake_osds: timed out waiting for ' + what)
            time.sleep(5)

    def _all_up(self):
        stat = self._ceph_json('osd', 'stat')
        return stat['num_up_osds'] == stat['num_osds']

    def _all_clean(self):
        stat = self._ceph_json('pg', 'stat')
        stat = stat.get('pg_summary', stat)
        clean = sum(s['num'] for s in stat.get('num_pg_by_state', [])
                    if s['name'] == 'active+clean')
        return clean == stat.get('num_pgs')

    def _churn(self):
        n = max(1, int(len(self.ids) * self.churn_percent / 100))
        while not self._stop.wait(self.churn_interval):
            try:
                ids = random.sample(self.ids, n)
                self._ceph('osd', 'out', *ids)
                self._stop.wait(self.churn_interval)
                self._ceph('osd', 'in', *ids)
            except CommandFailedError as e:
                log.warning('fake_osds: churn failed: %s', e)

    def begin(self):
        super(FakeOSDs, self).begin()
        self._ceph('osd', 'set', 'nodown')
        self._ceph('osd', 'crush', 'add-bucket', 'fake', 'root')
        self._ceph('osd', 'crush', 'rule', 'create-replicated',
                   'fake', 'fake', 'host')
        # create the pool with all its PGs instead of growing it from 1024
        self._ceph('config', 'set', 'mon', 'mon_osd_max_initial_pgs', self.pgs)

        log.info('fake_osds: creating %d osds on %s',
                 self.count, self.remote.shortname)
        self.remote.run(args=['sudo', 'bash', '-c', CREATE_SCRIPT, 'bash',
                              self.dir, str(self.count)])
        self.ids = [line.split()[0] for line in self.remote.sh(
            ['sudo', 'cat', os.path.join(self.dir, 'osds')]).splitlines()]
        self._proc = self.remote.run(
            args=['sudo', 'daemon-helper', 'kill', '--kill-group',
                  'bash', '-c', START_SCRIPT, 'bash', self.dir],
            wait=False, stdin=run.PIPE, check_status=False,
            logger=log.getChild('fake_osds'))
        self._wait('the fake osds to boot', self._all_up)

        self._ceph('osd', 'pool', 'create', 'fakepool', self.pgs, self.pgs,
                   'replicated', 'fake', '--autoscale-mode=off')
        self._ceph('osd', 'pool', 'application', 'enable', 'fakepool', 'rados')
        self._wait('fakepool to go clean', self._all_clean)
        log.info('fake_osds: %d osds and %d pgs are up and clean',
                 len(self.ids), self.pgs)

        if self.churn_interval > 0:
            self._thread = threading.Thread(target=self._churn)
            self._thread.daemon = True
            self._thread.start()

    def end(self):
        super(FakeOSDs, self).end()
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=60)
        if self._proc:
            self._proc.stdin.close()
            run.wait([self._proc])
        # the testdir has to be empty when the job ends
        self.remote.run(args=['sudo', 'rm', '-rf', self.dir])


task = FakeOSDs
