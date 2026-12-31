import errno
import json
import logging

import requests

from teuthology.exceptions import CommandFailedError

from .mgr_test_case import MgrTestCase


log = logging.getLogger(__name__)


class TestModuleProcess(MgrTestCase):
    """
    That a module in mgr_process_modules runs in its own process, and that
    the death of that process leaves ceph-mgr running.
    """
    MGRS_REQUIRED = 1

    def setUp(self):
        super().setUp()
        self.config_set('mgr', 'mgr_process_modules', 'selftest')
        # a startup option: restart the mgrs to pick it up
        self.setup_mgrs()
        self._load_module('selftest')

    def tearDown(self):
        self.config_rm('mgr', 'mgr_process_modules')
        super().tearDown()

    def _remote(self):
        return self.mgr_cluster.mgr_daemons[self.mgr_cluster.get_active_id()].remote

    def _child_pid(self):
        # [s] keeps the pattern from matching the shell that runs pgrep
        return self._remote().sh('pgrep -f "mgr_process [s]elftest" || true').strip()

    def _eval(self, source):
        # eval reports exceptions on stderr with status 0, so check stdout
        out = self.mgr_cluster.mon_manager.raw_cluster_cmd(
            'mgr', 'self-test', 'eval', source + "; print('ok')")
        self.assertEqual(out.strip(), 'ok')

    def test_calls(self):
        self.assertNotEqual(self._child_pid(), '')
        for part in ('osdmap', 'config', 'store', 'misc', 'perf_counters'):
            self._eval('mgr._self_test_{}()'.format(part))
        # a module process has no CephContext of ceph-mgr's to give
        self._eval('mgr.get_context = lambda: None; mgr._self_test_getters()')
        # orchestrator's self_test calls remote() back into selftest while
        # selftest still waits in its own remote() call
        self.mgr_cluster.mon_manager.raw_cluster_cmd(
            'mgr', 'self-test', 'module', 'orchestrator')

    def test_clients(self):
        # the module process opens its own RADOS and SQLite clients, which
        # ceph-mgr registers so that a failover fences them
        self._eval("schema = ['CREATE TABLE IF NOT EXISTS t (x INTEGER)']; "
                   "type(mgr).SCHEMA = schema; type(mgr).SCHEMA_VERSIONED = [schema]; "
                   "assert mgr.db_ready(); fsid = mgr.rados.get_fsid()")

        def clients():
            return {c['name']: c['addrvec'][0]
                    for c in self.mgr_cluster.get_mgr_map()['active_clients']
                    if c['name'].startswith('selftest')}
        self.wait_until_true(
            lambda: set(clients()) == {'selftest', 'selftest.libcephsqlite'},
            timeout=30)
        old = ['{}/{}'.format(a['addr'], a['nonce']) for a in clients().values()]

        self.mgr_cluster.mgr_fail()

        def fenced():
            blocklist = self.mgr_cluster.mon_manager.raw_cluster_cmd(
                'osd', 'blocklist', 'ls')
            return all(addr in blocklist for addr in old)
        self.wait_until_true(fenced, timeout=30)

    def _kill_child(self):
        old = self._child_pid()
        self._remote().run(args=['sudo', 'kill', '-9', old])
        return old

    def test_restart(self):
        gid = self.mgr_cluster.get_mgr_map()['active_gid']
        old = self._kill_child()
        self.wait_for_health('MGR_MODULE_RESTARTED', 30)
        self.wait_until_true(lambda: self._child_pid() not in ('', old), timeout=30)
        self.assertEqual(self.mgr_cluster.get_mgr_map()['active_gid'], gid)
        self.wait_until_true(lambda: self._python_version_ok(), timeout=30)

    def _python_version_ok(self):
        try:
            self.mgr_cluster.mon_manager.raw_cluster_cmd(
                'mgr', 'self-test', 'python-version')
            return True
        except CommandFailedError as e:
            # EAGAIN until the new process is ready
            self.assertEqual(e.exitstatus, errno.EAGAIN)
            return False

    def test_crash_loop(self):
        gid = self.mgr_cluster.get_mgr_map()['active_gid']
        # the fifth death in ten minutes fails the module
        for _ in range(4):
            old = self._kill_child()
            self.wait_until_true(lambda: self._child_pid() not in ('', old),
                                 timeout=60)
        self._kill_child()
        self.wait_for_health('MGR_MODULE_ERROR', 30)
        self.assertEqual(self.mgr_cluster.get_mgr_map()['active_gid'], gid)
        with self.assertRaises(CommandFailedError) as e:
            self.mgr_cluster.mon_manager.raw_cluster_cmd(
                'mgr', 'self-test', 'python-version')
        self.assertEqual(e.exception.exitstatus, errno.EIO)

    def _rss_counter(self):
        perf = json.loads(self.mgr_cluster.mon_manager.raw_cluster_cmd(
            'tell', 'mgr', 'perf', 'dump'))
        return perf['mgr_module_selftest']['mem_rss_current']

    def test_rss(self):
        # the module's memory counter describes its own process
        pid = self._child_pid()
        rss = int(self._remote().sh('ps -o rss= -p {}'.format(pid))) * 1024
        self.wait_until_true(lambda: abs(self._rss_counter() - rss) < rss / 4,
                             timeout=30)

        # and a process over the limit restarts, in the same active mgr
        gid = self.mgr_cluster.get_mgr_map()['active_gid']
        self.config_set('mgr', 'mgr_process_module_rss_limit', '400M')
        try:
            # the reply may lose the race with the kill
            self.mgr_cluster.mon_manager.run_cluster_cmd(
                args=['mgr', 'self-test', 'eval',
                      "mgr.ballast = b'x' * (500 * 1024 * 1024)"],
                check_status=False)
            self.wait_until_true(lambda: self._child_pid() not in ('', pid),
                                 timeout=60)
            self.wait_for_health('MGR_MODULE_RESTARTED', 30)
            self.assertEqual(self.mgr_cluster.get_mgr_map()['active_gid'], gid)
        finally:
            self.config_rm('mgr', 'mgr_process_module_rss_limit')

    def test_respawn(self):
        # enabling a module respawns the mgr in place; the old module
        # process must not outlive it
        old = self._child_pid()
        self._load_module('hello')
        self.wait_until_true(lambda: self._child_pid() not in ('', old),
                             timeout=30)
        ps = self._remote().sh('ps -o stat= -p {} || true'.format(old)).strip()
        self.assertEqual(ps, '')


class TestPrometheusProcess(MgrTestCase):
    """
    That prometheus serves the same metrics in its own process as in
    ceph-mgr.
    """
    MGRS_REQUIRED = 1

    def setUp(self):
        super().setUp()
        self.setup_mgrs()

    def tearDown(self):
        self.config_rm('mgr', 'mgr_process_modules')
        super().tearDown()

    def _families(self):
        text = requests.get(self._get_uri('prometheus') + 'metrics').text
        return sorted(line.split()[2] for line in text.splitlines()
                      if line.startswith('# TYPE '))

    def test_metrics(self):
        self._assign_ports('prometheus', 'server_port')
        self._load_module('prometheus')
        in_mgr = self._families()
        self.assertNotEqual(in_mgr, [])

        self.config_set('mgr', 'mgr_process_modules', 'prometheus')
        self.setup_mgrs()
        self._assign_ports('prometheus', 'server_port')
        self._load_module('prometheus')
        remote = self.mgr_cluster.mgr_daemons[self.mgr_cluster.get_active_id()].remote
        self.assertNotEqual(
            remote.sh('pgrep -f "mgr_process [p]rometheus" || true').strip(), '')
        self.assertEqual(self._families(), in_mgr)
