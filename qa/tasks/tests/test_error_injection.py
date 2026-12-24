"""
Unit tests for the error injection of ceph_manager.py, run from the qa directory:

pytest tasks/tests/test_error_injection.py
"""
import json
import os
from types import SimpleNamespace
from unittest import mock

import pytest
import yaml

from teuthology.exceptions import CommandFailedError
from tasks import ceph_manager

SUITES = os.path.join(os.path.dirname(__file__), '..', '..', 'suites')

EC_POOL = {'pool_name': 'ec', 'erasure_code_profile': 'p', 'size': 6,
           'num_zones': 2}
POOL = {'pool_name': 'rep', 'erasure_code_profile': '', 'size': 3}
MGR_POOL = {'pool_name': '.mgr', 'erasure_code_profile': '', 'size': 3}
OPTION = 'bluestore_debug_inject_read_err'


class Manager(ceph_manager.CephManager):
    """
    A CephManager whose cluster is a list of pools, with some objects in the
    pool "rep". An OSD can be down: it does not run, or busy: its admin socket
    does not answer so many times. The functions in "at" are run just before the
    command of that name.
    """

    def __init__(self, pools, down=(), clean=True, at=None):
        self.pools_now = list(pools)
        self.down = down
        self.busy = {}
        self.is_clean = lambda: clean
        self.at = at or {}
        self.option = 'true'
        self.bad = set()            # (OSD, "namespace/object")
        # (namespace, name): [PG, primary, size]
        self.objects = {
            ('', 'a'): ['1.0', 0, 10],
            ('', 'b'): ['1.0', 0, 10],
            ('ns', 'c/d'): ['1.1', 1, 10],
            ('', 'empty'): ['1.2', 2, 0],
            ('', 'lost'): ['1.9', -1, 10],
        }
        self.injection_enabled = False
        self.data_errors = set()
        self.bad_objects = {}
        self.RADOS_CMD = ['rados']
        self.cluster = 'ceph'
        self.controller = self      # for do_rados()
        self.ctx = SimpleNamespace(daemons=SimpleNamespace(
            get_daemon=lambda type_, osd, cluster: SimpleNamespace(
                running=lambda: osd not in self.down)))
        self.sent = []              # (osd, command...)
        self.logged = []
        self.log = self.logged.append

    def remove_pools(self):
        self.pools_now.clear()

    def delete(self, ns, obj):
        del self.objects[(ns, obj)]
        self.bad = {b for b in self.bad if b[1] != ns + '/' + obj}

    def reply(self, status, out, args, check_status=True, err=''):
        if status and check_status:
            raise CommandFailedError(' '.join(args), status)
        return SimpleNamespace(
            exitstatus=status, stdout=SimpleNamespace(getvalue=lambda: out),
            stderr=SimpleNamespace(getvalue=lambda: err))

    def before(self, command):
        self.at.get(command, lambda: None)()

    def get_osd_dump_json(self):
        return {'pools': list(self.pools_now)}

    def get_osd_status(self):
        return {'live': [0, 1, 2]}

    def admin_socket(self, service_type, service_id, command,
                     check_status=True, timeout=0, stdout=None):
        assert service_type == 'osd' and timeout > 0
        if command[:2] == ['config', 'get']:
            return self.reply(22 if service_id in self.down else 0,
                              json.dumps({command[2]: self.option}), command,
                              check_status)
        self.before(command[0])
        self.sent.append((service_id, *command))
        if service_id in self.down:
            return self.reply(22, '', command, check_status)
        if self.busy.get(service_id):
            self.busy[service_id] -= 1
            return self.reply(124, '', command, check_status)
        if command[0] == 'config':
            return self.reply(0, '{\n    "success": ""\n}\n', command)
        if command[1] not in [p['pool_name'] for p in self.pools_now]:
            return self.reply(0, "Invalid pool '%s''" % command[1], command)
        if command[0] == 'injectdataerr':
            self.bad.add((service_id, command[2]))
        return self.reply(0, 'ok', command)

    def raw_cluster_cmd(self, *args, **kwargs):
        assert args[:2] == ('osd', 'map'), 'a tell fails if the OSD is down'
        self.before('map')
        pg, primary, _ = self.objects.get((args[4], args[3]), ['1.0', 0, 0])
        return self.reply(0 if self.pools_now else 2, json.dumps(
            {'pgid': pg, 'acting_primary': primary}), args).stdout.getvalue()

    def run(self, args, wait, check_status=True, stdout=None, stderr=None):
        assert args[0] == 'timeout'
        args = args[2:]
        assert args[:3] == ['rados', '--pool', 'rep']
        args = args[3:]
        from_primary = '--rados_replica_read_policy=default' in args
        if from_primary:
            args.remove('--rados_replica_read_policy=default')
        if args[0] == '-N':
            ns, command, obj = args[1:4]
        else:
            command = args[0]
        self.before(command)
        if command == 'get':
            assert from_primary, 'ceph.conf may send this to another OSD'
            assert args[4] == '-' and args[-2:] == ['wc', '-c']
            pg, primary, size = self.objects.get((ns, obj), ['', -1, 0])
            if not self.pools_now or self.busy.get('get'):
                size = 0
            if size:
                self.bad.discard((primary, ns + '/' + obj))
            # that of wc, also if there is no such object
            return self.reply(0, '%d\n' % size, args)
        if not self.pools_now:
            return self.reply(1, '', args, check_status)
        if command == 'ls':
            return self.reply(0, ''.join(
                '\t'.join(o) + '\n' for o in self.objects) +
                '\twith locator\tkey\n', args)
        assert command == 'stat'
        if self.busy.get('stat'):
            return self.reply(1, '', args, check_status, 'timed out')
        if (ns, obj) not in self.objects:
            return self.reply(1, '', args, check_status,
                              '(2) No such file or directory')
        return self.reply(
            0, 'rep/%s mtime 2026-12-01T00:00:00.000000+0000, size %d\n' %
            (obj, self.objects[(ns, obj)][2]), args)


@pytest.fixture(autouse=True)
def no_sleep():
    with mock.patch.object(ceph_manager.time, 'sleep') as sleep:
        yield sleep


def commands(manager, name):
    return [c for c in manager.sent if c[1] == name]


def injected(manager):
    """The objects of all injectdataerr commands, sorted"""
    return sorted(c[3] for c in commands(manager, 'injectdataerr'))


@pytest.mark.parametrize('down', [(), (1,), (0, 1, 2)])
@pytest.mark.parametrize('gone_at', [None, 'injectecreaderr',
                                     'injectecclearreaderr'])
def test_ec_read_errors_are_always_cleared(down, gone_at):
    manager = Manager([], down=down)
    manager.at[gone_at] = manager.remove_pools
    for _ in range(20):
        manager.sent.clear()
        manager.pools_now = [EC_POOL, POOL]
        manager.inject_ec_read_errors([0, 1, 2], 15)
        injections = commands(manager, 'injectecreaderr')
        assert {c[0] for c in injections} == {0, 1, 2}
        assert all(c[2:4] == ('ec', '*') for c in injections)
        # osd, pool, object, shard and type
        assert [(c[0],) + c[2:6] for c in injections] == \
            [(c[0],) + c[2:] for c in commands(manager, 'injectecclearreaderr')]
    assert any('exit status 22' in line for line in manager.logged) == bool(down)


def test_ec_read_errors_are_cleared_on_a_busy_osd():
    manager = Manager([EC_POOL])
    manager.at['injectecclearreaderr'] = \
        lambda: manager.busy.setdefault(1, 3)
    with mock.patch.object(ceph_manager.random, 'randrange', return_value=1):
        manager.inject_ec_read_errors([0, 1, 2], 15)
    # not before the fourth try
    assert [c[0] for c in commands(manager, 'injectecclearreaderr')] == \
        [0, 1, 1, 1, 1, 2]
    # not for ever
    manager.busy[1] = 1000
    manager.inject_ec_read_errors([0, 1, 2], 15)
    assert manager.busy[1] > 900


@pytest.mark.parametrize('down', [(), (0, 1, 2)])
def test_ec_write_interrupts(down):
    manager = Manager([EC_POOL], down=down)
    manager.inject_ec_write_interrupts([0, 1, 2], 15)
    first, last = manager.sent
    assert first[:6] == (first[0], 'injectecwriteerr', 'ec', '*', '0', '2')
    assert last == (first[0], 'injectecclearwriteerr', 'ec', '*', '0', '2')


def test_nothing_is_injected_unless_clean(no_sleep):
    manager = Manager([EC_POOL, POOL], clean=False)
    manager.inject_ec_read_errors([0], 15)
    manager.inject_ec_write_interrupts([0], 15)
    manager.inject_data_errors(15)
    assert not manager.sent and not no_sleep.called


def test_the_option_has_to_be_on():
    manager = Manager([EC_POOL, POOL], down=(0,))
    manager.option = 'false'
    for inject in (lambda: manager.inject_ec_read_errors([0], 15),
                   lambda: manager.inject_ec_write_interrupts([0], 15),
                   lambda: manager.inject_data_errors(15)):
        with pytest.raises(Exception, match=OPTION + ' is off on osd.1'):
            inject()
    assert not manager.sent


def test_data_errors():
    manager = Manager([EC_POOL, MGR_POOL, POOL])
    seen = []
    ceph_manager.time.sleep.side_effect = lambda s: seen.append(manager.bad)
    manager.at['get'] = lambda: seen.append(set(manager.bad))
    manager.inject_data_errors(15)
    # one object of PG 1.0 and that of 1.1, on their primaries, but none that
    # is empty, has a locator or has no primary
    assert seen[1] in ({(0, '/a'), (1, 'ns/c/d')}, {(0, '/b'), (1, 'ns/c/d')})
    # all are read, and so repaired
    assert not manager.bad and not manager.bad_objects
    # the other object of PG 1.0 is next, and then there is none left
    for _ in range(3):
        manager.inject_data_errors(15)
    assert injected(manager) == ['/a', '/b', 'ns/c/d']
    assert not manager.bad and not manager.bad_objects


def leave_only_pg_0(manager):
    del manager.objects[('ns', 'c/d')]


@pytest.mark.parametrize('why', ['deleted before', 'truncated', 'no answer',
                                 'no answer at all', 'other primary'])
def test_no_second_bad_object_in_a_pg(why):
    """An error that is left keeps other objects of its PG from getting one"""
    manager = Manager([POOL])
    leave_only_pg_0(manager)
    chosen = []

    def on_inject():
        o, = [o for o in manager.data_errors if o not in chosen]
        chosen.append(o)
        if why == 'deleted before':
            manager.delete(*o[1:])

    def on_get():
        if len(chosen) == 1 and why == 'truncated':
            manager.objects[chosen[0][1:]][2] = 0
        elif len(chosen) == 1 and why == 'other primary':
            manager.objects[chosen[0][1:]][1] = 1
        elif why == 'no answer at all':
            manager.busy['stat'] = True

    manager.at = {'injectdataerr': on_inject, 'get': on_get}
    if why.startswith('no answer'):
        manager.busy['get'] = True
    for _ in range(3):
        manager.busy.pop('stat', None)
        manager.inject_data_errors(15)
        assert len(manager.bad) == len(chosen) == len(manager.bad_objects) == 1
    # Once it is repaired, the other object can have its turn. The first is
    # there again, has data again, can be read, or is back on its OSD
    ns, obj = chosen[0][1:]
    manager.objects[(ns, obj)] = ['1.0', 0, 10]
    manager.busy.clear()
    manager.at.pop('get')
    manager.inject_data_errors(15)
    assert injected(manager) == ['/a', '/b']
    assert bool(manager.bad) == bool(manager.bad_objects) == \
        (why == 'deleted before')


def test_the_pg_of_an_object_that_is_left_is_looked_up_again():
    manager = Manager([POOL])
    leave_only_pg_0(manager)
    manager.busy['get'] = True
    manager.inject_data_errors(15)
    left, = manager.bad_objects
    manager.objects[left[1:]][0] = '1.5'     # after a split
    manager.inject_data_errors(15)
    assert injected(manager) == ['/a', '/b']


def test_an_object_that_is_deleted_leaves_no_error():
    manager = Manager([POOL])
    leave_only_pg_0(manager)
    manager.at['get'] = lambda: [
        manager.delete(ns, obj) for _, ns, obj in manager.bad_objects
        if (ns, obj) in manager.objects]
    manager.inject_data_errors(15)
    manager.inject_data_errors(15)
    assert injected(manager) == ['/a', '/b']
    assert not manager.bad and not manager.bad_objects


@pytest.mark.parametrize('gone_at', ['ls', 'map', 'stat', 'injectdataerr',
                                     'get'])
def test_data_errors_while_the_pool_is_removed(gone_at):
    manager = Manager([POOL])
    manager.at[gone_at] = manager.remove_pools
    manager.inject_data_errors(15)
    assert len(injected(manager)) == \
        (0 if gone_at in ('ls', 'map', 'stat') else
         1 if gone_at == 'injectdataerr' else 2)
    # what is left does not keep the next pool from getting its errors
    manager.at.clear()
    manager.sent.clear()
    manager.inject_data_errors(15)
    manager.pools_now.append(dict(POOL))
    manager.data_errors.clear()
    manager.inject_data_errors(15)
    assert len(injected(manager)) >= 1


def test_data_errors_while_osds_are_down():
    manager = Manager([POOL], down=(0, 1))
    manager.inject_data_errors(15)
    assert len(injected(manager)) == 2


def test_disable_error_injection():
    manager = Manager([POOL], down=(1,))
    manager.busy[2] = 1
    manager.disable_error_injection([0, 1, 2])
    assert manager.sent == [
        (osd, 'config', 'set', OPTION, 'false') for osd in (0, 1, 2, 2)]


def test_job_with_data_errors_only_injects_these():
    """
    A copy_from fails if its source has a bad copy in a PG that is not clean, so
    no other action of the thrasher may run in this job.
    """
    with open(os.path.join(SUITES, 'rados/singleton/all',
                           'client-ops-data-errors.yaml')) as f:
        job = yaml.safe_load(f)
    osds = [int(role[4:]) for node in job['roles'] for role in node
            if role.startswith('osd.')]
    config, = [t['thrashosds'] for t in job['tasks'] if 'thrashosds' in t]
    config['random_eio'] = 0.0      # a default of the task
    manager = mock.MagicMock()
    manager.get_osd_status.return_value = {
        'in': osds, 'live': osds, 'out': [], 'dead': []}
    manager.ctx.ceph[manager.cluster].conf = {}
    with mock.patch.object(ceph_manager.gevent, 'spawn'), \
            mock.patch.object(ceph_manager.teuthology, 'get_first_mon',
                              return_value='mon.a'):
        thrasher = ceph_manager.OSDThrasher(manager, config, 'thrasher',
                                            mock.MagicMock())
    for _ in range(1000):
        assert thrasher.choose_action() == thrasher.inject_data_errors
    # and at its end no error is left for the scrub at the end of the job
    thrasher.stopping = True
    thrasher._do_thrash()
    manager.disable_error_injection.assert_called_once_with(osds)
