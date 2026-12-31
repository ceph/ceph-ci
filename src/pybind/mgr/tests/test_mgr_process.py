import mmap
import os
import socket
import struct
import threading
from multiprocessing.connection import Connection

import pytest

from mgr_process import _Child, _Endpoint, ModuleProcessDied


def _pair(on_call_a, on_call_b):
    sa, sb = socket.socketpair()
    a = _Endpoint(Connection(sa.detach()), on_call_a, lambda kind, args: None)
    b = _Endpoint(Connection(sb.detach()), on_call_b, lambda kind, args: None)
    for ep in (a, b):
        threading.Thread(target=ep.run, daemon=True).start()
    return a, b


def test_calls_both_ways():
    release = threading.Event()

    def on_b(kind, args):
        if kind == 'echo':
            return args
        if kind == 'nested':
            # b calls back into a while a still waits for this reply
            return b.call('double', args[0]) + 1
        if kind == 'unpicklable':
            return lambda: None
        if kind == 'block':
            release.wait()
        raise ImportError('no ' + kind)

    a, b = _pair(lambda kind, args: args[0] * 2, on_b)
    assert a.call('echo', 1, 'x') == (1, 'x')
    assert a.call('nested', 5) == 11
    with pytest.raises(ImportError, match='^no other$'):
        a.call('other')
    with pytest.raises(RuntimeError):
        a.call('unpicklable')

    # the other side going away fails a call in flight, and any later one
    failed = []

    def blocked():
        try:
            a.call('block')
        except ModuleProcessDied as e:
            failed.append(e)
    t = threading.Thread(target=blocked)
    t.start()
    b.close()
    t.join(10)
    assert failed
    with pytest.raises(ModuleProcessDied):
        a.call('echo')
    release.set()


class _StubEndpoint:
    def __init__(self):
        self.calls = []
        self.replies = []

    def call(self, kind, *args):
        self.calls.append(args)
        return self.replies.pop(0)


def test_child_get_cache():
    fd = os.memfd_create('generations')
    os.ftruncate(fd, 16)
    page = mmap.mmap(fd, 16)
    sock, _ = socket.socketpair()
    child = _Child('m', Connection(sock.detach()), os.dup(fd), ('osd_map', 'pg_dump'))
    ep = child.ep = _StubEndpoint()

    ep.replies = [(0, b'{"epoch": 1, "weight": 1.0, "osds": [0]}')]
    osd_map = child.get('osd_map', False)
    assert osd_map['epoch'] == 1 and isinstance(osd_map['weight'], float)
    with pytest.raises(TypeError):
        osd_map['epoch'] = 2
    # a hit sends nothing
    assert child.get('osd_map', False) is osd_map
    assert ep.calls == [('_ceph_get_json', ('osd_map', 2 ** 64 - 1), {})]

    # ceph-mgr bumps the generation
    struct.pack_into('=Q', page, 0, 1)
    ep.replies = [(1, b'{"epoch": 2}')]
    assert child.get('osd_map', False)['epoch'] == 2
    assert ep.calls[-1] == ('_ceph_get_json', ('osd_map', 0), {})
    assert child.get('osd_map', False)['epoch'] == 2
    assert len(ep.calls) == 2

    # mutable and uncached keys always ask, and are not cached
    ep.replies = [(1, b'{"epoch": 2}'), (0, b'{"stats": []}'), (0, b'{"stats": []}')]
    mutable = child.get('osd_map', True)
    mutable['epoch'] = 3
    child.get('df', False)
    child.get('df', False)
    assert len(ep.calls) == 5
    assert child.get('osd_map', False)['epoch'] == 2

    # without a page, ask with the known generation
    child.page = None
    ep.replies = [(1, None)]
    assert child.get('osd_map', False)['epoch'] == 2
    assert ep.calls[-1] == ('_ceph_get_json', ('osd_map', 1), {})
