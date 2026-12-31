import socket
import threading
from multiprocessing.connection import Connection

import pytest

from mgr_process import _Endpoint, ModuleProcessDied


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
