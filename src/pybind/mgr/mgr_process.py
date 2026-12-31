"""
Run a mgr module in its own python3 process (mgr_process_modules).

ceph-mgr instantiates the proxy class from make_proxy() in place of the
module's own class.  The proxy starts ``python3 -m mgr_process <module>``,
which runs the real module on a pure-Python ceph_module whose
BaseMgrModule forwards every _ceph_* call back to the proxy.  A crash or
an OOM kill of that process then leaves ceph-mgr running.

The two sides talk over a socketpair with multiprocessing's Connection
(pickle).  Either side may send a request at any time.  Requests run on
worker threads, so that a handler can call the other side in turn; the
reader thread only reads.

This file runs in the child before ceph_module exists, so it imports
mgr_module only inside functions, and the child never logs through
logging: the root handler would send each record straight back here.
"""

import errno
import functools
import importlib
import itertools
import os
import pickle
import queue
import signal
import socket
import subprocess
import sys
import threading
import time
import traceback
import types
from concurrent.futures import ThreadPoolExecutor
from multiprocessing.connection import Connection
from typing import Any, Callable, Dict, List, Optional, Tuple


# how long shutdown() waits for the module process before killing it
SHUTDOWN_TIMEOUT = 10

# worker threads per side for requests from the other side
WORKERS = 8

# after the module process dies, restart it after RESTART_DELAY seconds,
# doubling up to RESTART_DELAY_MAX, and back to RESTART_DELAY once a process
# stayed up RESTART_RESET seconds; MGR_MODULE_RESTARTED clears then too
RESTART_DELAY = 1.0
RESTART_DELAY_MAX = 60.0
RESTART_RESET = 300.0

# give up, and fail the module, after this many deaths in CRASH_WINDOW
MAX_CRASHES = 5
CRASH_WINDOW = 600.0

# the last notify of these is not replayed to a new module process
_NO_REPLAY = ('clog', 'command')


class ModuleProcessDied(RuntimeError):
    pass


# exceptions that keep their type across the socket; any other arrives as
# RuntimeError, as remote() reports it today
_EXCEPTIONS = {e.__name__: e for e in (
    ImportError, NameError, NotImplementedError, KeyError, ValueError,
    TypeError, RuntimeError, ModuleProcessDied)}


class _Endpoint:
    """
    One end of the socketpair.  Messages:

    ('call', id, kind, args), answered by ('reply', id, ok, value), where
    value is the result or (exception type name, text);
    ('post', kind, args), one-way.

    The text of an exception is its traceback when `tracebacks` is set, as
    in the child, whose tracebacks end up in crash reports and command
    errors; otherwise just its message.
    """

    def __init__(self,
                 conn: Connection,
                 on_call: Callable[[str, Tuple[Any, ...]], Any],
                 on_post: Callable[[str, Tuple[Any, ...]], None],
                 serial: Optional['queue.Queue[Callable[[], None]]'] = None,
                 serial_kinds: Tuple[str, ...] = (),
                 tracebacks: bool = False) -> None:
        self._conn = conn
        self._tracebacks = tracebacks
        self._on_call = on_call
        self._on_post = on_post
        # calls of serial_kinds run in order on whoever drains `serial`
        self._serial = serial
        self._serial_kinds = serial_kinds
        self._pool = ThreadPoolExecutor(WORKERS, thread_name_prefix='mgr_process')
        self._send_lock = threading.Lock()
        self._lock = threading.Lock()
        self._ids = itertools.count(1)
        # id -> [done, ok, value]
        self._waiting: Dict[int, List[Any]] = {}
        self._closed = False

    def _send(self, msg: Tuple[Any, ...]) -> None:
        with self._send_lock:
            self._conn.send(msg)

    def post(self, kind: str, *args: Any) -> None:
        try:
            self._send(('post', kind, args))
        except OSError:
            pass  # the other side is gone; run() sees EOF

    def call(self, kind: str, *args: Any) -> Any:
        waiter: List[Any] = [threading.Event(), False, None]
        with self._lock:
            if self._closed:
                raise ModuleProcessDied('module process is gone')
            rid = next(self._ids)
            self._waiting[rid] = waiter
        try:
            self._send(('call', rid, kind, args))
        except BaseException as e:
            with self._lock:
                self._waiting.pop(rid, None)
            if isinstance(e, OSError):
                raise ModuleProcessDied(str(e))
            raise
        waiter[0].wait()
        if waiter[1]:
            return waiter[2]
        name, text = waiter[2]
        raise _EXCEPTIONS.get(name, RuntimeError)(text)

    def _serve_call(self, rid: int, kind: str, args: Tuple[Any, ...]) -> None:
        try:
            value = self._on_call(kind, args)
        except BaseException as e:
            text = traceback.format_exc() if self._tracebacks else str(e)
            reply = ('reply', rid, False, (type(e).__name__, text))
        else:
            reply = ('reply', rid, True, value)
        try:
            self._send(reply)
        except OSError:
            pass  # the other side is gone
        except Exception:
            # the result does not pickle
            self._send(('reply', rid, False, ('RuntimeError', traceback.format_exc())))

    def run(self) -> None:
        """Read until EOF, then fail every call still waiting."""
        try:
            while True:
                msg = self._conn.recv()
                if msg[0] == 'reply':
                    _, rid, ok, value = msg
                    with self._lock:
                        waiter = self._waiting.pop(rid, None)
                    if waiter:
                        waiter[1:] = [ok, value]
                        waiter[0].set()
                elif msg[0] == 'call':
                    _, rid, kind, args = msg
                    fn = functools.partial(self._serve_call, rid, kind, args)
                    if self._serial is not None and kind in self._serial_kinds:
                        self._serial.put(fn)
                    else:
                        self._pool.submit(fn)
                else:
                    self._on_post(msg[1], msg[2])
        except (EOFError, OSError):
            pass
        finally:
            self.close()

    def close(self) -> None:
        with self._lock:
            self._closed = True
            waiting, self._waiting = self._waiting, {}
        for waiter in waiting.values():
            waiter[1:] = [False, ('ModuleProcessDied', 'module process died')]
            waiter[0].set()
        self._conn.close()
        # the pool stays: MonCommandCompletion keeps the thread state of the
        # thread that called _ceph_send_command


class _ResultRelay:
    """Stands in for a child's CommandResult: C++ calls complete() on it."""

    def __init__(self, ep: _Endpoint, rid: int) -> None:
        self._ep = ep
        self._rid = rid

    def complete(self, r: int, outb: str, outs: str) -> None:
        self._ep.post('command_result', self._rid, r, outb, outs)


def _exit_reason(rc: int) -> str:
    if rc < 0:
        return 'killed by signal {}'.format(signal.Signals(-rc).name)
    return 'exited with status {}'.format(rc)


@functools.lru_cache(maxsize=None)
def _proxy_base() -> type:
    import ceph_module
    from mgr_module import MgrModule

    class ProcessProxy(MgrModule):
        """
        Stands in for the module inside ceph-mgr.  Built from the module's
        metadata only: its __init__ and methods run in the child.
        """
        _mgr_process_cls: type = object

        def __init__(self, *args: Any) -> None:
            super().__init__(*args)
            self._lock = threading.Lock()
            self._new_endpoint()
            self._child: Optional[subprocess.Popen] = None
            self._stop = threading.Event()
            self._failure = ''
            # from a death until the next process is ready
            self._restarting = False
            self._last_notify: Dict[str, Any] = {}
            self._child_health: Dict[str, Any] = {}
            self._restarted: Dict[str, Any] = {}
            self._restarted_timer: Optional[threading.Timer] = None

        def _new_endpoint(self) -> None:
            sock, self._child_sock = socket.socketpair()
            # requests made before the child runs wait in the socket
            self._ep = _Endpoint(Connection(sock.detach()),
                                 self._on_call, self._on_post)

        def serve(self) -> None:
            delay = RESTART_DELAY
            deaths: List[float] = []
            while True:
                started = time.monotonic()
                reason = self._run_child()
                if reason is None:
                    return
                now = time.monotonic()
                deaths = [t for t in deaths if now - t < CRASH_WINDOW] + [now]
                if len(deaths) >= MAX_CRASHES:
                    # serve() raising marks the module failed: MGR_MODULE_ERROR
                    raise ModuleProcessDied('{}; {} deaths in {}s, not restarting'.format(
                        reason, len(deaths), int(CRASH_WINDOW)))
                if now - started >= RESTART_RESET:
                    delay = RESTART_DELAY
                self._died(reason, len(deaths))
                self.log.error('%s; restarting it in %ds', reason, delay)
                if self._stop.wait(delay):
                    return
                delay = min(delay * 2, RESTART_DELAY_MAX)
                with self._lock:
                    self._new_endpoint()
                    # the new process starts from the last state of each kind
                    for notify_type, notify_id in self._last_notify.items():
                        self._ep.post('notify', notify_type, notify_id)

        def _run_child(self) -> Optional[str]:
            """Run one module process; why it exited, or None on shutdown."""
            with self._lock:
                if self._stop.is_set():
                    return None
                fd = self._child_sock.fileno()
                # cwd: `-m` puts it first on sys.path; the child returns to ours
                self._child = subprocess.Popen(
                    [sys.executable, '-m', 'mgr_process',
                     self.module_name, str(fd), os.getcwd()],
                    pass_fds=[fd],
                    cwd=os.path.dirname(os.path.abspath(__file__)),
                    stdin=subprocess.DEVNULL,
                    env=dict(os.environ,
                             PYTHONPATH=os.pathsep.join(p for p in sys.path if p)))
                self._child_sock.close()
                ep, child = self._ep, self._child
            self.log.info('module process %d started', child.pid)
            # ThreadMonitor accounts CPU and RSS to this process, and kills
            # it over mgr_process_module_rss_limit
            self._ceph_set_process_pid(child.pid)
            ep.run()
            # before the reap, so the pid cannot be reused meanwhile
            self._ceph_set_process_pid(0)
            rc = child.wait()
            if self._stop.is_set():
                return None
            reason = 'module process {} {}{}'.format(
                child.pid, _exit_reason(rc), ': ' + self._failure if self._failure else '')
            self._failure = ''
            return reason

        def _died(self, reason: str, deaths: int) -> None:
            # until the next process is ready: commands get EAGAIN and
            # remote() ImportError, as for a module that is not there
            self._restarting = True
            self._ceph_set_available(False)
            self._ceph_set_uri('')
            if self._restarted_timer:
                self._restarted_timer.cancel()
            self._restarted = {'MGR_MODULE_RESTARTED': {
                'severity': 'warning',
                'summary': "Module '{}' restarted after its process died".format(
                    self.module_name),
                'count': deaths,
                'detail': [reason],
            }}
            self._publish_health()

        def _ready(self) -> None:
            self._restarting = False
            self._ceph_set_available(True)
            if self._restarted:
                self._restarted_timer = threading.Timer(RESTART_RESET, self._clear_restarted)
                self._restarted_timer.daemon = True
                self._restarted_timer.start()

        def _clear_restarted(self) -> None:
            self._restarted = {}
            self._publish_health()

        def _publish_health(self) -> None:
            self._ceph_set_health_checks(dict(self._child_health, **self._restarted))

        def shutdown(self) -> None:
            with self._lock:
                self._stop.set()
                child = self._child
            if self._restarted_timer:
                self._restarted_timer.cancel()
            if child is None:
                self._child_sock.close()
                self._ep.close()
            else:
                self._ep.post('shutdown')
                try:
                    child.wait(SHUTDOWN_TIMEOUT)
                except subprocess.TimeoutExpired:
                    self.log.error('module process %d did not stop in %ds, killing it',
                                   child.pid, SHUTDOWN_TIMEOUT)
                    child.kill()
                    child.wait()
            super().shutdown()

        def notify(self, notify_type: str, notify_id: str) -> None:  # type: ignore[override]
            if notify_type not in _NO_REPLAY:
                self._last_notify[notify_type] = notify_id
            self._ep.post('notify', notify_type, notify_id)

        def _config_notify(self) -> None:
            super()._config_notify()
            self._ep.post('config_notify')

        def _handle_command(self, inbuf: str, cmd: Dict[str, Any]) -> Any:
            if self._restarting:
                return -errno.EAGAIN, '', 'module process is restarting'
            try:
                return self._ep.call('command', inbuf, cmd)
            except ModuleProcessDied:
                return (-errno.EIO, '',
                        'module process died; the command may have partly run')

        def _mgr_process_has_method(self, method: str) -> bool:
            return hasattr(self._mgr_process_cls, method)

        def _mgr_process_remote(self, method: str, args: bytes, kwargs: bytes) -> bytes:
            return self._ep.call('remote', method, args, kwargs)

        def _on_call(self, kind: str, args: Tuple[Any, ...]) -> Any:
            if kind == 'ceph':
                name, a, kw = args
                if not name.startswith('_ceph_'):
                    raise NameError(name)
                if name == '_ceph_get':
                    # cached results are mappingproxy, which does not pickle
                    a = (a[0], True)
                elif name == '_ceph_set_health_checks':
                    # merged with MGR_MODULE_RESTARTED
                    self._child_health = a[0]
                    self._publish_health()
                    return None
                return getattr(self, name)(*a, **kw)
            if kind == 'send_command':
                rid, a, kw = args
                self._ceph_send_command(_ResultRelay(self._ep, rid), *a, **kw)
                return None
            raise ValueError('unknown call {}'.format(kind))

        def _on_post(self, kind: str, args: Tuple[Any, ...]) -> None:
            if kind == 'log':
                self._ceph_log(*args)
            elif kind == 'mgr_log':
                ceph_module.mgr_log(*args)
            elif kind == 'ready':
                self._ready()
            elif kind == 'failed':
                self._failure = args[0]
                self._ceph_log('module process failed: {}'.format(args[0]))

    return ProcessProxy


def make_proxy(cls: type, module_name: str) -> type:
    """Called by PyModule::load() for a module in mgr_process_modules."""
    attrs = {k: getattr(cls, k)
             for k in ('MODULE_OPTIONS', 'MODULE_OPTION_DEFAULTS')
             if hasattr(cls, k)}
    attrs['can_run'] = staticmethod(getattr(cls, 'can_run'))
    attrs['_mgr_process_cls'] = cls
    return type(cls.__name__, (_proxy_base(),), attrs)


class _LogWriter:
    """sys.stdout and sys.stderr of the child, as ceph_logger does it."""

    def __init__(self, ep: _Endpoint) -> None:
        self._ep = ep

    def write(self, s: str) -> int:
        if s.rstrip('\n'):
            self._ep.post('mgr_log', 4, s.rstrip('\n'))
        return len(s)

    def flush(self) -> None:
        pass


class _Child:
    def __init__(self, module_name: str, conn: Connection) -> None:
        self.name = module_name
        # notifies and commands run in order here, as on the module
        # finisher in ceph-mgr
        self.finisher: 'queue.Queue[Callable[[], None]]' = queue.Queue()
        self.ep = _Endpoint(conn, self._on_call, self._on_post,
                            serial=self.finisher, serial_kinds=('command',),
                            tracebacks=True)
        self.ids = itertools.count(1)
        self.results: Dict[int, Any] = {}
        self.module: Any = None
        self.serve_thread: Optional[threading.Thread] = None

    def log(self, level: int, record: str) -> None:
        self.ep.post('mgr_log', level, '[{}] {}'.format(self.name, record))

    def make_ceph_module(self) -> types.ModuleType:
        child = self

        class BaseMgrModule:
            def __init__(self, *args: Any) -> None:
                pass

            def __getattr__(self, name: str) -> Any:
                if not name.startswith('_ceph_'):
                    raise AttributeError(name)

                def forward(*args: Any, **kwargs: Any) -> Any:
                    return child.ep.call('ceph', name, args, kwargs)
                return forward

            def _ceph_log(self, record: str) -> None:
                child.ep.post('log', record)

            def _ceph_get_osdmap(self) -> Any:
                raise NotImplementedError(
                    'get_osdmap() is not available in a module process yet')

            def _ceph_get_context(self) -> Any:
                raise NotImplementedError(
                    'get_context() is not available in a module process yet')

            def _ceph_exit(self, status: int, hard: bool = False) -> None:
                os._exit(status)

            def _ceph_dispatch_remote(self, module_name: str, method_name: str,
                                      args: Any, kwargs: Any) -> Any:
                return pickle.loads(child.ep.call(
                    'ceph', '_ceph_dispatch_remote_pickled',
                    (module_name, method_name, pickle.dumps(args), pickle.dumps(kwargs)),
                    {}))

            def _ceph_send_command(self, result: Any, *args: Any, **kwargs: Any) -> None:
                rid = next(child.ids)
                child.results[rid] = result
                try:
                    child.ep.call('send_command', rid, args, kwargs)
                except BaseException:
                    child.results.pop(rid, None)
                    raise

        class Unavailable:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                raise NotImplementedError(
                    '{} is not available in a module process yet'.format(type(self).__name__))

        m = types.ModuleType('ceph_module')
        setattr(m, 'BaseMgrModule', BaseMgrModule)
        for name in ('BaseMgrStandbyModule', 'BasePyOSDMap',
                     'BasePyOSDMapIncremental', 'BasePyCRUSH'):
            setattr(m, name, type(name, (Unavailable,), {}))
        setattr(m, 'mgr_log', lambda level, record: child.ep.post('mgr_log', level, record))
        return m

    def _on_call(self, kind: str, args: Tuple[Any, ...]) -> Any:
        if kind == 'command':
            return tuple(self.module._handle_command(*args))
        if kind == 'remote':
            method, a, kw = args
            ret = getattr(self.module, method)(*pickle.loads(a), **pickle.loads(kw))
            return pickle.dumps(ret)
        raise ValueError('unknown call {}'.format(kind))

    def _on_post(self, kind: str, args: Tuple[Any, ...]) -> None:
        if kind == 'notify':
            self.finisher.put(functools.partial(self._notify, *args))
        elif kind == 'config_notify':
            self.finisher.put(self._config_notify)
        elif kind == 'command_result':
            rid, r, outb, outs = args
            result = self.results.pop(rid, None)
            if result is not None:
                result.complete(r, outb, outs)
        elif kind == 'shutdown':
            threading.Thread(target=self._shutdown, daemon=True).start()

    def _notify(self, notify_type: str, notify_id: Any) -> None:
        self.module.notify(notify_type, notify_id)

    def _config_notify(self) -> None:
        self.module._config_notify()

    def _shutdown(self) -> None:
        try:
            self.module.shutdown()
            if self.serve_thread:
                self.serve_thread.join()
        except BaseException:
            self.log(0, 'shutdown: ' + traceback.format_exc())
        os._exit(0)

    def _serve(self) -> None:
        try:
            self.module.serve()
        except BaseException:
            self.ep.post('failed', traceback.format_exc())
            os._exit(1)

    def _read(self) -> None:
        self.ep.run()
        # ceph-mgr closed its end, or died
        os._exit(0)

    def main(self) -> None:
        sys.modules['ceph_module'] = self.make_ceph_module()
        sys.stdout = sys.stderr = _LogWriter(self.ep)  # type: ignore[assignment]
        threading.Thread(target=self._read, daemon=True, name='reader').start()
        try:
            from mgr_module import MgrModule
            mod = importlib.import_module(self.name)
            # the first MgrModule subclass, as PyModule::load_subclass_of() picks
            cls = next(v for v in vars(mod).values()
                       if isinstance(v, type) and issubclass(v, MgrModule)
                       and v is not MgrModule)
            cls._register_options(self.name)
            cls._register_commands(self.name)
            self.module = cls(self.name, None, None)
        except BaseException:
            self.ep.post('failed', traceback.format_exc())
            os._exit(1)
        self.ep.post('ready')
        self.serve_thread = threading.Thread(target=self._serve, daemon=True,
                                             name='serve')
        self.serve_thread.start()
        while True:
            fn = self.finisher.get()
            try:
                fn()
            except BaseException:
                self.log(0, traceback.format_exc())


def _child_main(module_name: str, fd: int, cwd: str) -> None:
    os.chdir(cwd)
    try:
        # let the OOM killer pick this process before ceph-mgr
        with open('/proc/self/oom_score_adj', 'w') as f:
            f.write('1000')
    except OSError:
        pass
    _Child(module_name, Connection(fd)).main()


if __name__ == '__main__':
    _child_main(sys.argv[1], int(sys.argv[2]), sys.argv[3])
