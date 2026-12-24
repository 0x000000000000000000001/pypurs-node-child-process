# pypurs: raw
import asyncio
import os
import signal as _signal
import subprocess
import sys


def _pending_tasks():
    s = sys.modules.get("_pypurs_pending_tasks")
    if s is None:
        s = set()
        sys.modules["_pypurs_pending_tasks"] = s
    return s


def _track(task):
    pending = _pending_tasks()
    pending.add(task)
    task.add_done_callback(pending.discard)
    return task


def _sig_num(sig):
    if sig is None:
        return _signal.SIGTERM
    if isinstance(sig, int):
        return sig
    if isinstance(sig, str):
        return int(getattr(_signal, sig, _signal.SIGTERM))
    return _signal.SIGTERM


def _sig_name(rc: int) -> str:
    sig = -rc
    try:
        return _signal.Signals(sig).name
    except ValueError:
        return f"SIG{sig}"


def _make_sys_error(exc: Exception, code="ENOENT"):
    err = RuntimeError(str(exc))
    err.code = getattr(exc, "errno", code)
    return err


def _format_output(raw: bytes, encoding):
    if encoding is None or encoding == "buffer":
        return memoryview(bytearray(raw))
    e = str(encoding).lower().replace("-", "")
    if e in ("utf8", "utf_8"):
        return raw.decode("utf-8", "replace")
    if e == "latin1":
        return raw.decode("latin1")
    return raw.decode("utf-8", "replace")


def _build_env(opts):
    if opts and "env" in opts and opts["env"] is not None:
        return {str(k): str(v) for k, v in opts["env"].items()}
    return None


def _build_stdio(opts):
    spec = (opts or {}).get("stdio")
    if spec is None:
        return (subprocess.PIPE, subprocess.PIPE, subprocess.PIPE)
    if isinstance(spec, str):
        if spec == "ignore":
            return (subprocess.DEVNULL, subprocess.DEVNULL, subprocess.DEVNULL)
        if spec == "inherit":
            return (None, None, None)
        return (subprocess.PIPE, subprocess.PIPE, subprocess.PIPE)
    if isinstance(spec, list):
        res = []
        for i in range(3):
            item = spec[i] if i < len(spec) else "pipe"
            if item == "ignore":
                res.append(subprocess.DEVNULL)
            elif item == "inherit":
                res.append(None)
            elif isinstance(item, int):
                res.append(item)
            else:
                res.append(subprocess.PIPE)
        return tuple(res)
    return (subprocess.PIPE, subprocess.PIPE, subprocess.PIPE)


_CP_CLS_CACHE = [None]


def _get_cp_cls():
    if _CP_CLS_CACHE[0] is not None:
        return _CP_CLS_CACHE[0]
    ee_base = sys.modules["_pypurs_event_emitter_cls"]

    class _PyChildProcess(ee_base):
        def __init__(self, file, args, opts=None, shell_cmd=None, cb=None, default_enc="buffer"):
            super().__init__()
            opts = opts or {}
            self.spawnFile = file if shell_cmd is None else "/bin/sh"
            self.spawnArgs = [file, *args] if shell_cmd is None else ["/bin/sh", "-c", shell_cmd]
            self.connected = False
            self.killed = False
            self.exitCode = None
            self.signalCode = None
            self.pid = None
            self._proc = None
            self._spawn_err = None
            stream_cls = sys.modules["_pypurs_stream_cls"]
            self.stdin = None
            self.stdout = None
            self.stderr = None
            self.stdio = [None, None, None]

            si, so, se = _build_stdio(opts)
            cwd = opts.get("cwd")
            env = _build_env(opts)
            shell = opts.get("shell", False)
            try:
                if shell_cmd is not None:
                    exe = shell if isinstance(shell, str) else None
                    self._proc = subprocess.Popen(
                        shell_cmd,
                        shell=True,
                        executable=exe,
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        cwd=cwd,
                        env=env,
                    )
                else:
                    use_shell = bool(shell)
                    exe = shell if isinstance(shell, str) else None
                    cmd = [file, *args] if not use_shell else " ".join([file, *args])
                    self._proc = subprocess.Popen(
                        cmd,
                        shell=use_shell,
                        executable=exe,
                        stdin=si,
                        stdout=so,
                        stderr=se,
                        cwd=cwd,
                        env=env,
                    )
                self.pid = self._proc.pid
            except OSError as exc:
                self._spawn_err = exc

            if self._proc is not None and self._proc.stdin is not None:
                p_in = self._proc.stdin

                def _on_in_write(_st, raw):
                    try:
                        p_in.write(raw)
                        p_in.flush()
                    except OSError as exc:
                        if self.stdin is not None and self.stdin.listenerCount("error") > 0:
                            self.stdin.emit("error", exc)

                def _on_in_end(_st):
                    try:
                        p_in.close()
                    except OSError:
                        pass

                self.stdin = stream_cls(on_write=_on_in_write, on_end=_on_in_end)
            if self._proc is not None and self._proc.stdout is not None:
                self.stdout = stream_cls()
            if self._proc is not None and self._proc.stderr is not None:
                self.stderr = stream_cls()
            self.stdio = [self.stdin, self.stdout, self.stderr]

            enc = opts.get("encoding", default_enc)
            timeout_ms = opts.get("timeout")
            self._start_monitor(cb, enc, timeout_ms)

        def _start_monitor(self, cb, enc, timeout_ms):
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return

            async def _watch():
                await asyncio.sleep(0)
                if self._spawn_err is not None:
                    err = _make_sys_error(self._spawn_err)
                    if cb is not None:
                        cb(err, _format_output(b"", enc), _format_output(b"", enc))
                    self.emit("error", err)
                    return

                self.emit("spawn")
                proc = self._proc
                assert proc is not None

                def _read_pipe(fh, target_stream):
                    chunks = []
                    if fh is None:
                        return b""
                    while True:
                        data = fh.read(65536)
                        if not data:
                            break
                        chunks.append(data)
                    raw = b"".join(chunks)
                    if target_stream is not None:
                        if raw:
                            loop.call_soon_threadsafe(target_stream.push_bytes, raw)
                        loop.call_soon_threadsafe(target_stream.push_bytes, None)
                    return raw

                timeout_s = (timeout_ms / 1000.0) if timeout_ms else None
                out_task = asyncio.to_thread(_read_pipe, proc.stdout, self.stdout)
                err_task = asyncio.to_thread(_read_pipe, proc.stderr, self.stderr)
                wait_task = asyncio.to_thread(proc.wait, timeout_s)
                try:
                    out_bytes, err_bytes, rc = await asyncio.gather(out_task, err_task, wait_task)
                except subprocess.TimeoutExpired as exc:
                    proc.kill()
                    out_bytes, err_bytes = b"", b""
                    rc = -int(_signal.SIGTERM)
                    if cb is not None:
                        cb(
                            _make_sys_error(exc, "ETIMEDOUT"),
                            _format_output(out_bytes, enc),
                            _format_output(err_bytes, enc),
                        )
                        return
                except Exception as exc:
                    if cb is not None:
                        cb(_make_sys_error(exc), _format_output(b"", enc), _format_output(b"", enc))
                    self.emit("error", _make_sys_error(exc))
                    return

                if rc < 0:
                    self.exitCode = None
                    self.signalCode = _sig_name(rc)
                else:
                    self.exitCode = int(rc)
                    self.signalCode = None

                if cb is not None:
                    err_obj = None
                    if rc != 0:
                        err_obj = RuntimeError(f"Command failed with exit code {rc}")
                    cb(err_obj, _format_output(out_bytes, enc), _format_output(err_bytes, enc))

                self.emit("exit", self.exitCode, self.signalCode)
                self.emit("close", self.exitCode, self.signalCode)

            _track(loop.create_task(_watch()))

        def kill(self, sig=None):
            if self._proc is None:
                return False
            self.killed = True
            try:
                os.kill(self._proc.pid, _sig_num(sig))
                return True
            except OSError:
                return False

        def disconnect(self):
            self.connected = False
            self.emit("disconnect")

        def ref(self):
            return self

        def unref(self):
            return self

    _CP_CLS_CACHE[0] = _PyChildProcess
    return _PyChildProcess


def execImpl(cmd):
    return _get_cp_cls()(cmd, [], None, shell_cmd=cmd, default_enc="utf8")


def execOptsImpl(cmd, opts):
    return _get_cp_cls()(cmd, [], opts, shell_cmd=cmd, default_enc="utf8")


def execCbImpl(cmd, cb):
    return _get_cp_cls()(cmd, [], None, shell_cmd=cmd, cb=cb, default_enc="utf8")


def execOptsCbImpl(cmd, opts, cb):
    return _get_cp_cls()(cmd, [], opts, shell_cmd=cmd, cb=cb, default_enc="utf8")


def execFileImpl(file, args):
    return _get_cp_cls()(file, args, None, default_enc="utf8")


def execFileOptsImpl(file, args, opts):
    return _get_cp_cls()(file, args, opts, default_enc="utf8")


def execFileCbImpl(file, args, cb):
    return _get_cp_cls()(file, args, None, cb=cb, default_enc="utf8")


def execFileOptsCbImpl(file, args, opts, cb):
    return _get_cp_cls()(file, args, opts, cb=cb, default_enc="utf8")


def spawnImpl(file, args):
    return _get_cp_cls()(file, args, None)


def spawnOptsImpl(file, args, opts):
    return _get_cp_cls()(file, args, opts)


def _run_sync(cmd, shell, opts):
    opts = opts or {}
    enc = opts.get("encoding", "buffer")
    inp = opts.get("input")
    if isinstance(inp, str):
        inp_bytes = inp.encode("utf-8")
    elif inp is not None:
        inp_bytes = bytes(inp)
    else:
        inp_bytes = None
    timeout_ms = opts.get("timeout")
    timeout_s = (timeout_ms / 1000.0) if timeout_ms else None
    sh = opts.get("shell", shell)
    exe = sh if isinstance(sh, str) else None
    proc = subprocess.run(
        cmd,
        shell=bool(sh),
        executable=exe,
        input=inp_bytes,
        capture_output=True,
        cwd=opts.get("cwd"),
        env=_build_env(opts),
        timeout=timeout_s,
    )
    return proc, enc


def execSyncImpl(cmd):
    proc, enc = _run_sync(cmd, True, None)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed: {cmd} (exit {proc.returncode})")
    return _format_output(proc.stdout, enc)


def execSyncOptsImpl(cmd, opts):
    proc, enc = _run_sync(cmd, True, opts)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed: {cmd} (exit {proc.returncode})")
    return _format_output(proc.stdout, enc)


def execFileSyncImpl(file, args):
    proc, enc = _run_sync([file, *args], False, None)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed: {file} (exit {proc.returncode})")
    return _format_output(proc.stdout, enc)


def execFileSyncOptsImpl(file, args, opts):
    proc, enc = _run_sync([file, *args], False, opts)
    if proc.returncode != 0:
        raise RuntimeError(f"Command failed: {file} (exit {proc.returncode})")
    return _format_output(proc.stdout, enc)


def spawnSyncImpl(file, args):
    return spawnSyncOptsImpl(file, args, None)


def spawnSyncOptsImpl(file, args, opts):
    opts = opts or {}
    enc = opts.get("encoding", "buffer")
    try:
        proc, _ = _run_sync([file, *args], False, opts)
        out = _format_output(proc.stdout, enc)
        err = _format_output(proc.stderr, enc)
        status = proc.returncode if proc.returncode >= 0 else None
        sig = _sig_name(proc.returncode) if proc.returncode < 0 else None
        return {
            "pid": 0,
            "output": [None, out, err],
            "stdout": out,
            "stderr": err,
            "status": status,
            "signal": sig,
            "error": None,
        }
    except Exception as exc:
        empty = _format_output(b"", enc)
        return {
            "pid": 0,
            "output": [None, empty, empty],
            "stdout": empty,
            "stderr": empty,
            "status": None,
            "signal": None,
            "error": _make_sys_error(exc),
        }


def forkImpl(module_path, args):
    return _get_cp_cls()(sys.executable, [module_path, *args], None)


def forkOptsImpl(module_path, args, opts):
    return _get_cp_cls()(sys.executable, [module_path, *args], opts)


def unsafeStdin(cp):
    return cp.stdin


def unsafeStdout(cp):
    return cp.stdout


def unsafeStderr(cp):
    return cp.stderr


def unsafeChannelRefImpl(cp):
    return cp.ref()


def unsafeChannelUnrefImpl(cp):
    return cp.unref()


def sendImpl(_cp, _msg, _handle):
    return False


def sendOptsImpl(_cp, _msg, _handle, _opts):
    return False


def sendCbImpl(_cp, _msg, _handle, cb):
    cb(RuntimeError("IPC channel not connected"))
    return False


def sendOptsCbImpl(_cp, _msg, _handle, _opts, cb):
    cb(RuntimeError("IPC channel not connected"))
    return False
