# pypurs: raw


def showKillSignal(ks):
    return str(ks)


def showShell(shell):
    return str(shell)


def fromKillSignalImpl(fromInt, fromStr, sig):
    if isinstance(sig, int) and not isinstance(sig, bool):
        return fromInt(sig)
    if isinstance(sig, str):
        return fromStr(sig)
    raise TypeError(f"Impossible. Got kill signal that was neither int nor string: {sig!r}")
