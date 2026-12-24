# pypurs: raw


def connectedImpl(cp):
    return bool(cp.connected)


def disconnectImpl(cp):
    cp.disconnect()


def exitCodeImpl(cp):
    return cp.exitCode


def pidImpl(cp):
    return cp.pid


def killImpl(cp):
    return bool(cp.kill())


def killStrImpl(cp, sig):
    return bool(cp.kill(sig))


def killedImpl(cp):
    return bool(cp.killed)


def refImpl(cp):
    return cp.ref()


def unrefImpl(cp):
    return cp.unref()


def signalCodeImpl(cp):
    return cp.signalCode


def spawnArgs(cp):
    return list(cp.spawnArgs)


def spawnFile(cp):
    return cp.spawnFile


def stdio(cp):
    return list(cp.stdio)
