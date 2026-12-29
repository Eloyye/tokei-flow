"""Boundary check for a wheel already installed in an isolated interpreter."""

import gc
import json
import platform
import sys
import sysconfig
import timeit
import weakref

import m0_binding


def callback(handle):
    if handle == 13:
        raise LookupError("missing")
    return handle + 7


def bench(fn):
    times = sorted(timeit.repeat(lambda: fn(22), repeat=110, number=10000)[10:])
    return [round(times[i] * 1e5, 1) for i in (49, 94)]


assert sys.prefix != sys.base_prefix
ref = weakref.ref(callback)
reg = m0_binding.Registration(callback)
assert reg.resolve(22) == 29
for handle, kind in [(0, ValueError), (13, LookupError)]:
    try:
        reg.resolve(handle)
    except kind:
        pass
    else:
        raise AssertionError(kind)
report = {
    "os": sys.platform,
    "arch": platform.machine(),
    "python": platform.python_version(),
    "free_threaded": bool(sysconfig.get_config_var("Py_GIL_DISABLED")),
    "direct_ns": bench(callback),
    "round_trip_ns": bench(reg.resolve),
}
del callback
gc.collect()
assert ref() is not None and reg.resolve(22) == 29
del reg
gc.collect()
assert ref() is None
print(json.dumps(report | {"typed_errors": True, "release": True}))
