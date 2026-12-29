"""Run under the relocated macOS probe's standalone interpreter, not the development venv."""

import gc
import json
import platform
import sys
import weakref
from pathlib import Path

import m0_binding
import pb_tokei
from pb_tokei.annotate.ball import BallTrackingService
from pb_tokei.vision_tasks.request import sample_frames_for_segment

prefix = Path(sys.prefix).resolve()
assert sys.flags.isolated and all(
    Path(mod.__file__).resolve().is_relative_to(prefix)
    for mod in (m0_binding, pb_tokei)
)


def count(end):
    return len(sample_frames_for_segment(100, end, 4))


handle = weakref.ref(count)
reg = m0_binding.Registration(count)
del count
assert reg.resolve(111) == 4 and reg.resolve(120) == 6
del reg
gc.collect()
assert handle() is None
print(
    json.dumps(
        {
            "python": platform.python_version(),
            "arch": platform.machine(),
            "isolated": True,
            "service": BallTrackingService.__name__,
            "sample_counts": [4, 6],
            "released": True,
        }
    )
)
