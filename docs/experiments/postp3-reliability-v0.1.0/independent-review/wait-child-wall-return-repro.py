import importlib.util
import json
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('postp3_run_review', Path('scripts/p3-run.py'))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)
clock = {'wall': 1000, 'elapsed': 10}
class CompletedAfterWallJump:
    args = ['trusted-clock-control']
    def wait(self, timeout):
        clock['wall'] = 1100
        return 0
with patch.object(p.time, 'time', side_effect=lambda: clock['wall']), patch.object(p.time, 'monotonic', side_effect=lambda: clock['elapsed']):
    try:
        value = p.wait_child(CompletedAfterWallJump(), 5, started_wall=1000, started_monotonic=10)
        out = {'returned_exit_code': value, 'wall_elapsed_seconds': clock['wall']-1000, 'elapsed_seconds': clock['elapsed']-10, 'late_wall_return_accepted': True}
    except p.subprocess.TimeoutExpired:
        out = {'wall_elapsed_seconds': clock['wall']-1000, 'elapsed_seconds': clock['elapsed']-10, 'late_wall_return_accepted': False}
print(json.dumps(out))
