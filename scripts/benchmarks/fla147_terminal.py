#!/usr/bin/env python3
"""Persist ExecStopPost evidence before systemd collects its unit/cgroup."""
import argparse
import json
import os
from pathlib import Path
import sys
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--generation', required=True, type=int)
    parser.add_argument('--unit', required=True)
    args = parser.parse_args()
    errors = []
    environment = {key: os.environ.get(key) for key in
                   ('SERVICE_RESULT', 'EXIT_CODE', 'EXIT_STATUS', 'INVOCATION_ID', 'MAINPID')}
    for key in ('SERVICE_RESULT', 'EXIT_CODE', 'EXIT_STATUS', 'INVOCATION_ID'):
        if not environment[key]:
            errors.append(f'missing systemd terminal variable {key}')
    cgroup_relative = None
    memory = {}
    hook_status = None
    try:
        lines = Path('/proc/self/cgroup').read_text().splitlines()
        cgroup_relative = next(line.split(':', 2)[2] for line in lines if line.startswith('0::'))
    except (OSError, StopIteration) as error:
        errors.append(f'hook cgroup identity: {error}')
    if cgroup_relative is not None:
        cgroup = Path('/sys/fs/cgroup') / cgroup_relative.lstrip('/')
        for name in ('memory.current', 'memory.peak', 'memory.events'):
            try:
                memory[name] = (cgroup / name).read_text().strip()
                if not memory[name]:
                    errors.append(f'empty terminal {name}')
            except OSError as error:
                errors.append(f'terminal {name}: {error}')
        try:
            values = dict(line.split() for line in memory.get('memory.events', '').splitlines())
            for key in ('oom', 'oom_kill'):
                if key not in values:
                    errors.append(f'missing terminal memory.events {key}')
            for value in values.values():
                int(value)
            for key in ('memory.current', 'memory.peak'):
                if key in memory:
                    int(memory[key])
        except ValueError as error:
            errors.append(f'malformed terminal kernel counters: {error}')
    try:
        hook_status = Path('/proc/self/status').read_text()
    except OSError as error:
        errors.append(f'hook process status: {error}')
    evidence = dict(time_ns=time.time_ns(), kind='exec_stop_post', unit=args.unit,
                    engine_generation=args.generation, hook_pid=os.getpid(),
                    systemd=environment, cgroup_relative=cgroup_relative, cgroup=memory,
                    hook_status=hook_status, errors=errors,
                    memory_note='Terminal cgroup current/peak include this Python hook. '
                                'Hook status is not engine RSS; pre-stop engine status is separate.')
    # Fresh generation file; never overwrite an earlier artifact. Partial writes
    # or missing artifacts are rejected by the parent, not interpreted as zero.
    with args.output.open('x') as output:
        json.dump(evidence, output, sort_keys=True)
        output.write('\n')
        output.flush()
        os.fsync(output.fileno())
    return 1 if errors else 0


if __name__ == '__main__':
    sys.exit(main())
