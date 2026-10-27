#!/usr/bin/env python3
"""One owned, bounded FLA-187 baseline/candidate pair. Build/pin before running."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
import uuid

BROKER_IMAGE = 'docker.io/redpandadata/redpanda@sha256:cab4be29c87c6bd529aff6fcfe89f1e6d98307d167b3dcf121ab7b57b2cede32'
PROC_ROOT = Path('/proc')
DIAGNOSTIC_LIMITS = dict(processes=8, threads_per_process=64, threads=256,
                         file_bytes=4096, payload_bytes=2 * 1024**2, seconds=5)

SCOPE_EXEC = r"""
import json, os, pathlib, sys, time
proof, unit, binary = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
group = next(line.split("::",1)[1] for line in pathlib.Path("/proc/self/cgroup").read_text().splitlines() if line.startswith("0::"))
assert group.endswith("/"+unit), "unexpected actual scope"
root = pathlib.Path("/sys/fs/cgroup")/group.lstrip("/")
quota, period = (root/"cpu.max").read_text().split()
assert quota != "max" and int(quota) == 4*int(period), "CPU cap differs"
assert int((root/"memory.max").read_text()) == 6*1024**3, "memory cap differs"
value = {"unit":unit,"cgroup":group,"pid":os.getpid(),"utc":time.time(),"monotonic":time.monotonic(),
         "files":{key:(root/key).read_text() for key in ("cpu.max","cpu.stat","memory.max","memory.current","memory.stat")}}
temporary=proof.with_suffix(".tmp")
temporary.write_text(json.dumps(value,indent=2)+"\n")
temporary.replace(proof)
os.execv(binary,sys.argv[3:])
"""



def sha(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


class Run:
    def __init__(self, root, nonce):
        self.root, self.nonce = root, nonce
        self.commands, self.units = [], []
        self.unit_metadata, self.processes, self.frozen = {}, {}, {}
        self.observed_processes = {}
        self.cid, self.volume = None, None
        self.cidfile = self.root / 'broker.cid'
        self.broker_name = 'fla187-broker-' + self.nonce

    def command(self, args, timeout=30, check=True):
        start = time.time()
        try:
            result = subprocess.run(args, text=True, capture_output=True, timeout=timeout)
        except subprocess.TimeoutExpired as error:
            decode = lambda value: value.decode(errors='replace') if isinstance(value, bytes) else value
            self.commands.append(dict(argv=args, utc=start, timeout_seconds=timeout,
                                      stdout=decode(error.stdout), stderr=decode(error.stderr)))
            write(self.root / 'commands.json', self.commands)
            raise
        self.commands.append(dict(argv=args, utc=start, exit=result.returncode,
                                  stdout=result.stdout, stderr=result.stderr))
        write(self.root / 'commands.json', self.commands)
        if check and result.returncode:
            raise RuntimeError(f'command failed ({result.returncode}): {args[0:4]}')
        return result

    def broker(self):
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            port = listener.getsockname()[1]
        volume = 'fla187-data-' + self.nonce
        if self.command(['podman', 'volume', 'exists', volume], check=False).returncode != 1:
            raise RuntimeError('chosen volume already exists or volume check failed')
        self.volume = volume
        self.command(['podman', 'volume', 'create', '--label', 'fla187.owner=' + self.nonce, volume])
        self.command(['podman', 'run', '--detach', '--cidfile', str(self.cidfile),
                      '--name', self.broker_name,
                      '--volume', volume + ':/var/lib/redpanda/data',
                      '--label', 'fla187.owner=' + self.nonce,
                      '--cpus', '1', '--memory', '1073741824', '--pids-limit', '256',
                      '-p', f'127.0.0.1:{port}:9092', BROKER_IMAGE,
                      'redpanda', 'start', '--overprovisioned', '--smp=1',
                      '--memory=512M', '--reserve-memory=0M', '--node-id=0',
                      '--check=false', '--unsafe-bypass-fsync=false', '--kafka-addr=0.0.0.0:9092',
                      f'--advertise-kafka-addr=127.0.0.1:{port}'], timeout=90)
        self.cid = self.cidfile.read_text().strip()
        self.check_broker_owner()
        deadline = time.monotonic() + 90
        while True:
            logs = self.command(['podman', 'logs', self.cid])
            if 'Successfully started Redpanda!' in logs.stdout + logs.stderr:
                break
            if not self.check_broker_owner()['State']['Running']:
                raise RuntimeError('owned broker exited before readiness; inspect retained logs')
            if time.monotonic() >= deadline:
                raise RuntimeError('owned broker startup deadline')
            time.sleep(1)
        return f'127.0.0.1:{port}'

    def check_broker_owner(self):
        info = json.loads(self.command(['podman', 'inspect', self.cid]).stdout)[0]
        if info['Id'] != self.cid or info['Config']['Labels'].get('fla187.owner') != self.nonce:
            raise RuntimeError('broker ownership changed')
        write(self.root / 'broker-inspect.json', info)
        return info

    def unit_info(self, unit, timeout=10):
        args = ['systemctl', '--user', 'show', unit, '-p', 'LoadState',
                '-p', 'InvocationID', '-p', 'ControlGroup', '-p', 'ActiveState']
        result = subprocess.run(args, text=True, capture_output=True, timeout=timeout)
        info = dict(line.split('=', 1) for line in result.stdout.splitlines() if '=' in line)
        if info.get('LoadState') == 'not-found':
            return info
        if result.returncode or info.get('LoadState') != 'loaded':
            self.commands.append(dict(argv=args, exit=result.returncode, stdout=result.stdout, stderr=result.stderr))
            write(self.root / 'commands.json', self.commands)
            raise RuntimeError('scope lookup failed, absence unknown: ' + unit)
        return info

    def verify_frozen(self):
        for name, (path, expected) in self.frozen.items():
            if sha(path) != expected:
                raise RuntimeError('frozen input changed: ' + name)

    def bind_unit(self, unit, info):
        previous = self.unit_metadata.get(unit)
        if previous and (previous['InvocationID'] != info['InvocationID'] or
                         previous['ControlGroup'] != info['ControlGroup']):
            raise RuntimeError('owned scope identity changed: ' + unit)
        if info.get('ControlGroup') and not info['ControlGroup'].endswith('/' + unit):
            raise RuntimeError('scope cgroup differs from selected unit')
        self.unit_metadata[unit] = info

    def scope_members(self, unit):
        info = self.unit_info(unit)
        if info.get('InvocationID'):
            self.bind_unit(unit, info)
        group = info.get('ControlGroup') or self.unit_metadata.get(unit, {}).get('ControlGroup')
        if not group:
            return []
        try:
            return (Path('/sys/fs/cgroup') / group.lstrip('/') / 'cgroup.procs').read_text().split()
        except FileNotFoundError:
            return []

    def sample(self, unit):
        info = self.unit_info(unit)
        group = info.get('ControlGroup')
        value = dict(utc=time.time(), monotonic=time.monotonic(), unit=unit, unit_info=info)
        if info.get('InvocationID'):
            self.bind_unit(unit, info)
        if not group:
            return value
        path = Path('/sys/fs/cgroup') / group.lstrip('/')
        try:
            value['cgroup'] = {name: (path / name).read_text() for name in
                               ('cpu.stat', 'cpu.max', 'memory.current', 'memory.max', 'memory.stat', 'cgroup.procs')}
            quota, period = value['cgroup']['cpu.max'].split()
            if quota == 'max' or int(quota) != 4 * int(period):
                raise RuntimeError('actual CPU limit differs from four cores')
            if int(value['cgroup']['memory.max']) != 6 * 1024**3:
                raise RuntimeError('actual memory limit differs from 6 GiB')
            value['processes'] = []
            for pid in value['cgroup']['cgroup.procs'].split():
                proc = Path('/proc') / pid
                try:
                    raw = (proc / 'stat').read_text()
                    fields = raw[raw.rfind(')') + 2:].split()
                    value['processes'].append(dict(pid=int(pid), start=int(fields[19]),
                        user_ticks=int(fields[11]), system_ticks=int(fields[12]), rss_pages=int(fields[21]),
                        exe=os.readlink(proc / 'exe'), argv=(proc / 'cmdline').read_bytes().split(b'\0')[:-1]))
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
            for proc in value['processes']:
                proc['argv'] = [a.decode(errors='replace') for a in proc['argv']]
            self.observed_processes[unit] = {
                proc['pid']: proc['start'] for proc in value['processes'][:DIAGNOSTIC_LIMITS['processes']]}
        except FileNotFoundError:
            value['sample_gap'] = 'scope exited while sampled'
        value['loadavg'] = Path('/proc/loadavg').read_text()
        return value

    def capture_diagnostics(self, unit, primary_error):
        """Read only previously observed owners after credit ends, before cleanup."""
        limits = DIAGNOSTIC_LIMITS
        started = time.monotonic()
        result = dict(unit=unit, utc=time.time(), primary_error=repr(primary_error)[:2048],
                      scope='post-failure diagnostics; no processing credit', limits=limits,
                      processes=[], errors=[], payload_bytes=0, threads=0)

        def remaining():
            return max(0, started + limits['seconds'] - time.monotonic())

        def read_file(path):
            if not remaining() or result['payload_bytes'] >= limits['payload_bytes']:
                return {'skipped': 'diagnostic time/payload bound'}
            bound = min(limits['file_bytes'], limits['payload_bytes'] - result['payload_bytes'])
            try:
                with path.open('rb') as source:
                    data = source.read(bound + 1)
                result['payload_bytes'] += min(len(data), bound)
                return dict(text=data[:bound].decode(errors='replace'), truncated=len(data) > bound)
            except OSError as error:
                return {'error': repr(error)[:512]}

        def identity(base, expected_start, group):
            stat, cgroup = read_file(base / 'stat'), read_file(base / 'cgroup')
            if 'text' not in stat or 'text' not in cgroup:
                raise ValueError('owner identity unavailable: ' + repr((stat, cgroup)))
            fields = stat['text'].rsplit(')', 1)[1].split()
            if int(fields[19]) != expected_start or '0::' + group not in cgroup['text'].splitlines():
                raise ValueError('PID start/cgroup differs from previously observed owner')

        owner = self.unit_metadata.get(unit)
        try:
            if not owner or not owner.get('InvocationID') or not owner.get('ControlGroup'):
                raise ValueError('no previously observed scope identity; skip unknown processes')
            current = self.unit_info(unit, timeout=min(1, max(.001, remaining())))
            if any(current.get(k) != owner[k] for k in ('InvocationID', 'ControlGroup')):
                raise ValueError('scope identity changed or already exited')
            group = owner['ControlGroup']
            result['scope_identity'] = owner
            expected = self.observed_processes.get(unit, {})
            if not expected:
                result['errors'].append('no previously observed PID/start identities')
            for pid, start in list(expected.items())[:limits['processes']]:
                if not remaining():
                    break
                base = PROC_ROOT / str(pid)
                item = dict(pid=pid, start=start, files={}, threads=[])
                result['processes'].append(item)
                try:
                    identity(base, start, group)
                    item['files'] = {name: read_file(base / name)
                                     for name in ('stat', 'status', 'wchan', 'stack')}
                    for index, task in enumerate((base / 'task').iterdir()):
                        if (index >= limits['threads_per_process'] or result['threads'] >= limits['threads']
                                or not remaining()):
                            item['threads_truncated'] = True
                            break
                        if not task.name.isdigit():
                            continue
                        thread = dict(tid=int(task.name), files={})
                        item['threads'].append(thread)
                        result['threads'] += 1
                        thread['files'] = {name: read_file(task / name)
                                           for name in ('stat', 'status', 'wchan', 'stack')}
                    identity(base, start, group)
                except (OSError, ValueError, IndexError) as error:
                    # A raced/reused PID is not an owned diagnostic snapshot.
                    item.update(skipped=repr(error)[:1024], files={}, threads=[])
            current = self.unit_info(unit, timeout=min(1, max(.001, remaining())))
            if any(current.get(k) != owner[k] for k in ('InvocationID', 'ControlGroup')):
                result['processes'] = []
                raise ValueError('scope changed while diagnostics were captured')
        except Exception as error:
            result['errors'].append(repr(error)[:1024])
        result['elapsed_seconds'] = time.monotonic() - started
        return result

    def arm(self, name, binary, input_path, brokers, test_filter):
        try:
            return self._arm(name, binary, input_path, brokers, test_filter)
        except Exception as primary_error:
            # Diagnostic failures must never replace the original arm failure.
            try:
                diagnostics = self.capture_diagnostics(f'fla187-{name}-{self.nonce}.scope', primary_error)
                destination = self.root / name
                destination = destination if destination.is_dir() else self.root
                temporary = destination / 'failure-diagnostics.tmp'
                write(temporary, diagnostics)
                temporary.replace(destination / 'failure-diagnostics.json')
            except Exception as diagnostic_error:
                print('Failure diagnostics unavailable: ' + repr(diagnostic_error), flush=True)
            raise

    def _arm(self, name, binary, input_path, brokers, test_filter):
        self.verify_frozen()
        root = self.root / name
        root.mkdir()
        evidence, state = root / 'artifacts', root / 'state'
        evidence.mkdir()
        state.mkdir()
        unit = f'fla187-{name}-{self.nonce}.scope'
        if self.unit_info(unit).get('LoadState') != 'not-found':
            raise RuntimeError('chosen scope already exists')
        self.units.append(unit)
        env = os.environ.copy()
        supplied = dict(FLA187_INPUT_JSONL=str(input_path), FLA187_BROKERS=brokers,
                        FLA187_TOPIC_PREFIX=f'fla187-{name}-{self.nonce}', FLA187_STATE_DIR=str(state),
                        FLA187_EVIDENCE_DIR=str(evidence), FLA187_ARM=name)
        env.update(supplied)
        argv = ['systemd-run', '--user', '--scope', '--quiet', '--unit', unit,
                '-p', 'CPUQuota=400%', '-p', 'MemoryMax=6G',
                '/usr/bin/python3', '-c', SCOPE_EXEC, str(evidence / 'scope-controls.json'), unit,
                str(binary), '--exact', test_filter,
                '--ignored', '--nocapture', '--test-threads=1']
        write(root / 'invocation.json', dict(argv=argv, env=supplied, binary_sha256=sha(binary),
                                            input_sha256=sha(input_path), utc=time.time()))
        with (root / 'test.log').open('wb') as log, (root / 'samples.jsonl').open('w') as samples:
            process = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
            self.processes[unit] = process
            # This is a supervisor bound, not permission to extend the 599.5 s processing window.
            deadline = time.monotonic() + 900
            while process.poll() is None:
                samples.write(json.dumps(self.sample(unit)) + '\n')
                samples.flush()
                sleep_seconds = min(1.0, max(0, deadline - time.monotonic()))
                start_marker, end_marker = evidence / 'timing-start.json', evidence / 'timing-end.json'
                if start_marker.exists() and not end_marker.exists():
                    started = json.loads(start_marker.read_text())['monotonic_seconds']
                    remaining = started + 599.5 - time.monotonic()
                    if remaining <= 0:
                        raise RuntimeError(name + ' external processing deadline: INCONCLUSIVE')
                    sleep_seconds = min(sleep_seconds, remaining)
                if time.monotonic() >= deadline:
                    raise RuntimeError(name + ' overall startup/audit/recovery supervisor deadline')
                time.sleep(sleep_seconds)
            write(root / 'exit.json', dict(exit=process.returncode, utc=time.time()))
            if process.returncode:
                raise RuntimeError(name + ' fixture failed; inspect retained log')
        reap_deadline = time.monotonic() + 5
        while self.scope_members(unit) and time.monotonic() < reap_deadline:
            time.sleep(.1)
        if self.scope_members(unit):
            raise RuntimeError(name + ' left owned children after parent exit')
        self.verify_frozen()
        result = json.loads((evidence / 'capacity-result.json').read_text())
        controls = json.loads((evidence / 'scope-controls.json').read_text())
        if controls['unit'] != unit or controls['pid'] != result.get('harness_parent', {}).get('pid'):
            raise RuntimeError(name + ' actual resource scope proof is absent or has wrong parent identity')
        if (result.get('status') != 'passed' or result.get('input_sha256') != self.frozen['input'][1]
                or result.get('visible', {}).get('rows') != 12000
                or result.get('recovery', {}).get('status') != 'passed'):
            raise RuntimeError(name + ' fixture lacks exact visibility/restart acceptance')
        seconds = result['visible']['elapsed_seconds']
        if not 0 < seconds <= 599.5:
            raise RuntimeError(name + ' invalid/censored processing interval')
        return result

    def cleanup(self):
        outcomes, failures = [], []
        for unit in self.units:
            process = self.processes.get(unit)
            try:
                info = self.unit_info(unit)
                if info.get('InvocationID'):
                    self.bind_unit(unit, info)
                if self.scope_members(unit):
                    self.command(['systemctl', '--user', 'kill', '--kill-whom=all', '--signal=TERM', unit], check=False)
                    deadline = time.monotonic() + 10
                    while self.scope_members(unit) and time.monotonic() < deadline:
                        time.sleep(.1)
                    if self.scope_members(unit):
                        self.command(['systemctl', '--user', 'kill', '--kill-whom=all', '--signal=KILL', unit], check=False)
                    self.command(['systemctl', '--user', 'stop', '--no-block', unit], check=False)
                process = self.processes.get(unit)
                if process and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                deadline = time.monotonic() + 5
                while self.scope_members(unit) and time.monotonic() < deadline:
                    time.sleep(.1)
                members = self.scope_members(unit)
                outcomes.append(dict(unit=unit, identity=self.unit_metadata.get(unit),
                                     final=self.unit_info(unit), remaining_pids=members,
                                     wrapper_exit=process.returncode if process else None))
                if members:
                    raise RuntimeError('owned scope still has processes: ' + unit)
            except Exception as error:
                failures.append(dict(resource=unit, error=repr(error)))
            finally:
                # Reap our known direct child even when manager lookups fail.
                if process and process.poll() is None:
                    try:
                        process.terminate()
                        try:
                            process.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=5)
                    except Exception as error:
                        failures.append(dict(resource=unit + ' wrapper', error=repr(error)))
        # Recover a CID even if the podman client failed/timed out after creation.
        try:
            if not self.cid and self.cidfile.exists():
                self.cid = self.cidfile.read_text().strip()
            if not self.cid:
                found = self.command(['podman', 'inspect', '--type', 'container', self.broker_name], check=False)
                if found.returncode == 0:
                    self.cid = json.loads(found.stdout)[0]['Id']
            if self.cid:
                self.check_broker_owner()
                self.command(['podman', 'logs', self.cid], check=False)
                self.command(['podman', 'stop', '--time', '10', self.cid], timeout=25, check=False)
                self.command(['podman', 'rm', '--volumes', self.cid], timeout=20)
                if self.command(['podman', 'container', 'exists', self.cid], check=False).returncode != 1:
                    raise RuntimeError('owned broker container still exists or absence check failed')
        except Exception as error:
            failures.append(dict(resource='broker', error=repr(error)))
        try:
            if self.volume:
                found = self.command(['podman', 'volume', 'inspect', self.volume], check=False)
                if found.returncode == 0:
                    volume = json.loads(found.stdout)[0]
                    if volume['Name'] != self.volume or volume.get('Labels', {}).get('fla187.owner') != self.nonce:
                        raise RuntimeError('owned broker volume identity differs')
                    self.command(['podman', 'volume', 'rm', self.volume])
                if self.command(['podman', 'volume', 'exists', self.volume], check=False).returncode != 1:
                    raise RuntimeError('owned broker volume still exists or absence check failed')
        except Exception as error:
            failures.append(dict(resource='volume', error=repr(error)))
        write(self.root / 'cleanup.json', dict(status='failed' if failures else 'completed',
              outcomes=outcomes, failures=failures, broker=self.cid, volume=self.volume, utc=time.time()))
        if failures:
            raise RuntimeError('owned cleanup failed; inspect cleanup.json')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--before', type=Path, required=True)
    parser.add_argument('--after', type=Path, required=True)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--provenance', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--test-filter', required=True)
    args = parser.parse_args()
    args.before, args.after, args.input = (x.resolve(strict=True) for x in (args.before, args.after, args.input))
    provenance = json.loads(args.provenance.read_text())
    for key, path in [('before', args.before), ('after', args.after), ('input', args.input)]:
        if provenance[key]['sha256'] != sha(path):
            raise RuntimeError('frozen provenance mismatch: ' + key)
    args.output.mkdir(parents=True, exist_ok=False)
    write(args.output / 'run-inputs.json', dict(provenance=provenance, script_sha256=sha(Path(__file__)),
                                              test_filter=args.test_filter, broker_image=BROKER_IMAGE, utc=time.time(),
                                              clock_ticks=os.sysconf('SC_CLK_TCK'), page_size=os.sysconf('SC_PAGE_SIZE')))
    run = Run(args.output.resolve(), uuid.uuid4().hex[:12])
    run.frozen = {name: (path, provenance[name]['sha256']) for name, path in
                  [('before', args.before), ('after', args.after), ('input', args.input)]}
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    status = 'failed'
    try:
        brokers = run.broker()
        before = run.arm('before', args.before, args.input, brokers, args.test_filter)
        after = run.arm('after', args.after, args.input, brokers, args.test_filter)
        run.verify_frozen()
        if before['input_sha256'] != after['input_sha256'] or before['child_ready']['resources'] != after['child_ready']['resources']:
            raise RuntimeError('matched arm inputs/resource configuration differ')
        comparison = dict(status='completed', scope='matched fixture visibility; not production dashboard throughput',
                          before=before, after=after,
                          observed_ratio=before['visible']['elapsed_seconds'] / after['visible']['elapsed_seconds'])
        write(args.output / 'comparison.json', comparison)
        status = 'completed'
    finally:
        try:
            run.cleanup()
        except BaseException as error:
            write(args.output / 'result.json', dict(status='cleanup_failed', error=repr(error), utc=time.time()))
            raise
        write(args.output / 'result.json', dict(status=status, utc=time.time()))


if __name__ == '__main__':
    main()
