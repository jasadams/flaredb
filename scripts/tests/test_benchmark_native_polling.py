"""Fault injection for the finite benchmark supervisor's ownership guarantees."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location('native_polling_runner', Path(__file__).parents[1] / 'benchmark-native-polling.py')
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class FakeProcess:
    returncode = None
    awaited = False

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = -15

    def kill(self):
        self.returncode = -9

    def wait(self, timeout):
        self.awaited = True
        return self.returncode


class FakeRun(RUNNER.Run):
    foreign = False
    lookup_failure = False

    def command(self, args, timeout=30, check=True):
        self.commands.append(args)
        value, code = '', 0
        if args[:2] == ['podman', 'inspect']:
            owner = 'someone-else' if self.foreign else self.nonce
            value = json.dumps([{'Id': self.cid, 'Config': {'Labels': {'fla187.owner': owner}}}])
        elif args[:3] == ['podman', 'volume', 'inspect']:
            value = json.dumps([{'Name': self.volume, 'Labels': {'fla187.owner': self.nonce}}])
        elif 'exists' in args:
            code = 1
        return subprocess.CompletedProcess(args, code, value, '')

    def unit_info(self, unit):
        if self.lookup_failure:
            raise RuntimeError('manager unavailable: absence unknown')
        return {'LoadState': 'not-found', 'ActiveState': 'inactive'}


class ReadyBrokerRun(FakeRun):
    def command(self, args, timeout=30, check=True):
        if args[:2] == ['podman', 'run']:
            self.commands.append(args)
            self.cidfile.write_text('c' * 64)
            return subprocess.CompletedProcess(args, 0, 'c' * 64, '')
        if args[:2] == ['podman', 'logs']:
            self.commands.append(args)
            return subprocess.CompletedProcess(args, 0, '', 'Successfully started Redpanda!')
        return super().command(args, timeout, check)


class RunnerOwnershipTests(unittest.TestCase):
    def test_broker_readiness_accepts_stderr_and_reserves_heap_headroom(self):
        with tempfile.TemporaryDirectory() as directory:
            run = ReadyBrokerRun(Path(directory), 'ours')
            self.assertTrue(run.broker().startswith('127.0.0.1:'))
            launch = next(args for args in run.commands if args[:2] == ['podman', 'run'])
            self.assertEqual(launch[launch.index('--memory') + 1], '1073741824')
            self.assertIn('--memory=512M', launch)
            self.assertIn('--unsafe-bypass-fsync=false', launch)
            self.assertEqual(sum(args[:2] == ['podman', 'logs'] for args in run.commands), 1)

    def test_foreign_broker_is_never_stopped_or_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            run = FakeRun(Path(directory), 'ours')
            run.cid, run.foreign = 'a' * 64, True
            with self.assertRaisesRegex(RuntimeError, 'owned cleanup failed'):
                run.cleanup()
            self.assertFalse(any(args[:2] in (['podman', 'stop'], ['podman', 'rm']) for args in run.commands))
            receipt = json.loads((Path(directory) / 'cleanup.json').read_text())
            self.assertEqual(receipt['status'], 'failed')

    def test_partial_creation_cleanup_attempts_broker_volume_and_wrapper_after_scope_error(self):
        with tempfile.TemporaryDirectory() as directory:
            run = FakeRun(Path(directory), 'ours')
            run.cidfile.write_text('b' * 64)
            run.volume, run.lookup_failure = 'fla187-data-ours', True
            run.units.append('fla187-before-ours.scope')
            process = FakeProcess()
            run.processes[run.units[0]] = process
            with self.assertRaisesRegex(RuntimeError, 'owned cleanup failed'):
                run.cleanup()
            self.assertTrue(process.awaited)
            self.assertTrue(any(args[:2] == ['podman', 'stop'] for args in run.commands))
            self.assertTrue(any(args[:3] == ['podman', 'volume', 'rm'] for args in run.commands))
            self.assertTrue(any(args[:3] == ['podman', 'container', 'exists'] for args in run.commands))
            receipt = json.loads((Path(directory) / 'cleanup.json').read_text())
            self.assertEqual(receipt['status'], 'failed', 'unknown scope must not be accepted as empty')

    def test_manager_failure_is_unknown_not_absent(self):
        with tempfile.TemporaryDirectory() as directory:
            run = RUNNER.Run(Path(directory), 'ours')
            response = subprocess.CompletedProcess([], 5, '', 'Failed to connect to bus')
            with patch.object(RUNNER.subprocess, 'run', return_value=response):
                with self.assertRaisesRegex(RuntimeError, 'absence unknown'):
                    run.unit_info('fla187-before-ours.scope')
            self.assertIn('Failed to connect to bus', (Path(directory) / 'commands.json').read_text())

    def test_command_timeout_is_retained_before_propagation(self):
        with tempfile.TemporaryDirectory() as directory:
            run = RUNNER.Run(Path(directory), 'ours')
            error = subprocess.TimeoutExpired(['owned-command'], 2, output=b'partial output', stderr=b'timed out')
            with patch.object(RUNNER.subprocess, 'run', side_effect=error):
                with self.assertRaises(subprocess.TimeoutExpired):
                    run.command(['owned-command'], timeout=2)
            command = json.loads((Path(directory) / 'commands.json').read_text())[0]
            self.assertEqual(command['stdout'], 'partial output')
            self.assertEqual(command['timeout_seconds'], 2)

    def test_input_mutation_after_initial_verification_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.jsonl'
            path.write_text('frozen original input')
            run = RUNNER.Run(Path(directory), 'ours')
            run.frozen['input'] = path, RUNNER.sha(path)
            run.verify_frozen()
            path.write_text('different input')
            with self.assertRaisesRegex(RuntimeError, 'frozen input changed'):
                run.verify_frozen()


if __name__ == '__main__':
    unittest.main()
