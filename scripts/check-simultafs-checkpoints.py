#!/usr/bin/env python3
"""Exercise real encrypted SimultaFS over an isolated ordered gateway and restore."""
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import subprocess
from types import SimpleNamespace

spec = importlib.util.spec_from_file_location('ordered_probe', Path(__file__).with_name('check-ordered-writeback.py'))
probe_module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe_module)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rclone', required=True)
    parser.add_argument('--simultafs', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--drive-remote')
    parser.add_argument('--control-rclone')
    parser.add_argument('--config')
    args = parser.parse_args()
    os.umask(0o077)
    work = Path(args.work_dir).resolve()
    work.mkdir(mode=0o700, parents=True, exist_ok=False)
    args.rclone, args.simultafs = str(Path(args.rclone).resolve()), str(Path(args.simultafs).resolve())
    def new_probe(name, drive=False):
        return probe_module.Probe(SimpleNamespace(rclone=args.rclone, work_dir=str(work / name),
                                                 drive_remote=args.drive_remote if drive else None,
                                                 config=args.config, control_rclone=args.control_rclone))
    source, restored = new_probe('source', drive=bool(args.drive_remote)), None
    passwords = []
    for number in range(4):
        path = work / ('password-' + str(number))
        path.write_text(secrets.token_hex(24) + '\n')
        passwords.append(path)
    log = (work / 'client.log').open('ab')
    mounting = None
    mountpoint = None
    report = {'scope': 'real encrypted SimultaFS; isolated ' + ('Drive' if args.drive_remote else 'local') + ' backend; fresh-copy restore',
              'client_sha256': hashlib.sha256(Path(args.simultafs).read_bytes()).hexdigest()}
    def command(p, name, password=2, extra=(), background=False):
        env = os.environ.copy()
        env.update(S3_ACCESS_KEY_ID=p.access, S3_SECRET_ACCESS_KEY=p.secret,
                   AWS_ACCESS_KEY_ID=p.access, AWS_SECRET_ACCESS_KEY=p.secret, AWS_EC2_METADATA_DISABLED='true')
        call = [args.simultafs, name, '--bucket', 'probe', '--prefix', 'volume/',
                '--endpoint-url', 'http://127.0.0.1:' + str(p.port), '--force-path-style',
                *(['--password-file', str(passwords[password])] if name != 'header-backup' else []), *map(str, extra)]
        if background:
            return subprocess.Popen(call, env=env, stdout=log, stderr=log)
        result = subprocess.run(call, env=env, capture_output=True, timeout=180)
        log.write(name.encode() + b'\n' + result.stdout + result.stderr)
        log.flush()
        assert result.returncode == 0, name + ': ' + result.stderr.decode(errors='replace')[-400:]
        return result.stdout.decode()
    def unmount():
        nonlocal mounting, mountpoint
        if mounting:
            process = mounting
            mounting = None
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
            process.wait(timeout=40)
            assert process.returncode == 0, 'mount process failed; inspect client.log'
            assert not os.path.ismount(mountpoint)
    try:
        source.start()
        command(source, 'format', 0, ['--create-bucket', '--chunk-size', 65536, '--pack-size', 65536])
        initial = command(source, 'inspect', 0, ['--verify'])
        assert 'Header version: 10' in initial, 'expected PR #14 protocol client'
        first_slot = re.search(r'Slot UUID: ([0-9a-f-]+)', initial).group(1)
        filesystem_id = re.search(r'Volume ID: ([0-9a-f-]+)', initial).group(1)
        added = command(source, 'add-key', 0, ['--new-password-file', passwords[1]])
        second_slot = re.search(r'Added keyslot: ([0-9a-f-]+)', added).group(1)
        command(source, 'change-key', 1, ['--slot', second_slot, '--new-password-file', passwords[2]])
        command(source, 'remove-key', 2, ['--slot', second_slot, '--target-slot', first_slot])
        verified = command(source, 'inspect', 2, ['--verify'])
        assert 'Keyslots: 1' in verified
        backup = work / 'header.backup'
        command(source, 'header-backup', 2, ['--output', backup])
        command(source, 'change-key', 2, ['--new-password-file', passwords[3]])
        current = command(source, 'inspect', 3, ['--verify'])
        etag = re.search(r'ETag: (.+)', current).group(1)
        command(source, 'header-restore', 2, ['--input', backup, '--expected-id', filesystem_id,
                                           '--expected-etag', etag, '--offline'])
        command(source, 'inspect', 2, ['--verify'])
        report.update(format_v10=True, add_key=True, change_key=True, remove_key=True, header_restore=True)
        mountpoint = work / 'mount-source'
        mountpoint.mkdir()
        cache = work / 'cache-source'
        mounting = command(source, 'mount', 2, [mountpoint, '--cache-dir', cache,
                           '--chunk-size', 65536, '--pack-size', 65536, '--gc-interval-seconds', 0,
                           '--writeback-delay-ms', 0, '--shutdown-timeout', 30], background=True)
        def mounted():
            if mounting.poll() is not None:
                raise AssertionError('mount exited; inspect private client.log')
            return os.path.ismount(mountpoint)
        probe_module.wait(mounted, 'real FUSE mount', timeout=60)
        directory = mountpoint / 'documents'
        directory.mkdir()
        small, large = b'checkpoint-smoke\n', bytes(range(256)) * 768
        for name, body in [('small', small), ('large', large)]:
            with (directory / name).open('wb') as out:
                out.write(body)
                out.flush()
                os.fsync(out.fileno())
        os.link(directory / 'small', directory / 'alias')
        (directory / 'small').rename(directory / 'renamed')
        assert (directory / 'alias').read_bytes() == small
        (directory / 'alias').unlink()
        assert set(x.name for x in directory.iterdir()) == {'renamed', 'large'}
        assert (directory / 'large').read_bytes() == large
        unmount()
        command(source, 'gc', 2, ['--online', '--delete', '--retention-seconds', 0])
        command(source, 'fsck', 2, ['--offline'])
        probe_module.wait(source.settled, 'encrypted filesystem checkpoint', timeout=120)
        probe_module.wait(lambda: source.status()['pendingDeletes'] == 0, 'filesystem GC deferred deletes', timeout=120)
        source.stop()
        root_bytes = source.direct(probe_module.ROOT)
        header_bytes = source.direct(probe_module.PREFIX + 'header')
        source.export_heads(root_bytes, header_bytes)
        report.update(real_fuse_io=True, hardlink_rename_unlink=True, fsync=True, online_gc=True, source_fsck=True)
        restored = new_probe('restored')
        if source.remote:
            copied = subprocess.run([args.control_rclone, '--config', source.config, 'copy',
                                     source.remote + '/probe/volume', str(restored.backend / 'probe/volume'),
                                     '--exclude', '/.rclone-ordered/**', '--exclude', '/namespace/root',
                                     '--exclude', '/header'], capture_output=True, timeout=300)
            assert copied.returncode == 0, 'copying owned Drive fixture data failed'
        else:
            for item in source.backend.rglob('*'):
                relative = item.relative_to(source.backend)
                if '.rclone-ordered' in relative.parts or str(relative) in ('probe/volume/header', 'probe/volume/namespace/root'):
                    continue
                target = restored.backend / relative
                if item.is_dir():
                    target.mkdir(parents=True, exist_ok=True)
                elif item.is_file():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(item, target)
        for key in ['probe/volume/header', 'probe/volume/namespace/root']:
            target = restored.backend / key
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source.work / 'exported' / key, target)
        restored.start()
        command(restored, 'inspect', 2, ['--verify'])
        command(restored, 'fsck', 2, ['--offline'])
        mountpoint = work / 'mount-restored'
        mountpoint.mkdir()
        mounting = command(restored, 'mount', 2, [mountpoint, '--cache-dir', work / 'cache-restored',
                           '--chunk-size', 65536, '--pack-size', 65536, '--gc-interval-seconds', 0,
                           '--writeback-delay-ms', 0, '--shutdown-timeout', 30], background=True)
        probe_module.wait(mounted, 'restored FUSE mount', timeout=60)
        assert (mountpoint / 'documents' / 'renamed').read_bytes() == small
        assert (mountpoint / 'documents' / 'large').read_bytes() == large
        unmount()
        probe_module.wait(restored.settled, 'fresh journal bootstrap checkpoint', timeout=120)
        report.update(fresh_backend_restore=True, restored_fsck=True, restored_fuse_readback=True, verified=True)
    finally:
        try:
            unmount()
        finally:
            source.stop()
            if restored:
                restored.stop()
            log.close()
            if source.remote:
                if report.get('verified'):
                    source.cleanup_drive()
                    report['owned_drive_fixture_deleted'] = True
                Path(source.config).unlink(missing_ok=True)
            for password in passwords:
                password.unlink(missing_ok=True)
            (work / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
