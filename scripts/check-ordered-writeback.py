#!/usr/bin/env python3
"""Verify ordered replication through real S3 requests and direct backend reads.

Default: disposable local backend with permission failures and SIGKILL recovery.
--drive-remote: a fresh UUID directory on Drive, bandwidth-limited interruptions
and independent rclone reads. Existing prefixes/configurations are never changed.
"""
import argparse
import concurrent.futures
import datetime
import hashlib
import hmac
import http.client
import json
import os
import re
from pathlib import Path
import secrets
import socket
import subprocess
import threading
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET

ROOT = 'volume/namespace/root'
PREFIX = 'volume/'


def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def wait(fn, message, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(.05)
    raise AssertionError(message)


class Probe:
    def __init__(self, args):
        self.args = args
        self.work = Path(args.work_dir).resolve()
        self.work.mkdir(mode=0o700, parents=True, exist_ok=False)
        self.queue = self.work / 'queue'
        self.backend = self.work / 'remote'
        self.backend.mkdir(mode=0o700)
        self.port, self.rc_port = port(), port()
        self.access, self.secret = 'probe-' + secrets.token_hex(8), secrets.token_hex(24)
        self.proc, self.log = None, None
        self.remote = None
        self.config = args.config
        if args.drive_remote:
            assert args.control_rclone and args.config, 'Drive checks require --control-rclone and --config'
            self.remote = args.drive_remote.rstrip('/') + '/codex-ordered-' + uuid.uuid4().hex
            self.config = str(self.work / 'rclone.conf')
            Path(self.config).write_bytes(Path(args.config).read_bytes())
        self.errors, self.samples = [], 0
        self.stopped = threading.Event()

    def start(self, bandwidth=None):
        env = os.environ.copy()
        env['RCLONE_AUTH_KEY'] = json.dumps(self.access + ',' + self.secret)
        self.log = (self.work / 'gateway.log').open('ab')
        command = [str(Path(self.args.rclone).resolve()), 'serve', 's3', self.remote or str(self.backend),
                   '--config', self.config if self.remote else '/dev/null',
                   '--addr', f'127.0.0.1:{self.port}', '--ordered-writeback-dir', str(self.queue),
                   '--ordered-root', 'probe/' + ROOT, '--ordered-writeback-interval', '200ms',
                   '--vfs-cache-mode', 'off', '--force-path-style', '--etag-hash', 'MD5',
                   '--dir-cache-time', '1s', '--stats', '0', '--rc', '--rc-no-auth',
                   '--rc-addr', f'127.0.0.1:{self.rc_port}']
        if bandwidth:
            command += ['--bwlimit', bandwidth]
        self.proc = subprocess.Popen(command, env=env, stdout=self.log, stderr=self.log)
        def ready():
            if self.proc.poll() is not None:
                raise AssertionError('gateway exited; inspect private gateway.log')
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=.2):
                    return True
            except OSError:
                return False
        wait(ready, 'gateway startup', timeout=60)

    def stop(self, kill=False):
        if self.proc and self.proc.poll() is None:
            self.proc.kill() if kill else self.proc.terminate()
            self.proc.wait(timeout=30)
        if self.log:
            self.log.close()
        self.proc, self.log = None, None

    def request(self, method, key=None, body=b'', extra=None, query=None):
        path = '/probe' + ('/' + urllib.parse.quote(key, safe='/') if key is not None else '')
        now = datetime.datetime.now(datetime.timezone.utc)
        day, stamp = now.strftime('%Y%m%d'), now.strftime('%Y%m%dT%H%M%SZ')
        digest = hashlib.sha256(body).hexdigest()
        headers = {'host': f'127.0.0.1:{self.port}', 'x-amz-date': stamp,
                   'x-amz-content-sha256': digest, **(extra or {})}
        names = ';'.join(sorted(headers))
        query_string = urllib.parse.urlencode(sorted((query or {}).items()), quote_via=urllib.parse.quote)
        canonical = '\n'.join([method, path, query_string, ''.join(k + ':' + headers[k] + '\n' for k in sorted(headers)), names, digest])
        scope = day + '/us-east-1/s3/aws4_request'
        signing = ('AWS4' + self.secret).encode()
        for x in (day, 'us-east-1', 's3', 'aws4_request'):
            signing = hmac.new(signing, x.encode(), hashlib.sha256).digest()
        value = 'AWS4-HMAC-SHA256\n' + stamp + '\n' + scope + '\n' + hashlib.sha256(canonical.encode()).hexdigest()
        headers['Authorization'] = ('AWS4-HMAC-SHA256 Credential=' + self.access + '/' + scope +
                                    ', SignedHeaders=' + names + ', Signature=' + hmac.new(signing, value.encode(), hashlib.sha256).hexdigest())
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=45)
        try:
            conn.request(method, path + ('?' + query_string if query_string else ''), body=body if method in ('PUT', 'POST') else None, headers=headers)
            response = conn.getresponse()
            return response.status, dict(response.getheaders()), response.read()
        finally:
            conn.close()

    def put(self, key, body, previous=None):
        condition = {'if-none-match': '*'} if previous is None else {'if-match': '"' + hashlib.md5(previous).hexdigest() + '"'}
        status, _, error = self.request('PUT', key, body, condition)
        assert status == 200, (key, status, error[:300])

    def multipart(self, key, body):
        status, _, response = self.request('POST', key, query={'uploads': ''})
        assert status == 200, response[:250]
        upload = ET.fromstring(response).find('.//{*}UploadId').text
        status, headers, response = self.request('PUT', key, body, query={'uploadId': upload, 'partNumber': '1'})
        assert status == 200, response[:250]
        etag = next(v for k, v in headers.items() if k.lower() == 'etag')
        completion = ('<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>' + etag +
                      '</ETag></Part></CompleteMultipartUpload>').encode()
        return upload, completion

    def rc(self, endpoint):
        conn = http.client.HTTPConnection('127.0.0.1', self.rc_port, timeout=5)
        try:
            conn.request('POST', '/' + endpoint, body=b'')
            response = conn.getresponse()
            assert response.status == 200
            return json.loads(response.read())
        finally:
            conn.close()

    def status(self):
        return next(iter(self.rc('ordered/status')['queues'].values()))

    def transferring(self, suffix):
        return any(x.get('name', '').endswith(suffix) and x.get('bytes', 0) > 0
                   for x in self.rc('core/stats').get('transferring', []))

    def settled(self):
        status = self.status()
        return all(v['committed'] >= v['latest'] and v['latest'] > 0 for v in status['volumes'])

    def raw(self, key):
        if not self.remote:
            try:
                return (self.backend / key).read_bytes()
            except FileNotFoundError:
                return None
        result = subprocess.run([self.args.control_rclone, '--config', self.config,
                                 'cat', self.remote + '/' + key], capture_output=True, timeout=90)
        if result.returncode == 0:
            return result.stdout
        if b'not found' in result.stderr.lower() or b"doesn't exist" in result.stderr.lower():
            return None
        raise AssertionError('independent Drive read failed: ' + result.stderr.decode(errors='replace')[:250])

    def checkpoint(self):
        base = 'probe/' + PREFIX + '.rclone-ordered/'
        if self.remote:
            result = subprocess.run([self.args.control_rclone, '--config', self.config,
                                     'lsjson', '--recursive', '--files-only', self.remote + '/' + base],
                                    capture_output=True, timeout=90)
            if result.returncode:
                if b'not found' in result.stderr.lower():
                    return None
                raise AssertionError('independent completion LIST failed')
            paths = [base + x['Path'] for x in json.loads(result.stdout)]
        else:
            paths = [str(x.relative_to(self.backend)) for x in (self.backend / base).glob('*/commits/*.json')]
        commits = [(int(x.rsplit('/', 1)[1][:-5]), x) for x in paths
                   if re.search(r'/[0-9a-f]{32}/commits/[0-9]{20}\.json$', x)]
        if not commits:
            return None
        sequence, key = max(commits)
        marker = self.raw(key)
        assert marker is not None, 'greatest completion disappeared'
        selected = json.loads(marker)
        assert selected['version'] == 2 and selected['sequence'] == sequence
        selected['_key'], selected['_bytes'] = key, marker
        return selected

    def head(self, reference):
        data = self.raw(reference['object'])
        assert data is not None and len(data) == reference['size']
        assert hashlib.md5(data).hexdigest() == reference['md5']
        return data

    def direct(self, key):
        if key in (ROOT, PREFIX + 'header'):
            selected = self.checkpoint()
            if selected:
                return self.head(selected['root' if key == ROOT else 'header'])
        return self.raw('probe/' + key)

    def export_heads(self, root_bytes, header_bytes):
        output = self.work / 'exported'
        result = subprocess.run([self.args.rclone, 'ordered', 'export-heads', self.remote or str(self.backend),
                                 '--config', self.config if self.remote else '/dev/null',
                                 '--root', 'probe/' + ROOT, '--output', str(output)],
                                capture_output=True, timeout=120)
        assert result.returncode == 0, result.stderr.decode(errors='replace')[:200]
        assert (output / 'probe' / ROOT).read_bytes() == root_bytes
        assert (output / 'probe' / PREFIX / 'header').read_bytes() == header_bytes

    def verify(self):
        selected = self.checkpoint()
        before = self.head(selected['root']) if selected else self.raw('probe/' + ROOT)
        if before is None:
            return False
        failure = None
        try:
            seen = set()
            def visit(key, digest):
                if key in seen:
                    return
                seen.add(key)
                body = self.direct(key)
                assert body is not None and hashlib.sha256(body).hexdigest() == digest, 'missing/corrupt dependency: ' + key
                try:
                    node = json.loads(body)
                except (ValueError, UnicodeError):
                    return
                for child, checksum in node.get('refs', {}).items():
                    visit(child, checksum)
            root = json.loads(before)
            head_bytes = self.head(selected['header']) if selected else self.raw('probe/' + PREFIX + 'header')
            assert head_bytes is not None and head_bytes.startswith(b'test-header')
            for key, digest in root['refs'].items():
                visit(key, digest)
        except (AssertionError, ValueError) as error:
            failure = error
        # A live external reader is not itself a pinned snapshot. Discard a
        # sample if the root changed while its graph was being traversed.
        after = self.checkpoint()
        if (selected or {}).get('sequence') != (after or {}).get('sequence'):
            return False
        if failure:
            raise failure
        self.samples += 1
        return True

    def monitor(self):
        while not self.stopped.wait(.003):
            try:
                self.verify()
            except Exception as error:
                self.errors.append(str(error))
                return

    def cleanup_drive(self):
        if self.remote:
            assert '/codex-ordered-' in self.remote
            subprocess.run([self.args.control_rclone, '--config', self.config,
                            'purge', self.remote], check=True, timeout=120, capture_output=True)


def graph(version, large=8192):
    files = {PREFIX + f'packs/p{version}': bytes([65 + version]) * large,
             PREFIX + f'namespace/objects/v{version}': b'value-' + str(version).encode(),
             PREFIX + f'namespace/history/h{version}': b'history-' + str(version).encode()}
    refs = lambda values: {key: hashlib.sha256(value).hexdigest() for key, value in values.items()}
    page = PREFIX + f'namespace/pages/p{version}'
    files[page] = json.dumps({'refs': refs({k: v for k, v in files.items() if '/history/' not in k})}).encode()
    root = json.dumps({'version': version, 'refs': refs({page: files[page], PREFIX + f'namespace/history/h{version}': files[PREFIX + f'namespace/history/h{version}']})}).encode()
    return files, root


def publish(probe, files, root, previous=None):
    for key, body in files.items():
        probe.put(key, body)
    probe.put(ROOT, root, previous)


def local_checks(p):
    files0, root0 = graph(0)
    p.start()
    assert p.request('PUT')[0] in (200, 409)
    publish(p, files0, root0)
    p.put(PREFIX + 'header', b'test-header')
    wait(p.settled, 'initial checkpoint')
    assert p.verify()
    observer = threading.Thread(target=p.monitor, daemon=True)
    observer.start()
    packs = p.backend / 'probe' / PREFIX / 'packs'
    first_checkpoint = p.checkpoint()
    root_versions = p.backend / 'probe' / PREFIX / '.rclone-ordered' / first_checkpoint['stream'] / 'versions' / 'root'
    assert p.raw('probe/' + ROOT) is None and p.raw('probe/' + PREFIX + 'header') is None
    try:
        # A PUT accepted after the last head must not outlive its DELETE.
        # Let several publication passes run, then kill before any new head.
        unreferenced = PREFIX + 'packs/deleted-before-next-root'
        p.put(unreferenced, b'prepared but never referenced')
        assert p.request('DELETE', unreferenced)[0] == 204
        assert p.request('GET', unreferenced)[0] == 404
        time.sleep(.6)
        status = p.status()
        assert status['pendingPuts'] == 1 and status['pendingDeletes'] == 1, status
        assert p.direct(unreferenced) is None
        p.stop(kill=True)
        p.start()
        time.sleep(.4)
        status = p.status()
        assert status['pendingPuts'] == 1 and status['pendingDeletes'] == 1, status
        p.put(ROOT, root0, root0)
        wait(p.settled, 'post-head PUT/DELETE checkpoint')
        wait(lambda: p.status()['pendingDeletes'] == 0, 'post-head PUT/DELETE recovery')
        assert p.direct(unreferenced) is None and p.request('GET', unreferenced)[0] == 404
        assert p.verify()

        packs.chmod(0o500)
        files1, root1 = graph(1, 262144)
        publish(p, files1, root1, root0)
        for key in files0:
            assert p.request('DELETE', key)[0] == 204
            assert p.request('GET', key)[0] == 404
        wait(lambda: p.status()['pendingPuts'] > 0 and p.status()['volumes'][0]['phase'] == 'data', 'failed data checkpoint')
        time.sleep(.4)
        assert p.direct(ROOT) == root0 and all(p.direct(k) is not None for k in files0)
        assert p.request('GET', ROOT)[2] == root1
        p.stop(kill=True)
        assert p.verify()
        packs.chmod(0o700)
        p.start()
        wait(p.settled, 'checkpoint recovery')
        wait(lambda: p.status()['pendingDeletes'] == 0, 'deferred deletions')
        assert p.direct(ROOT) == root1 and all(p.direct(k) is None for k in files0)
        assert p.verify()

        # Multipart completion uses the SAME publication lock and durable queue.
        multipart_key = PREFIX + 'packs/multipart'
        multipart_body = b'multipart-' * 8192
        upload, completion = p.multipart(multipart_key, multipart_body)
        assert p.request('POST', multipart_key, completion, query={'uploadId': upload})[0] == 200
        files1[multipart_key] = multipart_body
        extended = json.loads(root1)
        extended['refs'][multipart_key] = hashlib.sha256(multipart_body).hexdigest()
        extended['version'] = 10
        extended_body = json.dumps(extended).encode()
        p.put(ROOT, extended_body, root1)
        root1 = extended_body
        multipart_roots = [json.dumps({**extended, 'version': 20 + i}).encode() for i in range(2)]
        staged = [(body, *p.multipart(ROOT, body)) for body in multipart_roots]
        mp_barrier = threading.Barrier(2)
        def complete_root(item):
            body, upload, completion = item
            mp_barrier.wait()
            result = p.request('POST', ROOT, completion,
                               {'if-match': '"' + hashlib.md5(root1).hexdigest() + '"'}, {'uploadId': upload})
            if result[0] != 200:
                assert p.request('DELETE', ROOT, query={'uploadId': upload})[0] == 204
            return body, result[0]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            mp_results = list(pool.map(complete_root, staged))
        assert sorted(status for _, status in mp_results) == [200, 412], mp_results
        root1 = next(body for body, status in mp_results if status == 200)
        wait(p.settled, 'multipart root checkpoint')
        assert p.direct(ROOT) == root1 and p.verify()

        # A failed local root CAS must never become a replication checkpoint.
        barrier = threading.Barrier(8)
        candidates = [json.dumps({**json.loads(root1), 'version': 100 + i}).encode() for i in range(8)]
        def contender(body):
            barrier.wait()
            return body, p.request('PUT', ROOT, body, {'if-match': '"' + hashlib.md5(root1).hexdigest() + '"'})[0]
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(contender, candidates))
        winners = [body for body, status in results if status == 200]
        assert len(winners) == 1 and sum(status == 412 for _, status in results) == 7
        wait(p.settled, 'CAS winner checkpoint')
        assert p.direct(ROOT) == winners[0]

        header_candidates = [b'test-header-new-0', b'test-header-new-1']
        header_barrier = threading.Barrier(2)
        def header_contender(body):
            header_barrier.wait()
            return body, p.request('PUT', PREFIX + 'header', body,
                                   {'if-match': '"' + hashlib.md5(b'test-header').hexdigest() + '"'})[0]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            header_results = list(pool.map(header_contender, header_candidates))
        assert sorted(status for _, status in header_results) == [200, 412]
        winning_header = next(body for body, status in header_results if status == 200)
        wait(p.settled, 'header-only CAS checkpoint')
        assert p.direct(PREFIX + 'header') == winning_header and p.direct(ROOT) == winners[0]

        root_versions.chmod(0o500)
        key2 = PREFIX + 'packs/p2'
        data2 = b'new-data-2'
        root2 = json.dumps({'version': 2, 'refs': {key2: hashlib.sha256(data2).hexdigest()}}).encode()
        p.put(key2, data2)
        p.put(ROOT, root2, winners[0])
        for key in files1:
            assert p.request('DELETE', key)[0] == 204
        wait(lambda: p.status()['volumes'][0]['phase'] == 'versions', 'failed version upload')
        assert p.direct(ROOT) == winners[0] and p.verify()
        p.stop(kill=True)
        root_versions.chmod(0o700)
        p.start()
        wait(p.settled, 'root failure recovery')
        status = p.status()
        wait(lambda: p.status()['pendingDeletes'] == 0, 'delete recovery after version failure')
        assert p.direct(ROOT) == root2 and all(p.direct(k) is None for k in files1)
        assert p.verify()
        (p.backend / first_checkpoint['_key']).write_bytes(first_checkpoint['_bytes'])
        assert p.direct(ROOT) == root2 and p.verify()
        p.stop()
        p.export_heads(root2, winning_header)
        return {'post_head_put_delete_sigkill_recovery': True,
                'data_failure_and_sigkill_recovery': True, 'deferred_delete_and_tombstone': True,
                'cas_clients': 8, 'cas_winners': 1, 'cas_conflicts': 7,
                'multipart_pack_and_root_cas': True, 'header_cas_and_pair_export': True,
                'late_old_completion_ignored': True,
                'version_failure_recovered_and_deletes_resumed': True}
    finally:
        packs.chmod(0o700)
        root_versions.chmod(0o700)
        p.stopped.set()
        observer.join(timeout=10)


def drive_checks(p):
    files0, root0 = graph(0)
    p.start()
    assert p.request('PUT')[0] in (200, 409)
    publish(p, files0, root0)
    p.put(PREFIX + 'header', b'test-header')
    wait(p.settled, 'initial Drive checkpoint', timeout=120)
    assert p.verify()
    old = p.checkpoint()
    assert p.raw('probe/' + ROOT) is None and p.raw('probe/' + PREFIX + 'header') is None
    p.stop()
    p.start('32Ki')
    files1, root1 = graph(1, 512 * 1024)
    publish(p, files1, root1, root0)
    for key in files0:
        assert p.request('DELETE', key)[0] == 204
    wait(lambda: p.transferring('packs/p1'), 'streaming Drive data', timeout=120)
    p.stop(kill=True)
    assert p.direct(ROOT) == root0 and p.verify()
    p.start()
    wait(p.settled, 'Drive data restart recovery', timeout=180)
    wait(lambda: p.status()['pendingDeletes'] == 0, 'Drive DELETE after completion', timeout=120)
    assert all(p.direct(k) is None for k in files0)
    assert p.direct(ROOT) == root1 and p.verify()
    p.put(PREFIX + 'header', b'test-header-updated', b'test-header')
    wait(p.settled, 'header-only checkpoint', timeout=120)
    assert p.direct(PREFIX + 'header') == b'test-header-updated' and p.direct(ROOT) == root1
    p.stop()
    p.start('1Ki')
    root2 = json.dumps({'version': 2, 'refs': {}, 'padding': 'x' * 12288}).encode()
    p.put(ROOT, root2, root1)
    for key in files1:
        assert p.request('DELETE', key)[0] == 204
    wait(lambda: any('/versions/root/' in x.get('name', '') and x.get('bytes', 0) > 0
                     for x in p.rc('core/stats').get('transferring', [])), 'streaming root version', timeout=120)
    p.stop(kill=True)
    assert p.verify()
    p.start()
    wait(p.settled, 'Drive version restart recovery', timeout=180)
    wait(lambda: p.status()['pendingDeletes'] == 0, 'reclamation after restart', timeout=120)
    assert p.direct(ROOT) == root2 and all(p.direct(k) is None for k in files1) and p.verify()
    current = p.checkpoint()
    p.stop()
    # Replay an old completed upload after the newer completion and GC. Its
    # target is a lower immutable sequence, so greatest-sequence selection wins.
    result = subprocess.run([p.args.control_rclone, '--config', p.config, 'rcat',
                             p.remote + '/' + old['_key']], input=old['_bytes'], capture_output=True, timeout=90)
    assert result.returncode == 0
    assert p.checkpoint()['sequence'] == current['sequence'] and p.direct(ROOT) == root2 and p.verify()
    p.export_heads(root2, b'test-header-updated')
    return {'real_drive': True, 'direct_independent_readback': True,
            'data_upload_interruption_recovered': True, 'version_upload_interruption_recovered': True,
            'normal_deletes_reached_drive_after_completion': True,
            'header_only_update_published': True, 'late_old_completion_cannot_rollback': True,
            'exported_selected_pair': True, 'canonical_mutable_heads_not_written': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rclone', required=True)
    parser.add_argument('--work-dir', required=True)
    parser.add_argument('--drive-remote')
    parser.add_argument('--control-rclone')
    parser.add_argument('--config')
    args = parser.parse_args()
    if os.geteuid() == 0 and not args.drive_remote:
        parser.error('local permission-failure checks must run as an unprivileged user')
    os.umask(0o077)
    probe = Probe(args)
    report = {'scope': 'ordered reachable-graph consistency; process crash, not power loss'}
    success = False
    try:
        report.update(drive_checks(probe) if args.drive_remote else local_checks(probe))
        assert not probe.errors, probe.errors
        report['stable_graph_samples'] = probe.samples
        report['verified'] = True
        success = True
    finally:
        probe.stop()
        if success:
            probe.cleanup_drive()
        if probe.remote:
            Path(probe.config).unlink(missing_ok=True)
        (probe.work / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
