import argparse
import datetime
import hashlib
import json
import pathlib
import shlex
import shutil
import subprocess
import sys

REPO = pathlib.Path('/Users/amrsemary/Desktop/CSE361-RJDAP-integration')
PREPARED = REPO / 'results/phase2/netem-prepared-20261213T163706Z'
MOUNT_SOURCE = pathlib.Path('/private/tmp/fleetpulse-netem-source-20261213T164828Z')
IMAGE = 'fleetpulse-netem@sha256:48eb4d59294bcc2d26fb0d037315cb6b2f2e4f39473137febb04410271e48ab8'

BOOTSTRAP = r'''
import datetime, json, os, pathlib, socket, subprocess, sys, time
out = pathlib.Path('/evidence')
def command(argv):
    p = subprocess.run(argv, capture_output=True, text=True)
    return {'argv': argv, 'returncode': p.returncode, 'stdout': p.stdout, 'stderr': p.stderr}
def save(name, value):
    (out / name).write_text(json.dumps(value, indent=2) + '\n')
status = dict(line.split(':', 1) for line in pathlib.Path('/proc/self/status').read_text().splitlines() if ':' in line)
environment = {
    'timestamp_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
    'local_timezone': time.tzname,
    'utc_offset_seconds': -time.timezone,
    'network_namespace': os.readlink('/proc/self/ns/net'),
    'pid1_network_namespace': os.readlink('/proc/1/ns/net'),
    'interfaces': socket.if_nameindex(),
    'capabilities': {k: status.get(k, '').strip() for k in ['CapInh', 'CapPrm', 'CapEff', 'CapBnd', 'CapAmb', 'NoNewPrivs']},
    'mountinfo': pathlib.Path('/proc/self/mountinfo').read_text(),
    'commands': [command(a) for a in [
        ['uname', '-a'], ['python3', '--version'], ['tc', '-V'], ['dumpcap', '--version'],
        ['ip', '-j', 'link', 'show'], ['ip', '-j', 'address', 'show'],
        ['ip', '-j', 'route', 'show'], ['tc', '-s', '-j', 'qdisc', 'show', 'dev', 'lo']]],
}
save('environment-preflight.json', environment)
links = json.loads(environment['commands'][-4]['stdout'])
addresses = json.loads(environment['commands'][-3]['stdout'])
kernel_tunnels = {'tunl0', 'gre0', 'gretap0', 'erspan0', 'ip_vti0', 'ip6_vti0', 'sit0', 'ip6tnl0', 'ip6gre0'}
assert {link['ifname'] for link in links if 'UP' in link['flags']} == {'lo'}, 'unexpected active interface'
assert all(link['ifname'] == 'lo' or (link['ifname'] in kernel_tunnels
           and link['operstate'] == 'DOWN' and link.get('link') is None) for link in links), 'unexpected external interface'
assert all(link['ifname'] == 'lo' or not link['addr_info'] for link in addresses), 'external address configured'
assert int(status['CapEff'].strip(), 16) == 0x3000, 'unexpected effective capabilities'
assert int(status['CapBnd'].strip(), 16) == 0x3000, 'unexpected bounding capabilities'
assert status['NoNewPrivs'].strip() == '1', 'privilege escalation is enabled'
assert all(c['returncode'] == 0 for c in environment['commands']), 'environment inspection failed'
routes = json.loads(environment['commands'][-2]['stdout'])
assert routes == [], 'unexpected external route'
mounts = {line.split()[4]: line.split()[5] for line in environment['mountinfo'].splitlines()}
assert 'ro' in mounts['/work'].split(','), 'source mount is not read-only'
assert 'rw' in mounts['/evidence'].split(','), 'evidence mount is not writable'
assert all(q['kind'] == 'noqueue' for q in json.loads(environment['commands'][-1]['stdout'])), 'pre-existing qdisc'
from experiments.phase2_recovery import SCENARIOS, configure_netem, finish_netem
transcript = []
try:
    configure_netem(SCENARIOS[3], 9000, 361, transcript)
    finish_netem(SCENARIOS[3], transcript)
    state = command(['tc', '-s', '-j', 'qdisc', 'show', 'dev', 'lo'])
    transcript.append(state)
    assert state['returncode'] == 0 and all(q['kind'] == 'noqueue' for q in json.loads(state['stdout']))
finally:
    save('seeded-loss-preflight.json', transcript)
args = json.loads(sys.argv[1])
result = subprocess.run(['python3', '-u', '-m', 'experiments.phase2_recovery', *args])
checks = [command(a) for a in [
    ['tc', '-s', '-j', 'qdisc', 'show', 'dev', 'lo'],
    ['tc', '-s', '-j', 'filter', 'show', 'dev', 'lo'],
    ['ip', '-j', 'link', 'show'], ['ip', '-j', 'route', 'show']]]
leftovers = []
for path in pathlib.Path('/proc').iterdir():
    if not path.name.isdigit(): continue
    try:
        argv = (path / 'cmdline').read_bytes().split(b'\0')
        if b'client.worker' in argv or (argv and argv[0].endswith(b'/dumpcap')):
            leftovers.append({'pid': int(path.name), 'argv': [a.decode(errors='replace') for a in argv if a]})
    except (FileNotFoundError, PermissionError, ProcessLookupError): pass
clean = (all(c['returncode'] == 0 for c in checks)
         and all(q['kind'] == 'noqueue' for q in json.loads(checks[0]['stdout']))
         and json.loads(checks[1]['stdout']) == [] and not leftovers)
save('environment-postflight.json', {'commands': checks, 'leftover_experiment_processes': leftovers,
     'network_namespace': os.readlink('/proc/self/ns/net'),
     'runner_returncode': result.returncode, 'cleanup_passed': clean})
sys.exit(result.returncode if clean else 3)
'''


def call(argv, **kwargs):
    return subprocess.run(argv, text=True, capture_output=True, **kwargs)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['pilot', 'campaign'])
    args = parser.parse_args()
    assert subprocess.check_output(['git', 'branch', '--show-current'], cwd=REPO, text=True).strip() == 'integration/phase2'
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    final_out = REPO / 'results/phase2' / ('netem-' + args.mode + '-' + stamp)
    out = pathlib.Path('/private/tmp') / ('fleetpulse-netem-evidence-' + args.mode + '-' + stamp)
    out.mkdir()
    name = 'fleetpulse-netem-' + args.mode + '-' + stamp.lower()
    image_info = json.loads(subprocess.check_output(['docker', 'image', 'inspect', IMAGE], text=True))
    assert image_info[0]['Os'] == 'linux' and image_info[0]['Architecture'] == 'amd64'
    for file in ['scheduler_config.json', 'Dockerfile.netem']:
        shutil.copyfile(PREPARED / file, out / file)
    staging = json.loads((MOUNT_SOURCE / 'source-staging.json').read_text())
    for rel, expected in staging['source_sha256'].items():
        assert hashlib.sha256((MOUNT_SOURCE / rel).read_bytes()).hexdigest() == expected
        assert hashlib.sha256((REPO / rel).read_bytes()).hexdigest() == expected
    shutil.copyfile(MOUNT_SOURCE / 'source-staging.json', out / 'source-staging.json')
    (out / 'docker-image.json').write_text(json.dumps(image_info, indent=2) + '\n')
    (out / 'repository.json').write_text(json.dumps({key: subprocess.check_output(['git', *command], cwd=REPO, text=True).strip()
        for key, command in [('branch', ['branch', '--show-current']), ('sha', ['rev-parse', 'HEAD']),
                              ('remote', ['remote', 'get-url', 'origin']), ('dirty_status', ['status', '--porcelain=v1'])]}, indent=2) + '\n')
    (out / 'container_bootstrap.py').write_text(BOOTSTRAP)
    shutil.copyfile(__file__, out / 'execution_driver.py')
    runner = ['--impairment-mode', 'netem', '--interface', 'lo', '--dumpcap', '/usr/bin/dumpcap',
              '--config', '/evidence/scheduler_config.json', '--workers', '4', '--tasks', '1000',
              '--seed', '361', '--runs', '1' if args.mode == 'pilot' else '5', '--out', '/evidence']
    if args.mode == 'pilot': runner += ['--scenario', 'scenario_C_egress_delay_150ms']
    create = ['docker', 'create', '--name', name, '--rm', '--init', '--pull=never', '--platform', 'linux/amd64', '--network', 'none',
              '--cap-drop', 'ALL', '--cap-add', 'NET_ADMIN', '--cap-add', 'NET_RAW',
              '--security-opt', 'no-new-privileges', '-e', 'FLEETPULSE_ISOLATED_NETEM=1',
              '-e', 'PYTHONDONTWRITEBYTECODE=1', '-e', 'FLEETPULSE_REPO_INFO_FILE=/evidence/repository.json',
              '--mount', 'type=bind,source=%s,target=/work,readonly' % MOUNT_SOURCE,
              '--mount', 'type=bind,source=%s,target=/evidence' % out,
              IMAGE, 'python3', '-u', '-c', BOOTSTRAP, json.dumps(runner)]
    (out / 'execution-command.json').write_text(json.dumps({'argv': create, 'runner_args': runner, 'container': name}, indent=2) + '\n')
    print('EVIDENCE_DIRECTORY=' + str(out), flush=True)
    print('FINAL_EVIDENCE_DIRECTORY=' + str(final_out), flush=True)
    print('CONTAINER=' + name, flush=True)
    created = False
    code = 1
    cleanup_actions = []
    try:
        subprocess.run(create, check=True, text=True, stdout=subprocess.PIPE, timeout=180)
        created = True
        inspection = json.loads(subprocess.check_output(['docker', 'inspect', name], text=True))
        (out / 'container-inspect-before-start.json').write_text(json.dumps(inspection, indent=2) + '\n')
        item = inspection[0]
        host = item['HostConfig']
        assert host['NetworkMode'] == 'none' and host['Privileged'] is False
        assert not host.get('PidMode') and not host.get('PortBindings')
        assert set(host['CapDrop']) == {'ALL'}
        assert {c.removeprefix('CAP_') for c in host['CapAdd']} == {'NET_ADMIN', 'NET_RAW'}
        assert any(s.startswith('no-new-privileges') for s in host['SecurityOpt'])
        mounts = {m['Destination']: m for m in item['Mounts']}
        assert set(mounts) == {'/work', '/evidence'}
        assert pathlib.Path(mounts['/work']['Source']).resolve() == MOUNT_SOURCE.resolve() and not mounts['/work']['RW']
        assert pathlib.Path(mounts['/evidence']['Source']).resolve() == out.resolve() and mounts['/evidence']['RW']
        print('DOCKER_CONFIGURATION_VERIFIED=true', flush=True)
        with (out / 'campaign.log').open('w') as log:
            proc = subprocess.Popen(['docker', 'start', '--attach', name], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            for line in proc.stdout:
                print(line, end='', flush=True)
                log.write(line)
                log.flush()
            code = proc.wait()
    finally:
        if True:
            state = call(['docker', 'inspect', name])
            if state.returncode == 0:
                running = json.loads(state.stdout)[0]['State']['Running']
                if running:
                    stop = call(['docker', 'stop', '--time', '10', name])
                    cleanup_actions.append({'argv': ['docker', 'stop', '--time', '10', name], 'returncode': stop.returncode, 'stdout': stop.stdout, 'stderr': stop.stderr})
                state = call(['docker', 'inspect', name])
                if state.returncode == 0 and not json.loads(state.stdout)[0]['State']['Running']:
                    remove = call(['docker', 'rm', name])
                    cleanup_actions.append({'argv': ['docker', 'rm', name], 'returncode': remove.returncode, 'stdout': remove.stdout, 'stderr': remove.stderr})
        final = call(['docker', 'inspect', name])
        removed = final.returncode != 0 and 'no such' in final.stderr.lower()
        (out / 'docker-cleanup.json').write_text(json.dumps({'container': name, 'removed': removed,
            'runner_returncode': code, 'cleanup_actions': cleanup_actions,
            'final_inspect_returncode': final.returncode, 'final_inspect_stderr': final.stderr}, indent=2) + '\n')
        print('DOCKER_CONTAINER_REMOVED=' + str(removed), flush=True)
        if not removed: code = 4
        shutil.copytree(out, final_out)
        copied = {str(p.relative_to(out)): hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in out.rglob('*') if p.is_file()}
        assert all(hashlib.sha256((final_out / rel).read_bytes()).hexdigest() == h for rel, h in copied.items())
        (final_out / 'evidence-copy-verification.json').write_text(json.dumps({
            'temporary_evidence': str(out), 'preserved_evidence': str(final_out),
            'copied_files_sha256': copied, 'byte_identical_copy': True}, indent=2) + '\n')
        print('EVIDENCE_PRESERVED=' + str(final_out), flush=True)
    sys.exit(code)


if __name__ == '__main__':
    main()
