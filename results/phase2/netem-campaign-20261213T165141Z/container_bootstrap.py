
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
