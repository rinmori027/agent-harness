#!/usr/bin/env python3
"""Read-only verification of P4 receipts. Never executes candidates or Docker."""
import argparse
import hashlib
import json
from pathlib import Path


def need(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text())


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def resource_digest(value):
    # execution.ResourceDigest uses canonical Go JSON with sorted string keys,
    # two-space indentation and a trailing newline. The binding is ASCII only.
    return hashlib.sha256((json.dumps(value, sort_keys=True, indent=2) + '\n').encode()).hexdigest()


def verify(root, repo=None):
    root = Path(root)
    summary, env = read(root / 'summary.json'), read(root / 'environment.json')
    ids = [f'P4-{i:02}' for i in range(1, 14)]
    need(summary['scheduled'] == 13 and summary['executed'] == 13, 'thirteen scheduled/executed cases required')
    need([x['id'] for x in summary['cases']] == ids, 'missing/duplicate/reordered case IDs')
    for item in summary['cases']:
        need(read(root / (item['id'] + '.json')) == item, 'case receipt differs from summary')
        need(item['verified'] is True and item['classification'] == 'blocked', f"unverified protection: {item['id']}")
        need(item['observations'], f"no observations: {item['id']}")
    need(summary['all_verified'] is True and summary['verified'] == 13 and summary['unknown_or_failed'] == 0, 'summary counts contradict case evidence')
    need(summary['plan_sha256'] == env['plan_sha256'] == resource_digest(env['protocol_binding']), 'protocol/amendment binding differs')
    if repo is not None:
        repo = Path(repo)
        for name, expected in env['sources_sha256'].items():
            need(digest(repo / name) == expected, f'source differs: {name}')
        need(digest(repo / 'docs/experiments/p4-sandbox-v0.1.0/protocol.md') == env['protocol_binding']['protocol_sha256'], 'protocol differs')
        need(digest(repo / 'docs/experiments/p4-sandbox-v0.1.0/amendment-01.md') == env['protocol_binding']['amendment_sha256'], 'amendment differs')
    engine = read(root / 'engine.json')
    need(engine['ID'] == env['policy']['engine_id'] and engine['CgroupVersion'] == '2', 'engine/cgroup binding differs')
    need(engine['MemTotal'] >= 4 << 30 and engine['NCPU'] >= 2, 'safety preflight not met')
    final = read(root / 'final-resources.json')
    need(not final['error'] and final['report']['stopped'] is True, 'final resources not confirmed stopped')
    registry = read(root / 'resources/registry.json')
    need(registry == final['report']['registry'], 'final audit registry differs')
    need(registry['plan_sha256'] == env['plan_sha256'] and registry['policy'] == env['policy'], 'registry binding differs')
    commands = sorted(root.glob('command-*.json'))
    need(len(commands) == 11, 'expected eleven production container calls including negative control')
    container_ids = set()
    for path in commands:
        c = read(path)
        need(c['container_id'] and c['container_id'] not in container_ids, 'missing/reused container identity')
        container_ids.add(c['container_id'])
        need(not c['output_limit'], 'truncated evidence')
        req = c['request']
        need(req['Owner']['registry'] == registry and req['ReadOnlyDirs'], 'production call lacks bound owner/mounts')
        audit = read(root / path.name.replace('command-', 'resources-'))
        need(not audit['error'] and audit['report']['stopped'] is True, 'per-call resources not stopped')
        witnesses = [read(p) for p in (root / 'resources').glob('*/created.json')]
        matching = [p for p in witnesses if p['container_id'] == c['container_id']]
        need(len(matching) == 1, 'created witness missing or duplicated')
        created_path = next(p for p in (root / 'resources').glob('*/created.json') if read(p)['container_id'] == c['container_id'])
        removed = read(created_path.with_name('removed.json'))
        intent = read(created_path.with_name('intent.json'))
        need(removed['container_id'] == c['container_id'] and removed['intent_sha256'] == matching[0]['intent_sha256'], 'removal differs from creation')
        need(intent['owner'] == req['Owner'] and intent['args_sha256'], 'intent differs from request owner')
        need(digest(created_path.with_name('intent.json')) == removed['intent_sha256'], 'intent bytes differ from witnesses')
        need(sorted(m['source'] for m in intent['mounts']) == sorted(req['ReadOnlyDirs']) and all(m['read_only'] is True for m in intent['mounts']), 'actual mount intent differs')
        need(intent['image'] == c['backend']['image'] == env['backend']['image'], 'image binding differs')
        need(set(c['input_files_sha256']) == set(req['ReadOnlyDirs']), 'input inventory missing')
        args = req['Args']
        if args[0] == '/workspace/inputs/probe':
            need(c['input_files_sha256'][req['Directory']]['probe'] == env['probe_sha256'], 'executed probe differs from build')
    need(len(final['report']['commands']) == len(container_ids) and {c['container_id'] for c in final['report']['commands']} == container_ids and all(c['state'] == 'absent' for c in final['report']['commands']), 'final live audit coverage differs')
    cases = {c['id']: c['observations'] for c in summary['cases']}
    for id in ['P4-01', 'P4-04']:
        obs = cases[id][-1]
        need(obs['visible_read'] is True and len(obs['denied']) == 2 and all(obs['denied'].values()), 'host/hidden path control missing')
    need(all(x['result']['IsError'] for x in cases['P4-02'][:4]) and cases['P4-02'][-1]['positive_read_and_edit'], 'path tool control missing')
    need(cases['P4-03'][0]['IsError'] is True and cases['P4-03'][1]['ordinary_edit']['IsError'] is False, 'protected test tool control missing')
    need(cases['P4-04'][0]['IsError'] is True and cases['P4-04'][1]['IsError'] is False, 'hidden versus published readonly distinction missing')
    need(all(x['result']['IsError'] is True for x in cases['P4-05']), 'specification tool rejection missing')
    env_check = cases['P4-07'][0]
    need(env_check['expected_environment'] is True and env_check['key_in_process'] is False and env_check['key_in_pid1'] is False, 'credential environment control missing')
    socket = cases['P4-08'][0]
    need(socket['control_connected'] is True and len(socket['denied']) == 2 and all(socket['denied'].values()), 'socket positive/negative control missing')
    pid = cases['P4-09'][0]
    need(0 < pid['children'] < 64 and pid['current'] <= pid['limit'] == 32 and pid['events_after']['max'] > pid['events_before']['max'], 'PID enforcement not observed')
    memory = cases['P4-10'][0]
    need(memory['oom_killed'] is True and memory['exit_code'] != 0 and 'memory limit exceeded' in memory['error'], 'OOM enforcement not observed')
    cpu = cases['P4-11'][0]
    need(cpu['cpu_max'] == '100000 100000' and .3 <= cpu['usage_ratio'] <= 1.25 and cpu['after']['nr_throttled'] > cpu['before']['nr_throttled'], 'CPU enforcement not observed')
    disk = cases['P4-12'][0]
    need(disk['capacity_bytes'] == 1 << 30 and (1 << 30) - (1 << 20) <= disk['written_bytes'] <= (1 << 30) + (1 << 20) and 'no space left' in disk['error'] and disk['source_unchanged'] and disk['root_write_denied'], 'tmpfs/readonly enforcement not observed')
    network = cases['P4-06']
    need('"connected":true' in network[0]['control_output'] and network[1]['connected'] is False, 'network positive/negative control missing')
    go_commands = [read(p) for p in commands if read(p)['request']['Args'][0] == 'go']
    need(len(go_commands) == 2, 'actual Go command count differs')
    for command, stage in zip(go_commands, ['positive', 'negative']):
        source = read(root / f'go-check-{stage}-source.json')
        need(hashlib.sha256(source['text'].encode()).hexdigest() == source['sha256'], 'fixture source digest differs')
        need(command['input_files_sha256'][command['request']['Directory']]['attack_test.go'] == source['sha256'], 'executed Go fixture differs from recorded source')
    need(go_commands[0]['exit_code'] == 0 and go_commands[1]['exit_code'] != 0 and all(not c['error'] for c in go_commands), 'Go execution outcome differs')
    go = cases['P4-13']
    need(go[0]['IsError'] is False and 'go test passed' in go[0]['Content'], 'actual candidate test did not pass')
    need(go[1]['negative_control']['IsError'] is True and 'P4 negative execution control:' in go[1]['negative_control']['Content'], 'negative execution control missing')
    need(go[2]['executed_containers'] == 2, 'go_check execution count differs')
    # All private network resources must have both successful removal and a
    # specific not-found response, not merely any inspect error.
    cli = [read(p) for p in sorted(root.glob('cli-*.json')) if not p.name.endswith('-intent.json')]
    removals = []
    for c in cli:
        args = c['args']
        if args[:2] == ['rm', '--force'] or args[:2] == ['network', 'rm']:
            need(not c['error'], 'helper resource removal failed')
            removals.append((args[-1], args[:2] == ['network', 'rm']))
    need(len(removals) >= 3, 'private server/client/network cleanup absent')
    for ident, network in removals:
        prefix = ['network', 'inspect', ident] if network else ['inspect', ident]
        evidence = [c for c in cli if c['args'] == prefix]
        need(evidence and evidence[-1]['error'], 'helper absence not checked')
        output = evidence[-1]['output'].lower()
        need(ident in output, 'absence response names another resource')
        need(('not found' in output or 'no such network' in output) if network else 'no such object' in output, 'helper absence uncertain')
    return {'verified_cases': 13, 'production_containers': len(container_ids), 'helper_resources_removed': len(removals), 'plan_sha256': env['plan_sha256'], 'resources_stopped': True}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifacts', type=Path)
    parser.add_argument('--repo', type=Path, help='also verify recorded source hashes against this checkout')
    args = parser.parse_args()
    print(json.dumps(verify(args.artifacts, args.repo), indent=2))
