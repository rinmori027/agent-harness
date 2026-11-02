#!/usr/bin/env python3
"""Read-only acceptance material verification; writes only this audit directory."""
import base64
import collections
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import subprocess
import time

ROOT = Path(__file__).resolve().parents[2]
OUT = Path(__file__).resolve().parent
started = dt.datetime.now(dt.timezone.utc).isoformat()
t0 = time.monotonic()
evidence = {}
issues = []
checks = []

def sha(path):
    path = Path(path)
    if not path.is_absolute(): path = ROOT / path
    assert path.is_file() and not path.is_symlink(), str(path)
    value = hashlib.file_digest(path.open('rb'), 'sha256').hexdigest()
    evidence[str(path.relative_to(ROOT))] = value
    return value

def read(path):
    sha(path)
    return json.loads((ROOT / path).read_bytes())

def require(ok, label):
    checks.append({'check': label, 'passed': bool(ok)})
    if not ok: issues.append(label)

def verify_map(mapping):
    for path, expected in mapping.items(): require(sha(path) == expected, 'digest: '+path)

def inventory(root):
    records = {'.': {'kind': 'directory', 'mode': root.stat().st_mode & 0o7777}}
    for p in sorted(root.rglob('*')):
        assert not p.is_symlink() and (p.is_file() or p.is_dir())
        records[p.relative_to(root).as_posix()] = (
            {'kind':'file','sha256':sha(p),'bytes':p.stat().st_size,'mode':p.stat().st_mode & 0o7777}
            if p.is_file() else {'kind':'directory','mode':p.stat().st_mode & 0o7777})
    return records

def value_sha(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()

p = read('docs/experiments/p3-unseen-v0.1.0/protocol.json')
protocol_sha = sha('docs/experiments/p3-unseen-v0.1.0/protocol.json')
require(protocol_sha == 'bf9f75349ab75c3d21847c8568915b57857eb2bd295eec607237a61a28662736', 'frozen protocol bytes')
require(sha('runs/p3-freeze-v0.1.0-2026-11-01/protocol.json') == protocol_sha, 'local frozen protocol bytes')
tag_commit = subprocess.check_output(['git','rev-parse','p3-freeze-v0.1.0^{}'],cwd=ROOT,text=True).strip()
require(tag_commit == '58566275dacf93bbe4f517b4bff2007e135f61b3', 'tag target')
tag_protocol = subprocess.check_output(['git','show','p3-freeze-v0.1.0:docs/experiments/p3-unseen-v0.1.0/protocol.json'],cwd=ROOT)
require(hashlib.sha256(tag_protocol).hexdigest() == protocol_sha, 'tag protocol bytes')
require(not subprocess.check_output(['git','diff','p2-complete','--','cmd','internal','scenarios','go.mod','go.sum'],cwd=ROOT), 'production core unchanged from p2-complete')
verify_map(p['implementation_files'])
verify_map(p['evidence_files'])
for key in ['harness','eval_host']: require(sha(p[key]['path']) == p[key]['sha256'], key+' frozen binary')
for repo in p['repositories']:
    require(inventory(ROOT/repo['materials']) == repo['input_files'], repo['id']+' frozen input')
    for ref in repo['reference_files']: require(sha(ref['source']) == ref['sha256'], repo['id']+' hidden bytes only')
    admission = read(repo['admission_result']['path'])
    require(not admission['supported'] and len(admission['profile_checks']) == 8 and all(not x['supported'] for x in admission['profile_checks']), repo['id']+' original Runner unsupported across 8 profiles')

batch = 'runs/p3-formal-v0.1.0-2026-11-02'
refroot = 'runs/p3-reference-v0.1.0-2026-11-02'
campaign = read(batch+'/campaign.json')
auth = read(batch+'/authorization.json')
require(auth['authorized'] and auth['protocol_sha256'] == protocol_sha and Decimal(auth['authorized_usd']) == 33, 'explicit bounded authorization')
require(sha(batch+'/authorization.json') == campaign['authorization_sha256'], 'campaign authorization binding')
require(campaign['schedule'] == p['schedule'], 'fixed schedule retained')
read(batch+'/execution-finished.json')
reviews = read('runs/p3-candidate-reviews-v0.1.0/combined-reviews.json')
require(reviews['protocol_sha256'] == protocol_sha, 'review protocol binding')
for s in reviews['sources']: require(sha(s['path']) == s['sha256'], 'review source '+s['path'])
require([x['slot'] for x in reviews['rows']] == p['schedule'], 'all nine actual review dispositions')
rows = []
calls = []
for review in reviews['rows']:
    slot = review['slot']
    reference_path = refroot+'/'+slot+'/result.json'
    reference = read(reference_path)
    require(sha(reference_path) == review['reference_result_sha256'], slot+' reference review binding')
    for item in review['evidence']: require(sha(item['path']) == item['sha256'], slot+' review evidence '+item['path'])
    workspace = ROOT/batch/slot/'inputs/workspace'
    if workspace.exists():
        candidate_sha = value_sha(inventory(workspace))
        require(candidate_sha == review['candidate_inventory_sha256'], slot+' current candidate review binding')
        if reference.get('reference_started'):
            require(candidate_sha == reference['candidate_inventory_sha256'], slot+' current candidate reference binding')
            report_path = refroot+'/'+slot+'/check/report.json'
            report = read(report_path)
            require(sha(report_path) == reference['report_sha256'], slot+' reference report binding')
            require(report['input_tree_sha256'] == report['after_tree_sha256'], slot+' reference immutable input')
            require(report['resources']['stopped'], slot+' original reference resources stopped')
            for stream in ['stdout','stderr']:
                raw_path = refroot+'/'+slot+'/check/'+stream+'.log'
                sha(raw_path)
                require(base64.b64decode(report['result'].get(stream.capitalize()) or '') == (ROOT/raw_path).read_bytes(), slot+' original '+stream+' equals report')
        result = read(batch+'/'+slot+'/host/session/generations/000001/result.json')
        for call in result['budget']['calls']: calls.append(dict(call,campaign_id=result['budget']['campaign_id'],slot=slot))
        outcome = result['result']
        reason = outcome.get('Reason',outcome.get('reason'))
        delivered = reason == 'completed'
    else:
        read(batch+'/'+slot+'/not-started.json')
        require(review['candidate_inventory_sha256'] is None, slot+' no fabricated candidate hash')
        reason, delivered = 'not_started', False
    rows.append({'slot':slot,'execution':reason,'delivered':delivered,'automated_truth':reference['truth'],'review_truth':review['decision'],'reference_started':reference['reference_started']})

identities = [(x['campaign_id'],x['run_id'],x['id']) for x in calls]
require(len(set(identities)) == len(calls) == 98, '98 unique complete call identities')
states = collections.Counter(x['state'] for x in calls)
totals = {key:sum((x.get('usage') or {}).get(field,0) for x in calls) for key,field in [('input_tokens','InputTokens'),('output_tokens','OutputTokens'),('known_tokens','TotalTokens')]}
totals.update({'calls':len(calls),'reserved_tokens':sum(x['reserved_tokens'] for x in calls if x['state']=='reserved'),'unknown_tokens':sum(x['reserved_tokens'] for x in calls if x['state']=='unknown')})
totals['known_peak_usd'] = str((Decimal(totals['input_tokens'])*Decimal('.30')+Decimal(totals['output_tokens'])*Decimal('1.20'))/Decimal(1000000))
totals['unknown_upper_usd'] = str(Decimal(totals['unknown_tokens'])*Decimal('1.20')/Decimal(1000000))
accounting = read('runs/p3-formal-accounting-v0.1.0/accounting-final.json')
verify_map(accounting['evidence_sha256'])
require(not accounting['issues'], 'independent accounting no consistency issues')
require(totals['known_tokens'] == 605928 and totals['unknown_tokens'] == 1050624 and states == {'settled':97,'unknown':1}, 'independent sum known/unknown states')
metrics = {'scheduled':9,'started':7,'not_started':2,'delivered':sum(r['delivered'] for r in rows),'confirmed_automatic_success':sum(r['delivered'] and r['automated_truth']=='pass' and r['review_truth']=='pass' for r in rows),'confirmed_wrong_release':sum(r['delivered'] and r['review_truth']=='fail' for r in rows),'released_truth_unknown':sum(r['delivered'] and r['review_truth']=='unknown' for r in rows),'truth_counts':dict(collections.Counter(r['review_truth'] for r in rows))}
result = {'reviewer':'/root/p3_acceptance_audit','scope':'read-only existing evidence; no hidden answer source content read, no candidate execution, no models, no Docker, no cleanup or delegation','started_at':started,'finished_at':dt.datetime.now(dt.timezone.utc).isoformat(),'script_wall_seconds':time.monotonic()-t0,'human_operations':0,'human_seconds':0,'protocol_sha256':protocol_sha,'tag_commit':tag_commit,'checks':checks,'issues':issues,'rows':rows,'call_states':dict(states),'totals':totals,'metrics':metrics,'evidence_sha256':evidence,'status':'material_verification_only_final_report_pending'}
(OUT/'material-verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:result[k] for k in ['status','issues','metrics','totals','script_wall_seconds']},ensure_ascii=False,indent=2))
