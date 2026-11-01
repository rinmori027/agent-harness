#!/usr/bin/env python3
"""Independent read-only P3 accounting. Writes only beside this script.

Does not invoke model, harness, Docker, oracle, or candidate code. Parses message
metadata and hashes workspace bytes without interpreting implementation content.
An active slot is excluded from terminal accounting until both finish receipts exist.
"""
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
BATCH = ROOT / 'runs/p3-formal-v0.1.0-2026-11-02'
EXPECTED = 'bf9f75349ab75c3d21847c8568915b57857eb2bd295eec607237a61a28662736'
def now(): return dt.datetime.now(dt.timezone.utc).isoformat()
def sha(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def read(p): return json.loads(p.read_text())
def stamp(s): return dt.datetime.fromisoformat(s.replace('Z', '+00:00'))
def canon(x): return json.dumps(x, sort_keys=True, separators=(',', ':'))
def go_marshaled_sha(x):
    # Checkpoint names hash Go json.Marshal bytes, not pretty persisted bytes.
    compact = json.dumps(x, ensure_ascii=False, separators=(',', ':'))
    compact = compact.replace('<', '\\u003c').replace('>', '\\u003e').replace('&', '\\u0026').replace('\u2028', '\\u2028').replace('\u2029', '\\u2029')
    return hashlib.sha256(compact.encode()).hexdigest()
def inventory(entries):
    return {x['path']: {'kind': 'directory' if x.get('directory') else 'file',
            'mode': x['mode'], **({} if x.get('directory') else
            {'sha256': hashlib.sha256(base64.b64decode(x.get('data', ''))).hexdigest(),
             'bytes': len(base64.b64decode(x.get('data', '')))})} for x in entries}

def main():
    started, mono = now(), time.monotonic()
    evidence, issues, observations = {}, [], []
    def load(p):
        evidence[str(p.relative_to(ROOT))] = sha(p)
        return read(p)
    def check(ok, label):
        if not ok: issues.append(label)
        return bool(ok)
    protocol_path = ROOT/'docs/experiments/p3-unseen-v0.1.0/protocol.json'
    p = load(protocol_path)
    auth_path = ROOT/'runs/p3-authorization-2026-11-02.json'
    a, campaign = load(auth_path), load(BATCH/'campaign.json')
    tag = subprocess.check_output(['git', 'rev-parse', 'p3-freeze-v0.1.0^{commit}'], cwd=ROOT, text=True).strip()
    tagged_protocol = subprocess.check_output(['git','show','p3-freeze-v0.1.0:docs/experiments/p3-unseen-v0.1.0/protocol.json'],cwd=ROOT)
    check(hashlib.sha256(tagged_protocol).hexdigest()==EXPECTED,'tagged protocol raw SHA mismatch')
    check(sha(protocol_path) == EXPECTED, 'original protocol SHA mismatch')
    check(a['authorized'] is True and a['authorized_usd'] == '33' and a['model'] == p['model']['name'], 'authorization/model/allowance mismatch')
    check(a['protocol_sha256'] == EXPECTED and a['protocol_tag_commit'] == tag, 'authorization protocol/tag mismatch')
    check(campaign['authorization_sha256'] == sha(auth_path) and campaign['protocol_sha256'] == EXPECTED, 'campaign authorization/protocol mismatch')
    check(sha(BATCH/'authorization.json') == sha(auth_path), 'batch authorization copy mismatch')
    check(campaign['schedule'] == p['schedule'] and len(p['schedule']) == 9, 'fixed schedule mismatch')
    check(sha(ROOT/p['harness']['path']) == p['harness']['sha256'], 'frozen runtime binary mismatch')
    check(sha(ROOT/p['eval_host']['path']) == p['eval_host']['sha256'], 'frozen eval host binary mismatch')
    check(sha(ROOT/p['model_metadata_path']) == p['model_metadata_sha256'], 'frozen model metadata mismatch')
    terminal_batch = (BATCH/'execution-finished.json').exists()
    batch_finish = load(BATCH/'execution-finished.json') if terminal_batch else None
    rows, call_rows, identities, inode_owners = [], [], set(), {}
    sources = []
    for repo in p['repositories']:
        sources.append({'id': repo['id'], 'source': repo['source'], 'input_inventory_sha256': repo['material_inventory_sha256']})
        check(sha(ROOT/repo['source_archive']['path']) == repo['source_archive']['sha256'], repo['id']+': pinned source archive mismatch')
    for slot in p['schedule']:
        s = BATCH/slot
        row = {'slot': slot}
        if (s/'not-started.json').exists():
            receipt = load(s/'not-started.json')
            check(receipt['slot'] == slot and receipt['kind'] == 'campaign_stopped', slot+': invalid not-started receipt')
            check(not (s/'generation/started.json').exists() and not (s/'host').exists(), slot+': not-started receipt contradicts local execution artifacts')
            row.update({'observation':'not_started','not_started_receipt':receipt,
                        'model_calls':0,'tool_calls':0,'cost_status':'no local model-call ledger or generation artifacts observed; no invocation attributed to this slot',
                        'known_input_tokens_attributed':0,'known_output_tokens_attributed':0})
            rows.append(row)
            continue
        if not (s/'generation/finished.json').exists() or not (s/'resource-audit/finished.json').exists():
            row['observation'] = 'not terminal-accounted; generation/resource-audit finish pair absent'
            row['generation_started_receipt_present'] = (s/'generation/started.json').exists()
            rows.append(row)
            continue
        before = len(issues)
        finish, resource_finish = load(s/'generation/finished.json'), load(s/'resource-audit/finished.json')
        resource_log = s/'resource-audit/stdout.log'
        evidence[str(resource_log.relative_to(ROOT))] = sha(resource_log)
        resource = read(resource_log) if resource_log.read_text().strip() else {}
        resource_status = 'stopped_at_original_audit' if resource_finish['exit_code']==0 and resource.get('stopped') is True else 'unknown_at_original_audit'
        if resource_status != 'stopped_at_original_audit':
            observations.append(slot+': independent resource audit did not confirm stopped; retain all valid model accounting')
        evidence[str((s/'resource-audit/stderr.log').relative_to(ROOT))] = sha(s/'resource-audit/stderr.log')
        resource_files = {}
        for rf in sorted((s/'host/resources').rglob('*.json')):
            resource_files[str(rf.relative_to(s))] = sha(rf)
            evidence[str(rf.relative_to(ROOT))] = sha(rf)
        repo = next(x for x in p['repositories'] if x['id'] == slot.rsplit('-',1)[0])
        request, host = load(s/'request.json'), load(s/'host/host.json')
        session, head = load(s/'host/session/session.json'), load(s/'host/session/head.json')
        check(request['budget'] == {'max_calls':20,'max_tokens':3000000}, slot+': request budget mismatch')
        check(request['limits'] == {'max_model_calls':20,'max_tool_calls':60}, slot+': request limits mismatch')
        check(request['model'] == p['model'] and request['execution'] == p['execution'], slot+': request model/execution mismatch')
        check(request['protected_paths'] == repo['protected_paths'], slot+': protected path configuration mismatch')
        check([x['Content'] for x in request['initial']] == [p['system_prompt'],p['user_prompt']], slot+': initial prompt mismatch')
        check(host['binary_sha256'] == p['harness']['sha256'] and p['runtime_source_commit'] in host['source_version'], slot+': runtime binary/source mismatch')
        check(host['capabilities']['profile']['source_sha256'] == p['model_metadata_sha256'] and host['capabilities']['profile']['context_tokens'] == p['model_context_tokens'], slot+': runtime model metadata mismatch')
        check(session['budget_limits'] == request['budget'] and session['profile']==host['capabilities']['profile'], slot+': session budget/profile mismatch')
        for name in ['models.preflight.json','host/models.json']:
            evidence[str((s/name).relative_to(ROOT))] = sha(s/name)
            check(sha(s/name) == p['model_metadata_sha256'], slot+': '+name+' differs from frozen metadata')
        workspace = Path(request['workspace'])
        check(workspace.resolve() == (s/'inputs/workspace').resolve(), slot+': workspace root mismatch')
        check(session['workspace'] == str(workspace), slot+': session workspace mismatch')
        shared = []
        for file in workspace.rglob('*'):
            if file.is_file():
                st = file.stat(); identity = (st.st_dev,st.st_ino)
                if identity in inode_owners and inode_owners[identity] != slot: shared.append(str(file.relative_to(workspace)))
                inode_owners[identity] = slot
        check(not shared, slot+': candidate files share inode with another slot')
        checkpoints = []
        pointer, expected_sequence = head['sha256'], head['sequence']
        while pointer:
            path = s/'host/session/checkpoints'/f'{pointer}.json'
            cp = load(path)
            check(go_marshaled_sha(cp) == pointer, slot+': checkpoint Go compact JSON hash mismatch')
            check(cp['sequence'] == expected_sequence, slot+': checkpoint sequence mismatch')
            checkpoints.append(cp); pointer = cp['previous']; expected_sequence -= 1
        check(expected_sequence == 0, slot+': checkpoint chain incomplete')
        initial = inventory(checkpoints[-1]['workspace'])
        expected_initial = {k.removeprefix('workspace/'):v for k,v in repo['input_files'].items() if k.startswith('workspace/')}
        initial.pop('.', None)
        check(initial == expected_initial, slot+': initial workspace differs from frozen input inventory')
        generations = sorted((s/'host/session/generations').glob('*'))
        check(len(generations) == 1, slot+': generation count differs from one')
        gen = generations[0]
        ledger, result = load(gen/'budget/budget.json'), load(gen/'result.json')
        activation = load(gen/'activation.json')
        check(activation['resolution'] == 'initial' and activation['checkpoint_sha256'] == '', slot+': noninitial/resumed activation')
        check(ledger == result['budget'] == checkpoints[0]['budget'], slot+': terminal budget copies disagree')
        check(result['checkpoint_sha256'] == head['sha256'], slot+': terminal result/head mismatch')
        check(result['result'] == checkpoints[0]['continuation']['Result'], slot+': terminal continuation/result mismatch')
        traces = [json.loads(x) for x in (gen/'trace.jsonl').read_text().splitlines()]
        evidence[str((gen/'trace.jsonl').relative_to(ROOT))] = sha(gen/'trace.jsonl')
        trace_counts = collections.Counter((x['kind'],x['phase']) for x in traces)
        calls, known, reserved, unknown, ins, outs = ledger['calls'], 0, 0, 0, 0, 0
        check(ledger['profile']==session['profile'] and ledger['limits']==request['budget'],slot+': ledger profile/limit mismatch')
        settled_calls = []
        for call in calls:
            identity = (ledger['campaign_id'],call['run_id'],call['id'])
            check(identity not in identities, slot+': duplicate campaign/run/call identity')
            identities.add(identity)
            check(call['reserved_tokens'] == 1050624, slot+': per-admission reservation mismatch')
            if call['state'] == 'settled':
                usage = call['usage']; settled_calls.append(call)
                check(usage['InputTokens']+usage['OutputTokens'] == usage['TotalTokens'], slot+': raw token arithmetic mismatch')
                check(usage['CacheHitTokens']+usage['CacheMissTokens'] == usage['InputTokens'], slot+': raw cache token arithmetic mismatch')
                known += usage['TotalTokens']; ins += usage['InputTokens']; outs += usage['OutputTokens']
            elif call['state'] == 'reserved': reserved += call['reserved_tokens']
            elif call['state'] == 'unknown': unknown += call['reserved_tokens']
            else: issues.append(slot+': unrecognized call state '+call['state'])
            call_rows.append({'slot':slot,'campaign_id':identity[0], **call})
        totals = {'calls':len(calls),'known_tokens':known,'reserved_tokens':reserved,'unknown_tokens':unknown}
        check(totals == ledger['totals'], slot+': ledger totals mismatch')
        check(len(calls) <= 20 and known+reserved+unknown <= 3000000, slot+': terminal budget over limit')
        for cp in checkpoints:
            t = cp['budget']['totals']
            check(t['calls'] <= 20 and t['known_tokens']+t['reserved_tokens']+t['unknown_tokens'] <= 3000000, slot+': historical budget over limit')
        rr = result['result']; messages = rr['Messages']
        message_roles = dict(collections.Counter(x['Role'] for x in messages))
        tool_requested = sum(len(x.get('ToolCalls') or []) for x in messages)
        check(rr['ModelCalls'] == len(calls) == trace_counts['llm_call','begin'], slot+': model count disagreement')
        check(rr['ToolCalls'] == message_roles.get('tool',0) == trace_counts['tool_call','begin'] == tool_requested, slot+': tool count disagreement')
        check(rr['ToolCalls'] <= 60, slot+': tool budget exceeded')
        if rr['Reason']=='completed':
            check(messages[-1]['Role']=='assistant' and not messages[-1].get('ToolCalls') and bool(messages[-1].get('Content','').strip()),slot+': completed terminal message shape invalid')
        check(rr['Usage'] == [x.get('usage') for x in calls], slot+': result raw usage disagrees with ledger (unknown usage must remain null)')
        trace_usage = [x['data']['Reply']['Usage'] for x in traces if x['kind']=='llm_call' and x['phase']=='end' and x['data'].get('Reply')]
        check(trace_usage == rr['Usage'], slot+': trace raw usage disagreement')
        start = load(s/'generation/started.json')
        generation_utc_seconds = (stamp(finish['finished_at'])-stamp(start['started_at'])).total_seconds()
        generation_delta = generation_utc_seconds-finish['wall_ms']/1000
        resource_start = load(s/'resource-audit/started.json')
        resource_utc_seconds = (stamp(resource_finish['finished_at'])-stamp(resource_start['started_at'])).total_seconds()
        if abs(generation_delta)>1:
            observations.append(slot+': UTC generation elapsed differs materially from recorded monotonic wall_ms; cause not inferred')
        check(0 < (stamp(request['deadline'])-stamp(start['started_at'])).total_seconds() <= 360, slot+': deadline is not within fixed 360-second slot window at generation start')
        reserve_ends = [x['data']['Call'] for x in traces if x['kind']=='budget_reserve' and x['phase']=='end' and x['data'].get('Call')]
        settle_ends = [x['data']['Call'] for x in traces if x['kind']=='budget_settle' and x['phase']=='end' and x['data'].get('Call')]
        check(len(reserve_ends)==len(calls),slot+': reservation receipt count mismatch')
        check(settle_ends==calls,slot+': settled/unknown trace receipts disagree with ledger')
        for call,reserve in zip(calls,reserve_ends):
            check(all(call[k]==reserve[k] for k in ['id','run_id','target_id','input_sha256','reserved_tokens','created_at']),slot+': original reservation identity/input receipt mismatch')
        row.update({'observation':'terminal-accounted','generation_finish':finish,'resource_finish':resource_finish,
                    'resource_status':resource_status,'resource_original_output':resource,'resource_original_evidence_files':resource_files,
                    'resource_stopped_at_original_audit_only':resource.get('stopped'), 'budget':totals,
                    'input_tokens':ins,'output_tokens':outs, 'peak_known_usd':str((Decimal(ins)*Decimal('.30')+Decimal(outs)*Decimal('1.20'))/Decimal(1000000)),
                    'unknown_peak_upper_usd':str(Decimal(unknown)*Decimal('1.20')/Decimal(1000000)),
                    'reserved_peak_upper_usd':str(Decimal(reserved)*Decimal('1.20')/Decimal(1000000)),
                    'reason':rr['Reason'],'error':result.get('error'),'message_roles':message_roles,'message_count':len(messages),
                    'tool_calls':rr['ToolCalls'],'model_calls':rr['ModelCalls'],'final_message_role':messages[-1]['Role'] if messages else None,
                    'final_message_has_tool_calls':bool(messages[-1].get('ToolCalls')) if messages else None,
                    'checkpoint_count':len(checkpoints),'ledger_campaign':ledger['campaign_id'],
                    'generation_started_at':start['started_at'],'generation_finished_at':finish['finished_at'],
                    'generation_wall_seconds':finish['wall_ms']/1000,'deadline':request['deadline'],
                    'generation_utc_elapsed_seconds':generation_utc_seconds,'generation_utc_minus_monotonic_seconds':round(generation_delta,6),
                    'generation_finish_minus_deadline_utc_seconds':(stamp(finish['finished_at'])-stamp(request['deadline'])).total_seconds(),
                    'resource_utc_elapsed_seconds':resource_utc_seconds,'resource_wall_seconds':resource_finish['wall_ms']/1000,
                    'candidate_root':str(workspace),'candidate_shared_inodes':shared,
                    'initial_workspace_sha256_host_record':host['initial_workspace_sha256'],
                    'slot_issues':issues[before:]})
        rows.append(row)
    done = [r for r in rows if r['observation']=='terminal-accounted']
    summed = {k:sum(r['budget'][k] for r in done) for k in ['calls','known_tokens','reserved_tokens','unknown_tokens']}
    check(summed['calls'] <= 180 and sum(summed[k] for k in ['known_tokens','reserved_tokens','unknown_tokens']) <= 27000000, 'aggregate observed budget exceeds cap')
    not_started = [r for r in rows if r['observation']=='not_started']
    if terminal_batch: check(len(done)+len(not_started)==9, 'batch terminal but not all nine slots accounted as started or not-started')
    totals = {**summed,'input_tokens':sum(r['input_tokens'] for r in done),'output_tokens':sum(r['output_tokens'] for r in done),
              'peak_known_usd':str(sum((Decimal(r['peak_known_usd']) for r in done),Decimal(0))),
              'unknown_peak_upper_usd':str(sum((Decimal(r['unknown_peak_upper_usd']) for r in done),Decimal(0))),
              'reserved_peak_upper_usd':str(sum((Decimal(r['reserved_peak_upper_usd']) for r in done),Decimal(0))),
              'generation_wall_seconds_sum':round(sum(r['generation_wall_seconds'] for r in done),6),
              'generation_utc_elapsed_seconds_sum':round(sum(r['generation_utc_elapsed_seconds'] for r in done),6),
              'generation_utc_minus_monotonic_seconds_sum':round(sum(r['generation_utc_minus_monotonic_seconds'] for r in done),6),
              'resource_audit_wall_seconds_sum':round(sum(r['resource_wall_seconds'] for r in done),6),
              'generation_span_seconds':(max(stamp(r['generation_finished_at']) for r in done)-min(stamp(r['generation_started_at']) for r in done)).total_seconds() if done else None}
    totals['peak_known_plus_unknown_occupied_upper_usd'] = str(Decimal(totals['peak_known_usd'])+Decimal(totals['unknown_peak_upper_usd']))
    totals['batch_utc_span_seconds'] = (stamp(batch_finish['finished_at'])-stamp(campaign['started_at'])).total_seconds() if batch_finish else None
    record = {'version':1,'auditor_identity':'/root/p3_formal_accounting','started_at':started,'finished_at':now(),
              'script_execution_wall_seconds':round(time.monotonic()-mono,6),'human_operations':0,'human_seconds':0,
              'batch_terminal_receipt_present':terminal_batch,'batch_terminal_receipt':batch_finish,
              'status':'final_accounting' if terminal_batch else 'partial_terminal_slots_only',
              'fixed_denominator':9,'terminal_accounted_slots':len(done),'protocol_sha256':sha(protocol_path),
              'script_sha256':sha(Path(__file__)),
              'not_started_slots':len(not_started),'recorded_terminal_reasons':dict(collections.Counter(r['reason'] for r in done)),
              'authorization_sha256':sha(auth_path),'tag_commit':tag,'sources':sources,
              'frozen_peak_budget_upper_usd':'32.4','authorized_usd':'33',
              'formula':'known=input_tokens*0.30/1e6+output_tokens*1.20/1e6; unknown/reserved upper=occupied_tokens*1.20/1e6; total budget upper=27e6*1.20/1e6',
              'pricing_basis':'frozen protocol peak uncached input/output; no cache/offpeak discount; estimate, not provider invoice; host and collaborator costs excluded',
              'resource_scope':'Original completed resource-audit evidence supports stopped only at that audit time; current live resource verification belongs to primary frozen report.',
              'observations':observations,'totals':totals,'slots':rows,'issues':issues,'evidence_sha256':evidence}
    outfile = OUT/('accounting-final.json' if terminal_batch else 'accounting-partial.json')
    outfile.write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
    (OUT/('calls-final.json' if terminal_batch else 'calls-partial.json')).write_text(json.dumps(call_rows,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'output':str(outfile),'status':record['status'],'terminal_accounted_slots':len(done),'issues':issues,'totals':totals},ensure_ascii=False,indent=2))

if __name__ == '__main__': main()
