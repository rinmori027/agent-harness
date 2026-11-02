#!/usr/bin/env python3
"""Verify final exports/cost observations against already audited original evidence."""
import collections,csv,datetime as dt,hashlib,json,time
from decimal import Decimal
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]
OUT=Path(__file__).resolve().parent
BASE='docs/experiments/p3-formal-v0.1.0'
t0=time.monotonic()
evidence={};checks=[];issues=[]
def sha(p):
    q=ROOT/p
    value=hashlib.file_digest(q.open('rb'),'sha256').hexdigest()
    evidence[p]=value
    return value
def read(p):
    sha(p)
    return json.loads((ROOT/p).read_bytes())
def check(ok,label):
    checks.append({'check':label,'passed':bool(ok)})
    if not ok:issues.append(label)
def equal_files(a,b):check(sha(a)==sha(b),'byte-equal export '+a)

pre=read('runs/p3-acceptance-audit-v0.1.0/material-verification.json')
check(pre['issues']==[],'initial independent material verification passed')
for p,h in pre['evidence_sha256'].items():check(sha(p)==h,'initial material unchanged '+p)
summary=read(BASE+'/machine/summary.json')
for n in ['summary.json','results.csv','REPORT.md']:equal_files(BASE+'/machine/'+n,'runs/p3-report-final-v0.1.0-2026-11-02/'+n)
equal_files(BASE+'/reviews/combined-reviews.json','runs/p3-candidate-reviews-v0.1.0/combined-reviews.json')
for r in ['miniflux-remark42','shiori']:
    for f in (ROOT/BASE/'reviews'/r).rglob('*'):
        if f.is_file():equal_files(f.relative_to(ROOT).as_posix(),'runs/p3-candidate-reviews-v0.1.0/'+r+'/'+f.relative_to(ROOT/BASE/'reviews'/r).as_posix())
for k in ['confirmed_automatic_success','confirmed_wrong_release','delivered','released_truth_unknown','scheduled']:
    check(summary[k]==pre['metrics'][k],'final metric '+k)
check(summary['audit_errors']==1 and summary['candidate_reviews_complete'] is False,'preserve original machine chain limitation')
check(summary['truth_pass']==3 and summary['truth_fail']==2 and summary['truth_unknown']==4,'candidate truth 3/2/4')
rows=list(csv.DictReader((ROOT/BASE/'machine/results.csv').open()))
for a,b in zip(rows,summary['rows']):
    check(all(a[k]==str(b[k]) for k in ['slot','execution','delivered','automated_truth','truth','reviewed']),'CSV row '+b['slot'])
row7=next(r for r in summary['rows'] if r['slot']=='miniflux-03')
ref7=read('runs/p3-reference-v0.1.0-2026-11-02/miniflux-03/result.json')
check(row7['errors']==['current candidate differs from reference input'] and 'candidate_inventory_sha256' not in ref7 and ref7['reference_started'] is False,'seventh missing original hash remains unknown, not confirmed tamper')
check(next(r for r in summary['rows'] if r['slot']=='miniflux-02')['truth']=='unknown','Miniflux02 disputed shape remains unknown')
r6=next(r for r in summary['rows'] if r['slot']=='shiori-02')
check(r6['truth']=='pass' and not r6['delivered'] and r6['execution']=='failed','Shiori02 correct candidate not counted as delivery')
protocol=read('docs/experiments/p3-unseen-v0.1.0/protocol.json')
cost=read(BASE+'/onboarding-final.json')
mixed=read('runs/p3-candidate-reviews-v0.1.0/miniflux-remark42/cost-observations.json')
shiori=read('runs/p3-candidate-reviews-v0.1.0/shiori/reviews.json')
cost_totals=[]
for c,p in zip(cost['repositories'],protocol['repositories']):
    repo=c['id'];check(repo==p['id'],'cost fixed source '+repo)
    check(c['source']==p['source'] and c['preparation']==p['onboarding'],'exact frozen preparation observations '+repo)
    generation_ms=0;reference_ms=0;started=0;reference_started=0
    for row in c['generation']['rows']:
        slot=row['slot'];orig='runs/p3-formal-v0.1.0-2026-11-02/'+slot
        if row['generation_started']:
            started+=1
            f=read(orig+'/generation/finished.json')
            check(row['generation_finished']==f,'cost original generation '+slot)
            generation_ms+=f['wall_ms']
        else:check(row['not_started']==read(orig+'/not-started.json'),'cost original notstarted '+slot)
        r=read('runs/p3-reference-v0.1.0-2026-11-02/'+slot+'/result.json')
        check(all(row['reference'][k]==r.get(k) for k in ['classification','reference_started','truth','wall_ms']),'cost original reference '+slot)
        reference_ms+=r.get('wall_ms',0);reference_started+=bool(r['reference_started'])
    check(c['generation']['monotonic_wall_seconds_sum']==generation_ms/1000 and c['generation']['started_slots']==started and c['first_reference']['wall_seconds_sum']==reference_ms/1000 and c['first_reference']['started_slots']==reference_started,'per source sums '+repo)
    expected=shiori['review_observations'] if repo=='shiori' else mixed
    check(c['post_candidate_review']['observations']==expected,'actual review costs '+repo)
    check(c['post_candidate_review']['observed_active_wall_seconds_for_this_repository']==(171.754 if repo=='shiori' else None),'mixed review not falsely apportioned '+repo)
    check(c['no_total_effort_hours_claim'] and c['user_preparation_and_review_manual_operations']==0 and c['user_preparation_and_review_manual_seconds']==0,'cost manual scope and no invented total '+repo)
    a=c['runtime_admission'];admission=read(p['admission_result']['path'])
    check(a['observed_wall_seconds'] is None and 'unknown' in a['wall_status'] and a['profile_checks']==8 and a['supported'] is False,'unobserved admission wall not zero '+repo)
    check(a['evidence']==p['admission_result'] and a['checked_at']==admission['checked_at'] and sha(a['evidence']['path'])==a['evidence']['sha256'],'actual coordinator admission provenance '+repo)
    cost_totals.append({'repository':repo,'generation_monotonic_seconds':generation_ms/1000,'reference_seconds':reference_ms/1000,'started':started,'reference_started':reference_started})
for r in summary['rows']:
    if r['execution']=='not_started':continue
    p='runs/p3-report-final-v0.1.0-2026-11-02/'+r['slot']+'/current-resources/'
    resources=read(p+'stdout.log');finished=read(p+'finished.json')
    check(resources['stopped'] and all(c['state']=='absent' for c in resources['commands']) and finished['exit_code']==0,'postcleanup resource evidence '+r['slot'])
report_path='docs/experiments/2026-11-02-p3-final.md'
sha(report_path)
report=(ROOT/report_path).read_text()
for literal in ['audit_errors=1','candidate_reviews_complete=false','898.413456','2/9','2/5','0/3','没有达到九次实际生成','USD1.4590098']:
    check(literal in report,'report explicit disclosure '+literal)
index=read(BASE+'/artifacts.json')
index_scope={'pin_count':len(index['files']),'bytes':sum(f['bytes'] for f in index['files']),'scope':index['scope'],'exclusions':index['exclusions'],'complete_digest_check':'Deferred to main closeout after final review export/report/index refresh; not claimed complete here.'}
result={'reviewer':'/root/p3_acceptance_audit','status':'content_verification_complete','issues':issues,'checks':checks,'evidence_sha256':evidence,'metrics':pre['metrics'],'totals':pre['totals'],'cost_totals':cost_totals,'index_scope_only':index_scope,'git_closeout':'Final result commit/tag and index final hash check not yet claimed complete. Original pre-run freeze tag independently verified in initial phase.','human_operations':0,'human_seconds':0,'script_wall_seconds':time.monotonic()-t0,'finished_at':dt.datetime.now(dt.timezone.utc).isoformat()}
(OUT/'final-verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:result[k] for k in ['status','issues','cost_totals','index_scope_only','script_wall_seconds']},ensure_ascii=False,indent=2))
