from pathlib import Path
from urllib.parse import unquote
import hashlib,json,re,subprocess
root=Path.cwd();bundle=Path('docs/experiments/postp3-reliability-v0.1.0');issues=[]
def check(ok,msg):
 if not ok:issues.append(msg)
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def git(*args):return subprocess.check_output(['git',*args])
index=json.loads((bundle/'artifacts.json').read_text())
for v in index['files']:
 p=Path(v['path']);check(p.is_file() and not p.is_symlink(),'missing '+str(p))
 if p.is_file():check(p.stat().st_size==v['bytes'] and sha(p)==v['sha256'],'hash '+str(p))
check(len(index['files'])==len({v['path'] for v in index['files']}),'duplicate index path')
for item in json.loads((bundle/'review-exports.json').read_text()):
 check(Path(item['original']).read_bytes()==Path(item['export']).read_bytes(),'review export '+item['export'])
p3=json.loads(Path('docs/experiments/p3-formal-v0.1.0/artifacts.json').read_text())
for v in p3['files']:
 p=Path(v['path']);check(p.is_file() and p.stat().st_size==v['bytes'] and sha(p)==v['sha256'],'historical P3 '+str(p))
for tag,commit in [('p3-complete','85df22288e4f813c678529fb78b6d8e26b829beb'),('p3-freeze-v0.1.0','58566275dacf93bbe4f517b4bff2007e135f61b3')]:
 check(git('rev-parse',tag+'^{}').decode().strip()==commit,'original tag '+tag)
check(not git('diff','p3-complete','--','docs/experiments/p3-formal-v0.1.0','docs/experiments/p3-unseen-v0.1.0','docs/experiments/2026-11-02-p3-final.md'),'historical tracked P3 changes')
check(not git('diff','p3-complete','--','scenarios'),'migration rules expanded')
expected=['runtime-race.log','execution-final-race.log','agent-final-race.log','deepseek-final-race.log','docker-eof-end-to-end.log','eval-host-tests.log']
for name in expected:
 s=(bundle/'runtime'/name).read_text();check('ok  ' in s and not re.search(r'(^FAIL|DATA RACE|--- FAIL)',s,re.M),'failed final '+name)
for name in ['python-final-all.log','reference-report-docker-e2e-final.log']:
 s=(bundle/'runtime'/name).read_text();check(re.search(r'^OK(?: \(skipped=1\))?$',s,re.M) is not None,'failed final '+name)
links=0
for p in [Path('docs/README.md'),Path('docs/command.md'),Path('internal/stepresume/README.md'),Path('scripts/p3-eval/README.md'),Path('docs/worklog/2026-11-02-postp3-reliability.md'),Path('docs/experiments/2026-11-02-postp3-reliability.md'),bundle/'README.md']:
 for target in re.findall(r'\]\(([^)]+)\)',p.read_text()):
  if re.match(r'^[a-zA-Z][a-zA-Z0-9+.-]*:',target) or target.startswith('#'):continue
  check((p.parent/unquote(target.split('#')[0])).exists(),'link '+str(p)+' '+target);links+=1
check(subprocess.run(['git','diff','--check'],capture_output=True).returncode==0,'whitespace')
accept=json.loads((bundle/'acceptance.json').read_text());check(all(v['status']=='proved' for v in accept['requirements']),'incomplete Goal requirement')
output={'status':'passed' if not issues else 'failed','issues':issues,'new_index_pins':len(index['files']),'new_index_bytes':sum(v['bytes'] for v in index['files']),'index_sha256':sha(bundle/'artifacts.json'),'p3_original_pins_verified':len(p3['files']),'links_checked':links,'goal_requirements_verified':len(accept['requirements']),'limitations':accept['remaining_limits'],'no_paid_experiments':True,'scope':'Source, actual control/race/e2e logs, independent review exports, frozen history and tags, conservative attribution, exact artifact digests and links. Expanded check caveats separately preserved.'}
Path('runs/postp3-closeout/verification.json').write_text(json.dumps(output,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(output,ensure_ascii=False,indent=2));raise SystemExit(bool(issues))
