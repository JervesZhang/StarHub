"""Repeat local contracts and report blockers. Never substitute stubs for Cloud P0.

This runner cannot award production acceptance. Integration evidence review and
real environment execution must be implemented before that decision is automated.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
import unittest
from uuid import uuid4
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = ROOT / 'docs/review_evidence_20261214/template_review_registry.json'


class RecordingResult(unittest.TextTestResult):
    """Record actual outcomes; discovery/presence alone is not regression evidence."""
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        self.passed_ids=set();self.outcomes=[]

    def wasSuccessful(self):
        # unittest normally treats skip/expectedFailure as successful. That is
        # insufficient for a no-known-open-defects local checkpoint.
        return super().wasSuccessful() and not self.skipped and not self.expectedFailures

    def addSuccess(self,test):
        super().addSuccess(test);self.passed_ids.add(test.id())
        self.outcomes.append({'test':test.id(),'outcome':'PASS'})

    def addFailure(self,test,err):
        super().addFailure(test,err)
        self.outcomes.append({'test':test.id(),'outcome':'FAIL'})

    def addError(self,test,err):
        super().addError(test,err)
        self.outcomes.append({'test':test.id(),'outcome':'ERROR'})

    def addSkip(self,test,reason):
        super().addSkip(test,reason)
        self.outcomes.append({'test':test.id(),'outcome':'SKIP','reason':reason})

    def addExpectedFailure(self,test,err):
        super().addExpectedFailure(test,err)
        self.outcomes.append({'test':test.id(),'outcome':'EXPECTED_FAILURE'})

    def addUnexpectedSuccess(self,test):
        super().addUnexpectedSuccess(test)
        self.outcomes.append({'test':test.id(),'outcome':'UNEXPECTED_SUCCESS'})

    def addSubTest(self,test,subtest,err):
        super().addSubTest(test,subtest,err)
        self.outcomes.append({'test':test.id(),'subtest':subtest.id(),
                              'outcome':'PASS' if err is None else 'FAIL'})


def flatten(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from flatten(item)
        else:
            yield item


def regression_test_ids(finding):
    """A CLOSED_LOCAL claim requires every declared regression, not only primary."""
    primary=finding.get('regression')
    extra=finding.get('additional_regressions',[])
    if not isinstance(extra,list):raise ValueError('additional regressions must be a list')
    tests=[primary,*extra]
    if any(not isinstance(t,str) or not t or t.strip()!=t for t in tests):
        raise ValueError('nonempty canonical regression IDs required')
    if len(set(tests))!=len(tests):raise ValueError('duplicate regression declarations')
    return tests


def regression_evidence(findings,passed_ids):
    rows=[]
    for finding in findings:
        if finding['status']!='CLOSED_LOCAL':continue
        try:tests=regression_test_ids(finding)
        except ValueError:
            rows.append(dict(id=finding['id'],regression=finding.get('regression'),
                             outcome='INVALID_DECLARATION',additional_regressions=[]))
            continue
        rows.append(dict(id=finding['id'],regression=tests[0],
                         outcome='PASS' if tests[0] in passed_ids else 'NOT_PASSED',
                         additional_regressions=[dict(regression=t,outcome='PASS' if t in passed_ids else 'NOT_PASSED') for t in tests[1:]]))
    return rows


def closed_regressions_match(registry,report):
    """Cross-check complete declarations with actual full-test outcomes, not labels."""
    try:
        closed=[f for f in registry['findings'] if f['status']=='CLOSED_LOCAL']
        rows=report['regression_evidence'];mapped={r['id']:r for r in rows}
        if len(mapped)!=len(rows) or len(rows)!=len(closed):return False
        actual={};failed_subtests=set()
        for result in report['test_outcomes']:
            if 'subtest' in result:
                if result['outcome']!='PASS':failed_subtests.add(result['test'])
            else:
                if result['test'] in actual:return False
                actual[result['test']]=result['outcome']
        passed={t for t,outcome in actual.items() if outcome=='PASS'}-failed_subtests
        expected=regression_evidence(closed,passed)
        return all(regression_test_ids(f) and mapped.get(f['id'])==row and
                   all(t in passed for t in regression_test_ids(f)) for f,row in zip(closed,expected))
    except (ValueError,TypeError,KeyError):return False


def assess(registry, test_success, test_ids):
    blockers = []
    local_ok = test_success
    if not test_success:
        blockers.append('LOCAL_TESTS_FAILED')
    if len({i['id'] for i in registry['findings']})!=len(registry['findings']):
        blockers.append('DUPLICATE_FINDING_IDS')
        local_ok = False
    for item in registry['findings']:
        if item['status'] != 'CLOSED_LOCAL':
            blockers.append(item['id'] + ':OPEN')
        else:
            try:regressions=regression_test_ids(item)
            except ValueError:
                blockers.append(item['id'] + ':INVALID_REGRESSION_DECLARATION')
                local_ok=False
                continue
            missing=[test for test in regressions if test not in test_ids]
            if missing:
                blockers.append(item['id'] + ':MISSING_REGRESSION')
                blockers.extend(item['id'] + ':REGRESSION_NOT_PASSED:' + test for test in missing)
                local_ok=False
    # No boolean or hand-edited registry state is trusted as integration evidence.
    for gate in registry['required_gates']:
        if gate['status'] != 'PENDING' or gate.get('evidence') is not None:
            blockers.append(gate['id'] + ':UNVERIFIED_EVIDENCE')
            local_ok = False
        else:
            blockers.append(gate['id'] + ':PENDING_INTEGRATION')
    gate_ids=[g['id'] for g in registry['required_gates']]
    if len(set(gate_ids))!=len(gate_ids) or set(gate_ids)!={'G'+str(n) for n in range(1,11)}:
        blockers.append('MISSING_OR_DUPLICATE_REQUIRED_INTEGRATION_GATES')
        local_ok = False
    return {'status': 'NOT_ACCEPTED', 'local_status': 'PASS' if local_ok else 'FAIL',
            'blockers': blockers,
            'reason': 'Local contracts only. Production evidence validation is not implemented.'}


def verify_additional_local_evidence(root,spec):
    """Check saved local content and freshness. NEVER authenticate Cloud evidence."""
    from overseas_cdc.contracts import strict_json
    evidence_root=root/'docs/review_evidence_20261214'
    report_path=(evidence_root/spec['path']).resolve()
    if not report_path.is_relative_to(evidence_root.resolve()):raise ValueError('evidence path outside workspace evidence directory')
    raw=report_path.read_bytes();report=strict_json(raw)
    if not isinstance(report,dict) or report.get('scope')!=spec['expected_report_scope'] or report.get('status')!='PASS':
        raise ValueError('local evidence scope/status mismatch')
    if type(report.get('network_attempts')) is not int or report['network_attempts']!=0:
        raise ValueError('offline evidence attempted network')
    cases=report.get('cases')
    if not isinstance(cases,list) or len(cases)!=spec['cases'] or any(not isinstance(c,dict) or c.get('status')!='PASS' for c in cases):
        raise ValueError('missing/failing offline cases')
    identities=[(c.get('command'),c.get('model')) if 'command' in c else c.get('id') for c in cases]
    if any(not identity for identity in identities) or len(set(identities))!=len(identities):
        raise ValueError('missing/duplicate offline case identity')
    sources=report.get('source_sha256')
    if not isinstance(sources,dict) or not sources:raise ValueError('local source fingerprints required')
    expected=spec.get('expected_source_paths')
    if not isinstance(expected,list) or not expected:raise ValueError('fixed local source inventory required')
    for name in expected:
        if (not isinstance(name,str) or not name or name.strip()!=name or '\\' in name or ':' in name or
            name.startswith('/') or any(part in ('','.','..') for part in name.split('/'))):
            raise ValueError('canonical workspace-relative source path required')
    if len(set(expected))!=len(expected) or set(sources)!=set(expected):
        raise ValueError('incomplete/extra/duplicate local source coverage')
    def check(path,digest):
        if not isinstance(digest,str) or len(digest)!=64 or hashlib.sha256(path.read_bytes()).hexdigest()!=digest:
            raise ValueError('stale or missing local evidence content')
    for name,digest in sources.items():
        path=(root/name).resolve()
        if not path.is_relative_to(root.resolve()):raise ValueError('source path outside workspace')
        check(path,digest)
    for name,digest in report.get('fixture_sha256',{}).items():
        path=(report_path.parent/name).resolve()
        if not path.is_relative_to(report_path.parent):raise ValueError('fixture outside evidence directory')
        check(path,digest)
    for case in cases:
        if 'manifest_sha256' in case:
            directory=report_path.parent/(case['command']+'_'+case['model'])
            if not directory.resolve().is_relative_to(report_path.parent):raise ValueError('dbt artifacts outside evidence directory')
            check(directory/'manifest.json',case['manifest_sha256'])
            if 'run_results_sha256' in case:check(directory/'run_results.json',case['run_results_sha256'])
    return dict(path=spec['path'],status='PASS',cases=len(cases),scope=report['scope'],
                report_sha256=hashlib.sha256(raw).hexdigest(),
                evidence_kind='LOCAL_SAVED_CONTENT_AND_FRESHNESS_ONLY_NOT_AUTHENTICATED_CLOUD')


def review_source_paths(root):
    """Canonical local review inventory, shared with static coverage checks."""
    files=[p for name in ['templates/airflow','templates/databricks','templates/dbt/databricks_cdc']
           for p in (root/name).rglob('*') if p.is_file() and '__pycache__' not in p.parts]
    return sorted(files+[root/'templates/kafka-connector/kafka2s3-${instance_name}-${schema}.json',
                         root/'docs/review_evidence_20261214/template_review_registry.json'])


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output',type=Path)
    args=parser.parse_args()
    from overseas_cdc.contracts import strict_json
    try:
        registry=strict_json(REGISTRY.read_bytes())
    except (OSError,ValueError,TypeError):
        parser.error('strict current registry JSON required')
    if not isinstance(registry,dict) or type(registry.get('rounds_completed')) is not int or registry['rounds_completed']<1:
        parser.error('current registry requires a positive exact integer round')
    output=None
    if args.output is not None:
        # Validate BEFORE discovery/execution: no failed write may corrupt the
        # reviewed inputs or already sealed historical checkpoint bytes.
        evidence=ROOT/'docs/review_evidence_20261214'
        expected=evidence/('round'+str(registry['rounds_completed'])+'_template_review_local_result.json')
        candidate=args.output.absolute()
        if candidate.is_symlink() or candidate.resolve()!=expected.resolve():
            parser.error('only the current round canonical review report may be written')
        if not expected.resolve().is_relative_to(ROOT.resolve()) or expected.is_symlink() or (expected.exists() and not expected.is_file()):
            parser.error('current review output requires an ordinary workspace file path')
        output=expected
    suite=unittest.defaultTestLoader.discover(str(ROOT/'templates/databricks/tests'))
    discovered_ids={test.id() for test in flatten(suite)}
    result=unittest.TextTestRunner(verbosity=1,resultclass=RecordingResult).run(suite)
    report=assess(registry,result.wasSuccessful(),result.passed_ids)
    report['additional_local_evidence']=[]
    for spec in registry.get('additional_local_evidence',[]):
        try:entry=verify_additional_local_evidence(ROOT,spec)
        except (ValueError,OSError,TypeError,KeyError):
            entry=dict(path=spec.get('path'),status='FAIL',reason='missing/stale/mismatched local content; not Cloud evidence')
            report['blockers'].append('LOCAL_EVIDENCE:'+str(spec.get('path')))
            report['local_status']='FAIL'
        report['additional_local_evidence'].append(entry)
    report['test_outcomes']=result.outcomes
    report['regression_evidence']=regression_evidence(registry['findings'],result.passed_ids)
    report.update(executed_at=datetime.now(timezone.utc).isoformat(),timezone='UTC',tests_run=result.testsRun,
                  failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),
                  expected_failures=len(result.expectedFailures),unexpected_successes=len(result.unexpectedSuccesses),
                  environment='local_contract_stubs_not_cloud',rounds_completed=registry['rounds_completed'])
    report['source_sha256']={p.relative_to(ROOT).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in review_source_paths(ROOT)}
    text=json.dumps(report,ensure_ascii=False,indent=2)+'\n'
    if output is not None:
        # Same-directory atomic replacement avoids truncating an existing report
        # (or a hard-linked source inode) on failure. This is local I/O safety,
        # not a signature, immutable storage or defense against hostile FS races.
        output.parent.mkdir(parents=True,exist_ok=True)
        temporary=output.with_name('.'+output.name+'.'+uuid4().hex+'.tmp')
        created=False
        try:
            with temporary.open('x',encoding='utf-8') as stream:
                created=True
                stream.write(text)
            temporary.replace(output)
        finally:
            if created and temporary.exists():temporary.unlink()
    print(json.dumps({k:v for k,v in report.items() if k not in ('source_sha256','test_outcomes','regression_evidence')},ensure_ascii=False))
    return 2 if result.wasSuccessful() and report['local_status']=='PASS' else 1  # 2 deliberately signals pending acceptance.


if __name__=='__main__':
    sys.exit(main())
