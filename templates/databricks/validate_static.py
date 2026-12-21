"""Validate saved local source/report consistency; NEVER prove Cloud acceptance."""
from datetime import datetime,timezone
import argparse
import ast
from hashlib import sha256
import json
import re
from pathlib import Path
import subprocess
import sys
ROOT=Path(__file__).resolve().parents[2]


def source_fingerprint_issues(expected,saved):
    """Require exact nonempty coverage; an empty saved map is not fresh evidence."""
    if not isinstance(expected,dict) or not expected:return ['INVALID_EXPECTED_SOURCE_INVENTORY']
    if not isinstance(saved,dict):return ['INVALID_SAVED_SOURCE_FINGERPRINTS']
    issues=['MISSING:'+name for name in sorted(set(expected)-set(saved))]
    issues+=['UNEXPECTED:'+str(name) for name in sorted(set(saved)-set(expected),key=str)]
    for name,digest in expected.items():
        if name in saved and (not isinstance(saved[name],str) or saved[name]!=digest):issues.append('STALE:'+name)
    return issues


def report_consistency_issues(registry, report):
    """Saved outcomes must be complete and internally consistent, not just labels."""
    issues = []
    if not isinstance(report, dict):
        return ['REVIEW_REPORT_NOT_OBJECT']
    current = registry.get('rounds_completed')
    if type(current) is not int or current < 1 or type(report.get('rounds_completed')) is not int or report['rounds_completed'] != current:
        issues.append('REVIEW_ROUND_MISMATCH')
    if report.get('local_status') != 'PASS' or report.get('status') != 'NOT_ACCEPTED':
        issues.append('REVIEW_LOCAL_STATUS')
    for name in ('failures', 'errors', 'skipped', 'expected_failures', 'unexpected_successes'):
        if type(report.get(name)) is not int or report[name] != 0:
            issues.append('REVIEW_COUNTER:' + name)
    count = report.get('tests_run')
    if type(count) is not int or count < 1:
        issues.append('REVIEW_TEST_COUNT')
    outcomes = report.get('test_outcomes')
    actual = {}; subtests = []
    if not isinstance(outcomes, list) or not outcomes:
        issues.append('REVIEW_OUTCOMES_MISSING')
    else:
        for row in outcomes:
            if not isinstance(row, dict) or not isinstance(row.get('test'), str) or not row['test'] or row.get('outcome') != 'PASS':
                issues.append('REVIEW_OUTCOME_INVALID')
                continue
            if 'subtest' in row:
                if not isinstance(row['subtest'], str) or not row['subtest']:
                    issues.append('REVIEW_SUBTEST_INVALID')
                subtests.append(row['test'])
            elif row['test'] in actual:
                issues.append('REVIEW_OUTCOME_DUPLICATE')
            else:
                actual[row['test']] = row['outcome']
        if len(actual) != count:
            issues.append('REVIEW_OUTCOME_COUNT_MISMATCH')
        if any(name not in actual for name in subtests):
            issues.append('REVIEW_SUBTEST_ORPHAN')
    return issues


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--report', type=Path, help='Explicit local report in the evidence directory; must match current registry round')
    args = parser.parse_args()
    output = args.output.resolve()
    if not output.is_relative_to(ROOT.resolve()):
        parser.error('workspace output required')
    evidence = (ROOT / 'docs/review_evidence_20261214').resolve()
    registry_path = evidence / 'template_review_registry.json'
    from overseas_cdc.contracts import strict_json
    from review_acceptance import review_source_paths, closed_regressions_match, verify_additional_local_evidence
    registry = strict_json(registry_path.read_bytes())
    if not isinstance(registry, dict) or type(registry.get('rounds_completed')) is not int or registry['rounds_completed'] < 1:
        parser.error('current registry requires a positive exact integer round')
    report_path = (args.report if args.report is not None else evidence / ('round' + str(registry['rounds_completed']) + '_template_review_local_result.json')).resolve()
    if not report_path.is_relative_to(evidence):
        parser.error('review report must remain in workspace evidence directory')
    names = ['海外CDC-方案与模板多轮审核验收.md', '海外CDC-Airflow3-Cloud采购与实施基线.md',
             '海外CDC-Airflow3-Databricks-官方文档复核-20261214.md', 'MySQL CDC 海外 S3 Airflow dbt Databricks 实现方案.md']
    sources = review_source_paths(ROOT)
    files = sources + [ROOT / 'docs' / name for name in names]
    specs = registry.get('additional_local_evidence')
    protected = {p.resolve() for p in files} | {report_path, registry_path, evidence / 'template_review_local_result.json'}
    dependency_directories = []
    if isinstance(specs, list):
        for spec in specs:
            if isinstance(spec, dict) and isinstance(spec.get('path'), str):
                directory = (evidence / spec['path']).resolve().parent
                if directory.is_relative_to(evidence):
                    dependency_directories.append(directory)
    relative_output = output.relative_to(evidence).parts if output.is_relative_to(evidence) else ()
    old_checkpoint = bool(relative_output and (match := re.match(r'^round([0-9]+)(?:_|\.)', relative_output[0])) and int(match[1]) < registry['rounds_completed'])
    if old_checkpoint or output in protected or (output.parent == evidence and output.name.startswith('round') and output.name.endswith('_template_review_local_result.json')) or any(output.is_relative_to(d) for d in dependency_directories):
        parser.error('static output must not overwrite review/source/registry/dependency evidence')
    errors = []; report_issues = []; report = {}; report_digest = None
    try:
        raw = report_path.read_bytes(); report_digest = sha256(raw).hexdigest()
        report = strict_json(raw)
        if not isinstance(report, dict):
            errors.append('REVIEW_REPORT_NOT_OBJECT'); report = {}
    except (ValueError, OSError, TypeError):
        errors.append('REVIEW_REPORT_MISSING_OR_INVALID')
    report_issues += report_consistency_issues(registry, report)
    fingerprints = {}; expected = {}; ast_count = 0; whitespace = []
    for p in files:
        name = p.relative_to(ROOT).as_posix()
        try:
            raw = p.read_bytes(); fingerprints[name] = sha256(raw).hexdigest()
            text = raw.decode('utf-8')
        except (OSError, UnicodeDecodeError):
            errors.append(name + ':MISSING_OR_UTF8'); continue
        if p in sources:
            expected[name] = fingerprints[name]
        if p.suffix == '.py':
            try:
                ast.parse(text, filename=name); ast_count += 1
            except (SyntaxError, ValueError):
                errors.append(name + ':AST')
        whitespace += [dict(file=name, line=n) for n, line in enumerate(text.splitlines(), 1) if line.rstrip() != line]
    stale = source_fingerprint_issues(expected, report.get('source_sha256'))
    additional = []
    if not isinstance(specs, list) or not specs:
        report_issues.append('LOCAL_EVIDENCE_INVENTORY_MISSING')
    else:
        identities = [s.get('path') if isinstance(s, dict) else None for s in specs]
        if any(not isinstance(name, str) or not name for name in identities) or len(set(identities)) != len(identities):
            report_issues.append('LOCAL_EVIDENCE_INVENTORY_INVALID')
        else:
            for spec in specs:
                try:
                    entry = verify_additional_local_evidence(ROOT, spec)
                except (ValueError, OSError, TypeError, KeyError):
                    entry = dict(path=spec.get('path'), status='FAIL', reason='missing/stale/mismatched local evidence')
                    report_issues.append('LOCAL_EVIDENCE:' + str(spec.get('path')))
                additional.append(entry)
    # Refreshed dependency bytes require rerunning the primary report as well.
    # A saved PASS label is insufficient even if the primary source map matches.
    if report.get('additional_local_evidence') != additional:
        report_issues.append('LOCAL_EVIDENCE_SUMMARY_OR_DIGEST_MISMATCH')
    closed = [f for f in registry.get('findings', []) if isinstance(f, dict) and f.get('status') == 'CLOSED_LOCAL']
    closed_pass = closed_regressions_match(registry, report)
    if not closed_pass:
        report_issues.append('CLOSED_REGRESSIONS_NOT_ACTUAL_PASS')
    gates = registry.get('required_gates', [])
    gates_pending = (isinstance(gates, list) and len(gates) == 10 and all(isinstance(g, dict) for g in gates) and
                     {g.get('id') for g in gates} == {'G' + str(n) for n in range(1, 11)} and
                     all(g.get('status') == 'PENDING' and g.get('evidence') is None for g in gates))
    if not gates_pending:
        report_issues.append('REQUIRED_REAL_GATES_NOT_EXACT_PENDING_SET')
    result = subprocess.run(['git', 'diff', '--check'], cwd=ROOT, capture_output=True, check=False)
    valid = not report_issues and not stale and not errors and not whitespace and result.returncode == 0 and gates_pending
    data = dict(executed_at=datetime.now(timezone.utc).isoformat(), status='PASS' if valid else 'FAIL',
                python_ast_files=ast_count, utf8_files=len(files), trailing_whitespace=whitespace, errors=errors,
                report_issues=report_issues, report_path=report_path.relative_to(ROOT).as_posix(), report_sha256=report_digest,
                rounds_completed=registry['rounds_completed'], additional_local_evidence=additional,
                git_diff_check_exit=result.returncode, source_fingerprints_match=not stale, stale_sources=stale,
                closed_regressions_with_actual_pass=len(closed) if closed_pass else 0, default_tests=report.get('tests_run'),
                all_real_gates_pending=gates_pending, scope='LOCAL_STATIC_AND_EVIDENCE_CONSISTENCY_ONLY_NOT_ACCEPTANCE', source_sha256=fingerprints)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps({k: v for k, v in data.items() if k != 'source_sha256'}, ensure_ascii=False))
    return 0 if valid else 1


if __name__ == '__main__':
    sys.exit(main())
