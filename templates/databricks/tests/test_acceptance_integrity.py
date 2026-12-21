"""Acceptance checker fail-closed tests; no real integration exercised."""
from copy import deepcopy
from pathlib import Path
import io
import sys
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from review_acceptance import RecordingResult,assess,regression_evidence,closed_regressions_match


def registry():
    return dict(findings=[dict(id='R01',status='CLOSED_LOCAL',regression='passed.test'),
                          dict(id='I01',status='OPEN')],
                required_gates=[dict(id='G'+str(n),status='PENDING',evidence=None) for n in range(1,11)])


class AcceptanceIntegrityTest(unittest.TestCase):
    def test_closed_item_requires_actual_pass_not_discovery_or_skip(self):
        result=assess(registry(),True,set())
        self.assertEqual(result['local_status'],'FAIL')
        self.assertIn('R01:MISSING_REGRESSION',result['blockers'])
        self.assertEqual(result['status'],'NOT_ACCEPTED')

    def test_duplicate_findings_and_invalid_gate_states_are_local_failures(self):
        for change in ('duplicate','missing_gate','hand_approved'):
            doc=registry()
            if change=='duplicate':doc['findings'].append(deepcopy(doc['findings'][0]))
            elif change=='missing_gate':doc['required_gates'].pop()
            else:doc['required_gates'][0].update(status='PASS',evidence='self-declared')
            with self.subTest(change=change):
                self.assertEqual(assess(doc,True,{'passed.test'})['local_status'],'FAIL')

    def test_skip_and_expected_failure_cannot_be_green_local_suite(self):
        for kind in ('skip','expected_failure'):
            result=RecordingResult(unittest.runner._WritelnDecorator(io.StringIO()),False,1)
            test=unittest.FunctionTestCase(lambda:None)
            if kind=='skip':result.addSkip(test,'synthetic skipped')
            else:
                try:raise AssertionError('synthetic failure')
                except AssertionError:result.addExpectedFailure(test,sys.exc_info())
            with self.subTest(kind=kind):self.assertFalse(result.wasSuccessful())

    def test_every_additional_regression_requires_actual_pass(self):
        doc=registry()
        doc['findings'][0]['additional_regressions']=['extra.one','extra.two']
        for passed in ({'passed.test'},{'passed.test','extra.one'}):
            with self.subTest(passed=sorted(passed)):
                result=assess(doc,True,passed)
                self.assertEqual(result['local_status'],'FAIL')
                self.assertEqual(result['status'],'NOT_ACCEPTED')
        self.assertEqual(assess(doc,True,{'passed.test','extra.one','extra.two'})['local_status'],'PASS')

    def test_malformed_or_duplicate_regression_declarations_fail_closed(self):
        for extras in ('extra.one',None,{},[None],[''],[' extra.one'],['extra.one','extra.one'],['passed.test']):
            doc=registry();doc['findings'][0]['additional_regressions']=extras
            with self.subTest(extras=extras):
                self.assertEqual(assess(doc,True,{'passed.test','extra.one'})['local_status'],'FAIL')
        for primary in (None,[],{},'',' passed.test'):
            doc=registry();doc['findings'][0]['regression']=primary
            with self.subTest(primary=primary):
                self.assertEqual(assess(doc,True,{'passed.test'})['local_status'],'FAIL')

    def test_saved_evidence_includes_all_additional_actual_outcomes(self):
        doc=registry();doc['findings'][0]['additional_regressions']=['extra.one']
        report=dict(regression_evidence=regression_evidence(doc['findings'],{'passed.test','extra.one'}),
                    test_outcomes=[dict(test=t,outcome='PASS') for t in ('passed.test','extra.one')])
        self.assertTrue(closed_regressions_match(doc,report))
        for change in ('omit_extra','wrong_extra','missing_actual','failed_actual','duplicate_actual','failed_subtest','duplicate_row'):
            damaged=deepcopy(report)
            if change=='omit_extra':damaged['regression_evidence'][0].pop('additional_regressions')
            elif change=='wrong_extra':damaged['regression_evidence'][0]['additional_regressions'][0]['regression']='other.test'
            elif change=='missing_actual':damaged['test_outcomes'].pop()
            elif change=='failed_actual':damaged['test_outcomes'][1]['outcome']='SKIP'
            elif change=='duplicate_actual':damaged['test_outcomes'].append(deepcopy(damaged['test_outcomes'][1]))
            elif change=='failed_subtest':damaged['test_outcomes'].append(dict(test='extra.one',subtest='extra.one(case=x)',outcome='FAIL'))
            else:damaged['regression_evidence'].append(deepcopy(damaged['regression_evidence'][0]))
            with self.subTest(change=change):self.assertFalse(closed_regressions_match(doc,damaged))

    def test_open_implementation_and_pending_real_gates_do_not_fake_local_failure(self):
        result=assess(registry(),True,{'passed.test'})
        self.assertEqual(result['local_status'],'PASS')
        self.assertEqual(result['status'],'NOT_ACCEPTED')
        self.assertIn('I01:OPEN',result['blockers'])
        self.assertIn('G1:PENDING_INTEGRATION',result['blockers'])


if __name__=='__main__':unittest.main()
