'''
Regression tests for:
  #176 - SBG task reuse must match an unversioned workflow id against a task
         that ran at a specific revision.
  #26  - Arvados task state must report Failed (not Complete) for a non-zero
         container exit code.
'''
# pylint: disable=protected-access  # the #176 tests exercise the private matching helper
import unittest
from unittest.mock import MagicMock

import sevenbridges

from cwl_platform.arvados_platform import ArvadosPlatform, ArvadosTask
from cwl_platform.sevenbridges_platform import SevenBridgesPlatform


class TestSevenBridgesReuseAcrossRevisions(unittest.TestCase):
    ''' #176: unversioned workflow ids match tasks run at any revision '''

    def setUp(self):
        # Only the pure matching helper is exercised, so skip connecting.
        self.platform = SevenBridgesPlatform.__new__(SevenBridgesPlatform)

    def test_unversioned_workflow_matches_versioned_task(self):
        ''' An unversioned workflow id matches a task whose app has a revision '''
        task = MagicMock(spec=sevenbridges.Task)
        task.app = "bristol-myers-squibb/p-20260709-0003-rna-seq/rna-disambiguate/2"
        self.assertTrue(
            self.platform._task_matches_workflow(
                task, "bristol-myers-squibb/p-20260709-0003-rna-seq/rna-disambiguate"
            )
        )

    def test_different_workflow_not_matched(self):
        ''' A task from a different app does not match, even with a revision present '''
        task = MagicMock(spec=sevenbridges.Task)
        task.app = "bristol-myers-squibb/p-20260709-0003-rna-seq/rna-disambiguate/2"
        self.assertFalse(
            self.platform._task_matches_workflow(
                task, "bristol-myers-squibb/p-20260709-0003-rna-seq/rna-align"
            )
        )


class TestArvadosNonZeroExitCode(unittest.TestCase):
    ''' #26: a non-zero exit code is Failed, including signal-killed (137) containers '''

    def setUp(self):
        self.platform = ArvadosPlatform.__new__(ArvadosPlatform)

    def test_exit_code_137_is_failed(self):
        ''' A container killed with exit code 137 is Failed '''
        task = ArvadosTask(
            container_request={'state': 'Final', 'uuid': 'test-uuid'},
            container={'state': 'Complete', 'exit_code': 137}
        )
        self.assertEqual(self.platform.get_task_state(task), 'Failed')

    def test_exit_code_zero_is_complete(self):
        ''' A container that exits 0 is Complete '''
        task = ArvadosTask(
            container_request={'state': 'Final', 'uuid': 'test-uuid'},
            container={'state': 'Complete', 'exit_code': 0}
        )
        self.assertEqual(self.platform.get_task_state(task), 'Complete')


if __name__ == '__main__':
    unittest.main()
