'''
Tests for #219: ArvadosPlatform.get_task_state must not raise when a completed
container has no exit code. Without an exit code success cannot be confirmed, so
the task is reported as Failed.
'''
import unittest

from cwl_platform.arvados_platform import ArvadosPlatform, ArvadosTask


class TestArvadosTaskStateExitCode(unittest.TestCase):
    ''' get_task_state with completed containers and their exit codes (#219) '''

    def setUp(self):
        # Only get_task_state is exercised, so skip connecting.
        self.platform = ArvadosPlatform.__new__(ArvadosPlatform)

    def _task(self, exit_code):
        return ArvadosTask(
            container_request={'state': 'Final', 'uuid': 'test-uuid'},
            container={'state': 'Complete', 'exit_code': exit_code}
        )

    def test_missing_exit_code_is_failed(self):
        ''' A completed container with exit_code None is Failed, not an exception '''
        self.assertEqual(self.platform.get_task_state(self._task(None)), 'Failed')

    def test_exit_code_zero_is_complete(self):
        ''' Exit code 0 is still Complete '''
        self.assertEqual(self.platform.get_task_state(self._task(0)), 'Complete')

    def test_nonzero_exit_code_is_failed(self):
        ''' Non-zero exit codes are still Failed '''
        self.assertEqual(self.platform.get_task_state(self._task(1)), 'Failed')
        self.assertEqual(self.platform.get_task_state(self._task(137)), 'Failed')


if __name__ == '__main__':
    unittest.main()
