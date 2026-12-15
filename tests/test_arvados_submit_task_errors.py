'''
Tests for #202: ArvadosPlatform.submit_task must raise ArvadosSubmitError on both
failure paths (runner exits non-zero, runner cannot be started), carrying the
runner output, instead of silently returning None.
'''
import logging
import subprocess
import unittest
from unittest.mock import patch

from cwl_platform.arvados_platform import ArvadosPlatform, ArvadosSubmitError


class TestArvadosSubmitTaskErrors(unittest.TestCase):
    ''' submit_task failure handling (#202) '''

    def setUp(self):
        # Only submit_task's subprocess handling is exercised, so skip connecting.
        self.platform = ArvadosPlatform.__new__(ArvadosPlatform)
        self.platform.logger = logging.getLogger("test_arvados_submit_task_errors")
        self.project = {'uuid': 'zzzzz-j7d0g-000000000000000'}
        self.workflow = {'uuid': 'zzzzz-7fd4e-000000000000000'}

    def _submit(self):
        return self.platform.submit_task(
            'sample1', self.project, self.workflow, {'x': 1}, execution_settings=None
        )

    @patch('cwl_platform.arvados_platform.subprocess.check_output')
    def test_nonzero_exit_raises_with_runner_output(self, mock_check_output):
        ''' A runner that exits non-zero raises ArvadosSubmitError carrying its output '''
        mock_check_output.side_effect = subprocess.CalledProcessError(
            2, ['arvados-cwl-runner'], output=b'Input object failed validation\n'
        )
        with self.assertRaises(ArvadosSubmitError) as ctx:
            self._submit()
        self.assertIn('Input object failed validation', ctx.exception.output)
        self.assertIn('status 2', str(ctx.exception))
        self.assertIsInstance(ctx.exception.__cause__, subprocess.CalledProcessError)

    @patch('cwl_platform.arvados_platform.subprocess.check_output')
    def test_nonzero_exit_with_no_output_raises_empty_output(self, mock_check_output):
        ''' A failed runner with no output still raises, with an empty output string '''
        mock_check_output.side_effect = subprocess.CalledProcessError(1, ['arvados-cwl-runner'])
        with self.assertRaises(ArvadosSubmitError) as ctx:
            self._submit()
        self.assertEqual(ctx.exception.output, '')

    @patch('cwl_platform.arvados_platform.subprocess.check_output')
    def test_runner_cannot_start_raises(self, mock_check_output):
        ''' A runner that cannot be started raises ArvadosSubmitError with the error text '''
        mock_check_output.side_effect = IOError('No such file: arvados-cwl-runner')
        with self.assertRaises(ArvadosSubmitError) as ctx:
            self._submit()
        self.assertIn('No such file', ctx.exception.output)
        self.assertIsInstance(ctx.exception.__cause__, IOError)

    @patch('cwl_platform.arvados_platform.subprocess.check_output')
    def test_success_returns_task(self, mock_check_output):
        ''' A successful submission still returns an ArvadosTask with the container request uuid '''
        mock_check_output.return_value = b'some log line\nzzzzz-xvhdp-000000000000000\n'
        task = self._submit()
        self.assertEqual(task.container_request['uuid'], 'zzzzz-xvhdp-000000000000000')
        self.assertEqual(task.container_request['name'], 'sample1')


if __name__ == '__main__':
    unittest.main()
