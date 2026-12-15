'''
Tests for #197: NGS360Platform.get_tasks_by_name must raise when the WES API
fails. Returning [] would let a "reuse or submit" caller mistake an outage for
"no matching tasks" and resubmit a job.
'''
import unittest
from unittest.mock import patch

import requests

from cwl_platform.ngs360_platform import NGS360Platform


class TestGetTasksByNameErrors(unittest.TestCase):
    ''' get_tasks_by_name surfaces WES API failures (#197) '''

    def setUp(self):
        self.platform = NGS360Platform('WES')
        self.project = {'project_id': 'test_project'}

    def test_request_exception_is_raised(self):
        ''' A network failure raises instead of returning an empty list '''
        with patch.object(self.platform, '_make_request',
                          side_effect=requests.ConnectionError('WES unreachable')):
            with self.assertRaises(requests.ConnectionError):
                self.platform.get_tasks_by_name(self.project, task_name='Task 1')

    def test_unparseable_response_is_raised(self):
        ''' A malformed response raises instead of returning an empty list '''
        with patch.object(self.platform, '_make_request', return_value={'runs': None}):
            with self.assertRaises(TypeError):
                self.platform.get_tasks_by_name(self.project, task_name='Task 1')

    def test_empty_result_is_still_empty_list(self):
        ''' A successful response with no matching runs still returns [] '''
        with patch.object(self.platform, '_make_request', return_value={'runs': []}):
            self.assertEqual(
                self.platform.get_tasks_by_name(self.project, task_name='Task 1'), [])


if __name__ == '__main__':
    unittest.main()
