'''
Tests for #197: NGS360Platform operations that the WES API does not support raise
NotImplementedError instead of silently doing nothing.
'''
import unittest

from cwl_platform.ngs360_platform import NGS360Platform


class TestUnsupportedOperations(unittest.TestCase):
    ''' Unsupported operations fail loudly (#197) '''

    def setUp(self):
        self.platform = NGS360Platform('WES')
        self.project = {'project_id': 'test_project'}

    def test_copy_file_raises(self):
        ''' copy_file must not return its input as if the copy had happened '''
        with self.assertRaises(NotImplementedError):
            self.platform.copy_file('file_id', self.project)

    def test_copy_folder_raises(self):
        ''' copy_folder raises instead of doing nothing '''
        with self.assertRaises(NotImplementedError):
            self.platform.copy_folder(self.project, '/folder', self.project)

    def test_stage_output_files_raises(self):
        ''' stage_output_files raises instead of doing nothing '''
        with self.assertRaises(NotImplementedError):
            self.platform.stage_output_files(self.project, [])

    def test_stage_task_output_raises(self):
        ''' stage_task_output raises instead of doing nothing '''
        with self.assertRaises(NotImplementedError):
            self.platform.stage_task_output(None, self.project, [], 'out')


if __name__ == '__main__':
    unittest.main()
