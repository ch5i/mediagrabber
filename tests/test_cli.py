"""Behaviour of the plain command line. This must never change: existing crontabs depend on it."""
import os
import unittest

from helpers import MediaGrabberTest

PHOTO = '2012/2012-08/2012-08-02/2012-08-02 12.55.31.jpg'


class CommandLineTest(MediaGrabberTest):

    def test_copy(self):
        self.photo('Müller Ferien/größe.jpg')
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.assertEqual([PHOTO], self.files(self.target))
        self.assertEqual(['Müller Ferien/größe.jpg'], self.files(self.source))
        self.assertEqual([('2012/2012-08/2012-08-02', '2012-08-02 12.55.31.jpg', '2012-08-02 12:55:31', 'JPG', 1)],
                         self.query('SELECT target_path, target_filename, date_time_original, file_type, copied'
                                    ' FROM file'))
        self.assertEqual([(os.path.join(self.source, 'Müller Ferien'), 'größe.jpg', 1)],
                         self.query('SELECT source_path, source_filename, file_id FROM source'))

    def test_second_run_skips_known_files(self):
        self.photo('a.jpg')
        args = ['-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg', '-v']
        self.mg(*args)
        self.assertIn('file is a known source - skipping', self.mg(*args))
        self.assertEqual([PHOTO], self.files(self.target))

    def test_move_removes_empty_subfolders(self):
        self.photo('sub/deep/a.jpg')
        self.photo('.keep')
        self.mg('-m', 'import', '-r', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.assertEqual([PHOTO], self.files(self.target))
        self.assertEqual(['.keep'], os.listdir(self.source))

    def test_same_date_gets_counter_and_same_content_is_imported_once(self):
        self.photo('a.jpg', make='One')
        self.photo('b.jpg', make='Two')
        self.photo('c.jpg', make='One')
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.assertEqual([PHOTO.replace('.jpg', '-1.jpg'), PHOTO], self.files(self.target))
        self.assertEqual([(3,)], self.query('SELECT count(*) FROM source'))

    def test_extensions_and_ignore_patterns(self):
        self.photo('a.JPG')
        self.photo('b.jpeg', date='2013:01:01 10:00:00')
        self.photo('c.txt', date='2014:01:01 10:00:00')
        self.photo('@eaDir/d.jpg', date='2015:01:01 10:00:00')
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg', 'jpeg', '-i', '@eaDir', '__')
        self.assertEqual([PHOTO, '2013/2013-01/2013-01-01/2013-01-01 10.00.00.jpeg'], self.files(self.target))

    def test_several_sources_and_missing_source(self):
        self.photo('one/a.jpg')
        self.photo('two/b.jpg', date='2013:01:01 10:00:00')
        self.mg('-s', self.path('source', 'one'), self.path('missing'), self.path('source', 'two'),
                '-t', self.target, '-e', 'jpg')
        self.assertEqual(2, len(self.files(self.target)))

    def test_import_indexes_an_existing_target_first(self):
        os.rename(self.photo('a.jpg'), self.path('target', 'old.jpg'))
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.assertEqual([PHOTO], self.files(self.target))

    def test_index_drops_records_of_deleted_files(self):
        self.photo('a.jpg')
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg')
        os.remove(self.path('target', *PHOTO.split('/')))
        self.mg('-m', 'index', '-t', self.target, '-e', 'jpg')
        self.assertEqual([(0, 0)], self.query('SELECT (SELECT count(*) FROM file), (SELECT count(*) FROM source)'))

    def test_reset_keeps_files_and_drops_sources(self):
        self.photo('a.jpg')
        self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.mg('-m', 'reset', '-t', self.target)
        self.assertEqual([(1, 0)], self.query('SELECT (SELECT count(*) FROM file), (SELECT count(*) FROM source)'))

    def test_logfile_is_overwritten(self):
        self.photo('a.jpg')
        log = self.path('logs', 'import.log')
        for _ in range(2):
            self.mg('-s', self.source, '-t', self.target, '-e', 'jpg', '-l', log)
        with open(log, encoding='utf-8') as f:
            self.assertEqual(1, f.read().count('mediagrabber starting'))

    def test_errors(self):
        self.mg('-m', 'import', '-t', self.target, code=1)
        self.mg('-m', 'import', '-s', self.source, '-t', self.path('missing'), code=1)
        self.mg('-m', 'wrong', code=2)


if __name__ == '__main__':
    unittest.main()
