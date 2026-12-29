import os
import sqlite3
import unittest

from helpers import MediaGrabberTest

PHOTO = '2012/2012-08/2012-08-02/2012-08-02 12.55.31.jpg'


class ApostropheTest(MediaGrabberTest):

    def test_apostrophe_in_path_and_camera_name(self):
        self.photo("Dad's photos/it's.jpg", make="O'Neill")
        args = ['-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg', '-v']
        self.mg(*args)
        self.assertEqual([PHOTO], self.files(self.target))
        self.assertEqual([("O'Neill",)], self.query('SELECT camera_make FROM file'))
        self.assertIn('known source', self.mg(*args))
        self.mg('-m', 'index', '-t', self.target, '-e', 'jpg')


class ProbeTest(MediaGrabberTest):

    def test_probe_creates_nothing(self):
        self.photo('a.jpg')
        args = ['-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg']
        self.assertIn('simulated copy of file', self.mg(*args, '-p', '-v'))
        self.assertEqual([], os.listdir(self.target))
        self.mg(*args)
        self.assertEqual([PHOTO], self.files(self.target))

    def test_probe_uses_the_index_but_does_not_change_it(self):
        self.photo('a.jpg')
        args = ['-m', 'import', '-r', '-s', self.source, '-t', self.target, '-e', 'jpg']
        self.photo('.keep')
        self.mg(*args)
        self.photo('b.jpg')
        self.photo('c.jpg', make='Other')
        os.remove(self.path('target', *PHOTO.split('/')))
        with open(self.db, 'rb') as f:
            before = f.read()

        output = self.mg(*args, '-p', '-v')
        self.assertIn('file is already in target as', output)
        self.assertIn('2012-08-02 12.55.31-1.jpg', output)
        self.mg('-m', 'index', '-t', self.target, '-e', 'jpg', '-p')
        self.mg('-m', 'reset', '-t', self.target, '-p')

        with open(self.db, 'rb') as f:
            self.assertEqual(before, f.read())
        self.assertEqual(['.keep', 'b.jpg', 'c.jpg'], self.files(self.source))


class DatabaseIndexTest(MediaGrabberTest):
    INDEXES = ['idx_file_hash_md5', 'idx_unique_target_path_file', 'unique_path_filename']

    def setUp(self):
        super().setUp()
        self.photo('a.jpg')
        self.args = ['-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg']
        self.mg(*self.args)

    def indexes(self):
        return [r[0] for r in self.query("SELECT name FROM sqlite_master WHERE type = 'index'"
                                         " AND sql IS NOT NULL ORDER BY name")]

    def change(self, *statements):
        connection = sqlite3.connect(self.db)
        for sql in statements:
            connection.execute(sql)
        connection.commit()
        connection.close()

    def test_missing_indexes_are_added(self):
        self.assertEqual(self.INDEXES, self.indexes())
        self.change(*['DROP INDEX ' + name for name in self.INDEXES])
        self.mg(*self.args)
        self.assertEqual(self.INDEXES, self.indexes())
        self.assertNotIn('adding database index', self.mg(*self.args))

    def test_conflicting_records_do_not_stop_the_import(self):
        self.change('DROP INDEX unique_path_filename',
                    'INSERT INTO source (source_path, source_filename, file_id)'
                    ' SELECT source_path, source_filename, file_id FROM source')
        self.photo('b.jpg', date='2013:01:01 10:00:00')
        self.assertIn('could not add the database index', self.mg(*self.args))
        self.assertEqual(2, len(self.files(self.target)))


class SourceFolderTest(MediaGrabberTest):

    def test_move_keeps_the_source_folder(self):
        self.photo('a.jpg')
        self.photo('sub/b.jpg', date='2013:01:01 10:00:00')
        self.mg('-m', 'import', '-r', '-s', self.source, '-t', self.target, '-e', 'jpg')
        self.assertEqual(2, len(self.files(self.target)))
        self.assertEqual([], os.listdir(self.source))
        self.assertEqual([(2,)], self.query('SELECT count(*) FROM file WHERE copied = 1'))


class DefaultExtensionTest(MediaGrabberTest):

    def test_default_is_jpg(self):
        self.photo('a.jpg')
        self.photo('b.png')
        self.mg('-s', self.source, '-t', self.target)
        self.assertEqual([PHOTO], self.files(self.target))


if __name__ == '__main__':
    unittest.main()
