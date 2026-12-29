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


if __name__ == '__main__':
    unittest.main()
