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


if __name__ == '__main__':
    unittest.main()
