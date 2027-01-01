"""Shared helpers. The tests run the real script with the real ExifTool on temporary folders."""
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

APP = os.environ.get('MG_APP') or os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'mediagrabber')
sys.path.insert(0, APP)

# Smallest JPEG structure that ExifTool can write tags to (it is not a viewable image)
JPEG = (b'\xff\xd8\xff\xdb\x00\x43\x00' + b'\x01' * 64
        + b'\xff\xc0\x00\x0b\x08\x00\x01\x00\x01\x01\x01\x11\x00'
        + b'\xff\xda\x00\x08\x01\x01\x00\x00\x3f\x00\x00\xff\xd9')


class MediaGrabberTest(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='mg-test-')
        self.addCleanup(shutil.rmtree, self.dir)
        self.source = self.path('source')
        self.target = self.path('target')
        self.db = os.path.join(self.target, '.mediagrabber.db')
        os.mkdir(self.source)
        os.mkdir(self.target)

    def path(self, *parts):
        return os.path.join(self.dir, *parts)

    def photo(self, path, date='2012:08:02 12:55:31', make='Test', create_date=None):
        """Create a photo. A different `make` gives a different file with the same date."""
        path = os.path.join(self.source, path)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tags = ['-EXIF:DateTimeOriginal=' + date, '-EXIF:Make=' + make]
        if create_date:
            tags.append('-EXIF:CreateDate=' + create_date)
        result = subprocess.run(['exiftool'] + tags + ['-o', '-', '-'], input=JPEG, stdout=subprocess.PIPE, check=True)
        with open(path, 'wb') as f:
            f.write(result.stdout)
        return path

    def write(self, name, text):
        with open(self.path(name), 'w', encoding='utf-8') as f:
            f.write(text)
        return self.path(name)

    @staticmethod
    def command(*args):
        return [sys.executable, os.path.join(APP, 'mediagrabber.py')] + list(args)

    def mg(self, *args, code=0):
        """Run mediagrabber, check its exit code and return its output."""
        result = subprocess.run(self.command(*args), stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                encoding='utf-8', timeout=60)
        self.assertEqual(code, result.returncode, result.stdout)
        return result.stdout

    @staticmethod
    def files(folder):
        """All files below a folder as sorted relative paths, without the index."""
        found = []
        for root, _, names in os.walk(folder):
            found += [os.path.relpath(os.path.join(root, n), folder).replace(os.sep, '/')
                      for n in names if not n.startswith('.mediagrabber.db')]
        return sorted(found)

    def query(self, sql):
        connection = sqlite3.connect(self.db)
        try:
            return connection.execute(sql).fetchall()
        finally:
            connection.close()
