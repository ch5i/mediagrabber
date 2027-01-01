import os
import subprocess
import time
import unittest

from helpers import MediaGrabberTest

from jobconfig import ConfigError, crontab, load_jobs

PHOTO = '2012/2012-08/2012-08-02/2012-08-02 12.55.31.jpg'

VALID = '''
defaults:
  ignore: ["@eaDir", "__"]
  extensions: ["jpg"]
jobs:
  photos:
    schedule: "45 8-20/2 * * *"
    sources: ["/in/a", "/in/b"]
    target: "/out"
  videos:
    sources: ["/in/a"]
    target: "/out"
    extensions: ["mp4"]
    ignore: ["x"]
    remove_sources: true
'''


class ConfigFileTest(MediaGrabberTest):

    def load(self, text):
        return load_jobs(self.write('jobs.yml', text))

    def assert_error(self, expected, text):
        with self.assertRaises(ConfigError) as context:
            self.load(text)
        self.assertIn(expected, str(context.exception))

    def job(self, line):
        """Valid config with one additional line in the job"""
        return 'jobs:\n  a:\n    target: "/t"\n    sources: ["/s"]\n    extensions: ["jpg"]\n    ' + line

    def test_defaults_and_jobs(self):
        jobs = self.load(VALID)
        self.assertEqual(['photos', 'videos'], list(jobs))
        self.assertEqual(['@eaDir', '__'], jobs['photos']['ignore'])
        self.assertEqual(['jpg'], jobs['photos']['extensions'])
        self.assertEqual('import', jobs['photos']['mode'])
        self.assertEqual('%Y-%m-%d %H.%M.%S', jobs['photos']['filename_format'])
        self.assertFalse(jobs['photos']['remove_sources'])
        self.assertEqual(['mp4'], jobs['videos']['extensions'])
        self.assertEqual(['x'], jobs['videos']['ignore'])
        self.assertTrue(jobs['videos']['remove_sources'])

    def test_filename_format_in_defaults_and_job(self):
        jobs = self.load('''
defaults:
  target: "/out"
  sources: ["/in"]
  extensions: ["jpg"]
  filename_format: "IMG_%Y%m%d_%H%M%S"
jobs:
  photos: {}
  videos:
    extensions: ["mp4"]
    filename_format: "VID_%Y-%m-%d_%H-%M-%S"
''')
        self.assertEqual('IMG_%Y%m%d_%H%M%S', jobs['photos']['filename_format'])
        self.assertEqual('VID_%Y-%m-%d_%H-%M-%S', jobs['videos']['filename_format'])

    def test_crontab_contains_only_scheduled_jobs(self):
        path = self.write("it's jobs.yml", VALID)
        self.assertEqual("45 8-20/2 * * * mg --config '" + path.replace("'", "'\"'\"'") + "' --job photos\n",
                         crontab(path, load_jobs(path)))

    def test_invalid_files(self):
        self.assert_error('must contain "jobs:"', '')
        self.assert_error('at least one job', 'jobs:')
        self.assert_error('at least one job', 'defaults:\n  verbose: true')
        self.assert_error('unknown key "job"', VALID + '\njob: 1')
        self.assert_error('job "a": must contain settings', 'jobs:\n  a:')
        self.assert_error('invalid job name "a b"', 'jobs:\n  a b:\n    target: "/t"')
        self.assert_error('invalid job name "a; rm"', 'jobs:\n  "a; rm":\n    target: "/t"')
        self.assert_error('"schedule" is only allowed in a job', 'defaults:\n  schedule: "1 2 * * *"\n' + self.job(''))
        self.assert_error('duplicate key "a"', self.job('') + '\n  a:\n    target: "/x"')
        self.assert_error("found character '@'", self.job('ignore: [@eaDir]'))
        with self.assertRaises(ConfigError):
            load_jobs(self.path('missing.yml'))

    def test_invalid_values(self):
        self.assert_error('unknown key "remove"', self.job('remove: true'))
        self.assert_error('"remove_sources" must be true or false', self.job('remove_sources: "yes"'))
        self.assert_error('"ignore" must be a list', self.job('ignore: "__"'))
        self.assert_error('"ignore" must be a list', self.job('ignore: [no]'))
        self.assert_error('"schedule" must be a text', self.job('schedule: 12:35'))
        self.assert_error('"schedule" must have 5 fields', self.job('schedule: "35 12 * *"'))
        self.assert_error('"schedule" must have 5 fields', self.job('schedule: "35 12 * * * rm"'))
        self.assert_error('"mode" must be one of', self.job('mode: "copy"'))
        self.assert_error('"logfile" must be a full path', self.job('logfile: "a.log"'))
        self.assert_error('not a valid regular expression', self.job('ignore: ["("]'))
        self.assert_error('without "."', 'jobs:\n  a:\n    target: "/t"\n    sources: ["/s"]\n    extensions: [".jpg"]')
        self.assert_error('"filename_format" must be a text', self.job('filename_format: 123'))
        self.assert_error('"filename_format" must be a text', self.job('filename_format: ""'))
        self.assert_error('"filename_format" must not be empty', self.job('filename_format: "   "'))
        self.assert_error('"filename_format" must not start or end with spaces', self.job('filename_format: " %Y"'))
        self.assert_error('incomplete "%"', self.job('filename_format: "%Y-%"'))
        self.assert_error('unknown directive "%Q"', self.job('filename_format: "%Y_%Q"'))
        self.assert_error('unknown directive "%P"', self.job('filename_format: "%Y_%P"'))
        self.assert_error('at least one date or time directive', self.job('filename_format: "static_name"'))
        self.assert_error('at least one date or time directive', self.job('filename_format: "IMG_%%"'))
        self.assert_error('without path separators', self.job('filename_format: "%Y/%m/%d"'))
        self.assert_error('without path separators', self.job('filename_format: "%Y\\\\%m"'))
        self.assert_error('without path separators', self.job('filename_format: "%D"'))
        self.assert_error('control characters', self.job('filename_format: "%Y\\n%m"'))
        self.assert_error('unknown directive "%n"', self.job('filename_format: "%Y%n%m"'))
        self.assert_error('leading or trailing spaces', self.job('filename_format: "%e_%m_%Y"'))
        self.assert_error('start or end with "."', self.job('filename_format: ".%Y%m%d"'))

    def test_all_errors_are_reported(self):
        text = 'jobs:\n  a:\n    mode: "import"\n  b:\n    target: "t"\n    mode: "index"\n    extensions: ["jpg"]'
        self.assert_error('job "a": "target" is missing', text)
        self.assert_error('job "a": "extensions" is missing', text)
        self.assert_error('job "a": "sources" is missing', text)
        self.assert_error('job "b": "target" must be a full path', text)


class JobTest(MediaGrabberTest):

    def config(self, extra=''):
        return self.write('jobs.yml', '''
jobs:
  photos:
    schedule: "0 * * * *"
    sources: ["{0}"]
    target: "{1}"
    extensions: ["jpg"]
    ignore: ["@eaDir"]
    logfile: "{2}"
    {3}
'''.format(self.source, self.target, self.path('logs', 'photos.log'), extra))

    def log(self):
        with open(self.path('logs', 'photos.log'), encoding='utf-8') as f:
            return f.read()

    def test_run_job(self):
        self.photo('sub/a.jpg')
        self.photo('@eaDir/b.jpg', make='Other')
        output = self.mg('-c', self.config('remove_sources: true'), '-j', 'photos')
        self.assertIn('> job        = photos', output)
        self.assertEqual([PHOTO], self.files(self.target))
        self.assertEqual(['@eaDir/b.jpg'], self.files(self.source))

    def test_logfile_is_appended(self):
        config = self.config()
        for _ in range(2):
            self.assertIn('mediagrabber starting', self.mg('-c', config, '-j', 'photos'))
        self.assertEqual(2, self.log().count('mediagrabber starting'))

    def test_command_line_overrides_job(self):
        self.photo('a.jpg')
        self.photo('b.png')
        os.mkdir(self.path('other'))
        config = self.config()
        self.assertIn('simulated copy', self.mg('-c', config, '-j', 'photos', '-p', '-v'))
        self.assertEqual([], os.listdir(self.target))
        self.mg('-c', config, '-j', 'photos', '-t', self.path('other'), '-e', 'png')
        self.assertEqual([PHOTO.replace('.jpg', '.png')], self.files(self.path('other')))

    def test_custom_filename_format_per_job_and_cli_override(self):
        self.photo('a.JPG', make='One')
        self.photo('b.jpg', make='Two')
        config = self.config('filename_format: "IMG_%Y%m%d_%H%M%S"')
        self.mg('-c', config, '-j', 'photos')
        expected = [
            '2012/2012-08/2012-08-02/IMG_20120802_125531-1.jpg',
            '2012/2012-08/2012-08-02/IMG_20120802_125531.jpg',
        ]
        self.assertEqual(expected, self.files(self.target))

        # Rebuilding the index from scratch preserves existing counter filenames and never deletes them
        os.remove(self.db)
        self.mg('-m', 'index', '-t', self.target, '-e', 'jpg', '-f', 'IMG_%Y%m%d_%H%M%S')
        self.assertEqual(expected, self.files(self.target))

        # Command-line -f overrides the job's filename_format
        os.mkdir(self.path('override'))
        self.mg('-c', config, '-j', 'photos', '-t', self.path('override'), '-f', 'CLI_%Y-%m-%d_%H%M%S')
        self.assertEqual([
            '2012/2012-08/2012-08-02/CLI_2012-08-02_125531-1.jpg',
            '2012/2012-08/2012-08-02/CLI_2012-08-02_125531.jpg',
        ], self.files(self.path('override')))

    def test_cli_filename_format_validation_and_cross_day_uniqueness(self):
        for invalid in ('', 'static', '%Y/%m', '%Y_%P'):
            self.mg('-s', self.source, '-t', self.target, '-f', invalid, code=2)

        self.photo('day1.jpg', date='2012:08:02 12:55:31', make='One')
        self.photo('day2_a.jpg', date='2012:08:03 12:55:31', make='Two')
        self.photo('day2_b.jpg', date='2012:08:03 12:55:31', make='Three')
        self.mg('-s', self.source, '-t', self.target, '-f', '%H.%M.%S')
        expected = [
            '2012/2012-08/2012-08-02/12.55.31.jpg',
            '2012/2012-08/2012-08-03/12.55.31-1.jpg',
            '2012/2012-08/2012-08-03/12.55.31.jpg',
        ]
        self.assertEqual(expected, self.files(self.target))

        # Rebuilding the index without a database must not rename files across different days
        os.remove(self.db)
        self.mg('-m', 'index', '-t', self.target, '-e', 'jpg', '-f', '%H.%M.%S')
        self.assertEqual(expected, self.files(self.target))

    def test_crash_is_written_to_logfile(self):
        self.photo('a.jpg')
        os.mkdir(self.db)  # not a database
        self.mg('-c', self.config(), '-j', 'photos', code=1)
        self.assertIn('run failed', self.log())
        self.assertIn('Traceback', self.log())

    def test_import_without_index_must_be_allowed(self):
        self.photo('a.jpg', date='2013:01:01 10:00:00')
        os.rename(self.photo('b.jpg'), self.path('target', 'old.jpg'))
        config = self.config()
        for args in ([], ['-p']):
            self.assertIn('has no index', self.mg('-c', config, '-j', 'photos', *args, code=1))
            self.assertEqual(['old.jpg'], os.listdir(self.target))
        # an index without records is just as dangerous
        self.mg('-m', 'reset', '-t', self.target)
        self.assertIn('has no index', self.mg('-c', config, '-j', 'photos', code=1))
        self.assertEqual(['old.jpg'], self.files(self.target))

        self.mg('-c', self.config('create_index: true'), '-j', 'photos')
        self.assertEqual(2, len(self.files(self.target)))
        self.assertIn(PHOTO, self.files(self.target))

    def test_commands(self):
        config = self.config()
        self.assertIn('config file is valid, jobs: photos', self.mg('-c', config, '--check-config'))
        self.assertEqual('0 * * * * mg --config ' + config + ' --job photos\n', self.mg('-c', config, '--crontab'))
        self.assertIn('unknown job "x", available: photos', self.mg('-c', config, '-j', 'x', code=2))
        self.mg('-c', config, code=2)
        self.mg('-j', 'photos', code=2)
        self.assertIn('invalid config file', self.mg('-c', self.write('bad.yml', 'x'), '--crontab', code=1))


class LockTest(MediaGrabberTest):

    def setUp(self):
        super().setUp()
        import fcntl
        self.fcntl = fcntl
        os.mkdir(self.path('target2'))

    def start(self, *args):
        process = subprocess.Popen(self.command('-s', self.source, *args), stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, encoding='utf-8')
        self.addCleanup(process.stdout.close)
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        return process

    def lock(self, folder, mode):
        descriptor = os.open(folder, os.O_RDONLY)
        self.fcntl.flock(descriptor, mode)
        return descriptor

    def assert_waits(self, folder, mode, *args):
        descriptor = self.lock(folder, mode)
        process = self.start(*args)
        time.sleep(1.5)
        self.assertIsNone(process.poll(), 'did not wait')
        os.close(descriptor)
        output, _ = process.communicate(timeout=30)
        self.assertEqual(0, process.returncode, output)
        self.assertIn('waiting for another run', output)

    def test_target_is_exclusive(self):
        self.photo('a.jpg')
        self.assert_waits(self.target, self.fcntl.LOCK_EX, '-t', self.target)
        self.assertEqual([PHOTO], self.files(self.target))

    def test_move_source_is_exclusive(self):
        self.assert_waits(self.source, self.fcntl.LOCK_SH, '-r', '-t', self.path('target2'))

    def test_copy_source_is_shared_and_probe_needs_no_lock(self):
        self.addCleanup(os.close, self.lock(self.source, self.fcntl.LOCK_SH))
        self.mg('-s', self.source, '-t', self.target)
        self.addCleanup(os.close, self.lock(self.target, self.fcntl.LOCK_EX))
        self.mg('-s', self.source, '-t', self.target, '-p')

    def test_same_folder_as_source_and_target(self):
        self.photo('a.jpg')
        self.mg('-s', self.source, self.source + '/.', '-t', self.source)


if __name__ == '__main__':
    unittest.main()
