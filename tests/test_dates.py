import datetime
import unittest

from helpers import MediaGrabberTest


def from_now(**delta):
    return (datetime.datetime.now() + datetime.timedelta(**delta)).strftime('%Y:%m:%d %H:%M:%S')


class DateWarningTest(MediaGrabberTest):

    def run_import(self, *args):
        return self.mg('-m', 'import', '-s', self.source, '-t', self.target, '-e', 'jpg', *args)

    def test_date_taken_in_the_future(self):
        self.photo('a.jpg', date=from_now(days=300))
        output = self.run_import()
        self.assertEqual(1, output.count('suspicious date'), output)
        self.assertIn('is in the future', output)
        self.assertEqual(1, len(self.files(self.target)))

    def test_create_date_differs(self):
        self.photo('a.jpg', date='2012:08:02 12:55:31', create_date='2011:08:02 10:00:00')
        output = self.run_import()
        # the oldest date is still used, and the warning names both files
        stored = '2011/2011-08/2011-08-02/2011-08-02 10.00.00.jpg'
        self.assertEqual([stored], self.files(self.target))
        self.assertIn('suspicious date: <{0}> => <{1}>: date taken (2012-08-02 12:55:31) and CreateDate'
                      ' (2011-08-02 10:00:00)'.format(self.path('source', 'a.jpg'), self.path('target', stored)), output)

    def test_newer_create_date_differs_too(self):
        self.photo('a.jpg', date='2012:08:02 12:55:31', create_date='2013:08:02 10:00:00')
        self.assertIn('more than a day apart', self.run_import())
        self.assertEqual(['2012/2012-08/2012-08-02/2012-08-02 12.55.31.jpg'], self.files(self.target))

    def test_no_warning_for_normal_dates(self):
        self.photo('only-date-taken.jpg')
        self.photo('same.jpg', date='2013:01:01 10:00:00', create_date='2013:01:01 10:00:00')
        self.photo('one-day.jpg', date='2014:01:02 10:00:00', create_date='2014:01:01 10:00:00')
        self.photo('time-zone.jpg', date=from_now(hours=12))
        self.photo('empty.jpg', date='2015:01:01 10:00:00', create_date='0000:00:00 00:00:00')
        self.assertNotIn('suspicious date', self.run_import())
        self.assertEqual(5, len(self.files(self.target)))

    def test_known_files_are_not_reported_again(self):
        self.photo('a.jpg', date=from_now(days=300))
        self.assertIn('suspicious date', self.run_import())
        self.assertNotIn('suspicious date', self.run_import())

    def test_shown_in_preview_quiet_mode_and_logfile(self):
        self.photo('a.jpg', date='2012:08:02 12:55:31', create_date='2011:08:02 10:00:00')
        self.assertIn('suspicious date', self.run_import('-p'))
        self.assertEqual([], self.files(self.target))
        log = self.path('run.log')
        self.assertIn('suspicious date', self.run_import('-q', '-l', log))
        with open(log, encoding='utf-8') as f:
            self.assertIn('suspicious date', f.read())


if __name__ == '__main__':
    unittest.main()
