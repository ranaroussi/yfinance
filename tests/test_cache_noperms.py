"""
Tests for cache

To run all tests in suite from commandline:
   python -m unittest tests.cache

Specific test class:
   python -m unittest tests.cache.TestCache

"""
from tests.context import yfinance as yf

import unittest
from unittest import mock
import os
import shutil
import tempfile

import peewee


class TestCacheNoPermission(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.name == "nt":  # Windows
            cls.cache_path = "C:\\Windows\\System32\\yf-cache"
        else:  # Unix/Linux/MacOS
            # Use a writable directory
            cls.cache_path = "/yf-cache"
        yf.cache._TzCacheManager._tz_cache = None
        yf.cache._CookieCacheManager._Cookie_cache = None
        yf.cache._ISINCacheManager._isin_cache = None
        yf.set_tz_cache_location(cls.cache_path)

    def test_tzCacheRootStore(self):
        # Test that if cache path in read-only filesystem, no exception.
        tkr = 'AMZN'
        tz1 = "America/New_York"

        # During attempt to store, will discover cannot write
        yf.cache.get_tz_cache().store(tkr, tz1)

        # Handling the store failure replaces cache with a dummy
        cache = yf.cache.get_tz_cache()
        self.assertTrue(cache.dummy)
        cache.store(tkr, tz1)

    def test_tzCacheRootLookup(self):
        # Test that if cache path in read-only filesystem, no exception.
        tkr = 'AMZN'
        # During attempt to lookup, will discover cannot write
        yf.cache.get_tz_cache().lookup(tkr)

        # Handling the lookup failure replaces cache with a dummy
        cache = yf.cache.get_tz_cache()
        self.assertTrue(cache.dummy)
        cache.lookup(tkr)


class TestCacheOpenLocked(unittest.TestCase):
    """Processes started together race to create the cache file and the losers
    get 'database is locked' straight away. That is retried; a database still
    locked after the retries, and any other database error, are raised."""

    def setUp(self):
        self.original_cache_dir = yf.cache._TzDBManager.get_location()
        self.cache_dir = tempfile.mkdtemp()
        self._reset()
        yf.set_tz_cache_location(self.cache_dir)

    def tearDown(self):
        self._reset()
        shutil.rmtree(self.cache_dir, ignore_errors=True)
        yf.set_tz_cache_location(self.original_cache_dir)

    @staticmethod
    def _reset():
        yf.cache._TzDBManager.close_db()
        yf.cache._CookieDBManager.close_db()
        yf.cache._ISINDBManager.close_db()
        yf.cache._TzCacheManager._tz_cache = None
        yf.cache._CookieCacheManager._Cookie_cache = None
        yf.cache._ISINCacheManager._isin_cache = None

    def _failing_open(self, cache, failures, error):
        real = cache._initialise
        calls = []

        def _initialise():
            calls.append(1)
            if len(calls) <= failures:
                raise error
            return real()
        cache._initialise = _initialise
        return calls

    def test_locked_is_retried(self):
        for name, get_cache, key, value in (
                ('tz', yf.cache.get_tz_cache, 'AMZN', 'America/New_York'),
                ('isin', yf.cache.get_isin_cache, 'US0231351067', 'AMZN')):
            with self.subTest(cache=name):
                cache = get_cache()
                calls = self._failing_open(cache, 3, peewee.OperationalError('database is locked'))
                with mock.patch.object(yf.cache._time, 'sleep'):
                    cache.store(key, value)
                self.assertEqual(len(calls), 4)
                self.assertFalse(cache.dummy)
                self.assertEqual(cache.lookup(key), value)

    def test_cookie_cache_locked_is_retried(self):
        cache = yf.cache.get_cookie_cache()
        calls = self._failing_open(cache, 3, peewee.OperationalError('database is locked'))
        with mock.patch.object(yf.cache._time, 'sleep'):
            self.assertIsNone(cache.lookup('curlCffi'))
        self.assertEqual(len(calls), 4)
        self.assertFalse(cache.dummy)
        self.assertEqual(cache.initialised, 1)

    def test_still_locked_after_the_retries_is_raised(self):
        cache = yf.cache.get_cookie_cache()
        calls = self._failing_open(cache, 1000, peewee.OperationalError('database is locked'))
        with mock.patch.object(yf.cache._time, 'sleep'):
            with self.assertRaises(peewee.OperationalError):
                cache.lookup('curlCffi')
        self.assertEqual(len(calls), 10)
        self.assertFalse(cache.dummy)

    def test_other_errors_are_not_retried(self):
        for error in (peewee.DatabaseError('file is not a database'),
                      peewee.OperationalError('unable to open database file')):
            with self.subTest(error=str(error)):
                self._reset()
                cache = yf.cache.get_isin_cache()
                calls = self._failing_open(cache, 1000, error)
                with mock.patch.object(yf.cache._time, 'sleep') as sleep:
                    with self.assertRaises(type(error)):
                        cache.lookup('US0231351067')
                self.assertEqual(len(calls), 1)
                sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
