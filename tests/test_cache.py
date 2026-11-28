"""
Tests for cache

To run all tests in suite from commandline:
   python -m unittest tests.cache

Specific test class:
   python -m unittest tests.cache.TestCache

"""
from tests.context import yfinance as yf

import unittest
import tempfile
import os
import shutil


class TestCache(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original_cache_dir = yf.cache._TzDBManager.get_location()
        cls.tempCacheDir = tempfile.TemporaryDirectory()
        yf.set_tz_cache_location(cls.tempCacheDir.name)

    @classmethod
    def tearDownClass(cls):
        yf.cache._TzDBManager.close_db()
        yf.cache._TzCacheManager._tz_cache = None
        yf.cache._CookieCacheManager._Cookie_cache = None
        yf.cache._ISINCacheManager._isin_cache = None
        cls.tempCacheDir.cleanup()
        yf.set_tz_cache_location(cls.original_cache_dir)

    def test_storeTzNoRaise(self):
        # storing TZ to cache should never raise exception
        tkr = 'AMZN'
        tz1 = "America/New_York"
        tz2 = "London/Europe"
        cache = yf.cache.get_tz_cache()
        cache.store(tkr, tz1)
        cache.store(tkr, tz2)
        self.assertEqual(cache.lookup(tkr), tz2)
        cache.store(tkr, None)
        self.assertIsNone(cache.lookup(tkr))

    def test_setTzCacheLocation(self):
        self.assertEqual(yf.cache._TzDBManager.get_location(), self.tempCacheDir.name)

        tkr = 'AMZN'
        tz1 = "America/New_York"
        cache = yf.cache.get_tz_cache()
        cache.store(tkr, tz1)

        self.assertTrue(os.path.exists(os.path.join(self.tempCacheDir.name, "tkr-tz.db")))


class TestCookieCache(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original_cache_dir = yf.cache._CookieDBManager.get_location()
        cls.tempCacheDir = tempfile.TemporaryDirectory()
        yf.cache._CookieDBManager.close_db()
        yf.cache._CookieCacheManager._Cookie_cache = None
        yf.cache._CookieDBManager.set_location(cls.tempCacheDir.name)

    @classmethod
    def tearDownClass(cls):
        yf.cache._CookieDBManager.close_db()
        yf.cache._CookieCacheManager._Cookie_cache = None
        cls.tempCacheDir.cleanup()
        yf.cache._CookieDBManager.set_location(cls.original_cache_dir)

    @staticmethod
    def _make_cookies():
        from http.cookiejar import Cookie
        c = Cookie(version=0, name='A3', value='abc', port=None, port_specified=False,
                   domain='.yahoo.com', domain_specified=True, domain_initial_dot=True,
                   path='/', path_specified=True, secure=True, expires=4102444800,
                   discard=False, comment=None, comment_url=None,
                   rest={'HttpOnly': None, 'SameSite': 'None'}, rfc2109=False)
        return {'.yahoo.com': {'/': {'A3': c}}}

    def _write_raw(self, strategy, blob):
        cache = yf.cache.get_cookie_cache()
        cache.initialise()
        yf.cache._CookieSchema.delete().where(yf.cache._CookieSchema.strategy == strategy).execute()
        yf.cache._CookieSchema.insert(strategy=strategy, cookie_bytes=blob).execute()
        return cache

    def test_json_roundtrip(self):
        cache = yf.cache.get_cookie_cache()
        cache.store('test-json', self._make_cookies())
        c = cache.lookup('test-json')['cookie']['.yahoo.com']['/']['A3']
        self.assertEqual((c.value, c.expires, c.get_nonstandard_attr('SameSite')),
                         ('abc', 4102444800, 'None'))

    def test_migrates_legacy_pickle(self):
        import pickle
        for proto in range(pickle.HIGHEST_PROTOCOL + 1):
            strategy = f'test-legacy-{proto}'
            cache = self._write_raw(strategy, pickle.dumps(self._make_cookies(), proto))
            res = cache.lookup(strategy)
            self.assertIsNotNone(res, f"protocol {proto}")
            self.assertEqual(res['cookie']['.yahoo.com']['/']['A3'].value, 'abc')
            # entry was rewritten as JSON
            row = yf.cache._CookieSchema.get(yf.cache._CookieSchema.strategy == strategy)
            self.assertIsInstance(yf.cache._json.loads(bytes(row.cookie_bytes)), dict)

    def test_rejects_pickle_with_other_globals(self):
        import pickle

        class NotACookie:
            def __reduce__(self):
                return (print, ('should never run',))

        cache = self._write_raw('test-forbidden', pickle.dumps({'x': {'/': {'A3': NotACookie()}}}))
        self.assertIsNone(cache.lookup('test-forbidden'))

    def test_garbage_is_cache_miss(self):
        cache = self._write_raw('test-garbage', b'\x00not a cookie')
        self.assertIsNone(cache.lookup('test-garbage'))


class TestCacheStoreExistingKey(unittest.TestCase):
    """Storing a key that already exists must leave the database file closed
    after close_db(). On Windows with Python 3.11 and peewee 3.16.2 it stayed
    open until the next garbage collection and could not be removed; elsewhere
    the removal always succeeds, so there these tests only check the values."""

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
        yf.cache._ISINDBManager.close_db()
        yf.cache._TzCacheManager._tz_cache = None
        yf.cache._CookieCacheManager._Cookie_cache = None
        yf.cache._ISINCacheManager._isin_cache = None

    def test_tz(self):
        cache = yf.cache.get_tz_cache()
        cache.store('AMZN', 'America/New_York')
        cache.store('AMZN', 'America/New_York')
        self.assertEqual(cache.lookup('AMZN'), 'America/New_York')
        cache.store('AMZN', 'Europe/London')
        self.assertEqual(cache.lookup('AMZN'), 'Europe/London')
        yf.cache._TzDBManager.close_db()
        os.remove(os.path.join(self.cache_dir, 'tkr-tz.db'))

    def test_isin(self):
        cache = yf.cache.get_isin_cache()
        cache.store('US0231351067', 'AMZN')
        cache.store('US0231351067', 'AMZN')
        self.assertEqual(cache.lookup('US0231351067'), 'AMZN')
        cache.store('US0231351067', 'AMZN.MX')
        self.assertEqual(cache.lookup('US0231351067'), 'AMZN.MX')
        cache.store('US0231351067', None)
        self.assertIsNone(cache.lookup('US0231351067'))
        cache.store('US0231351067', 'AMZN')
        cache.store('US0231351067', 'AMZN')
        yf.cache._ISINDBManager.close_db()
        os.remove(os.path.join(self.cache_dir, 'isin-tkr.db'))

    def test_isin_store_keeps_date_of_unchanged_value(self):
        import datetime
        cache = yf.cache.get_isin_cache()
        cache.store('US0231351067', 'AMZN')
        row = yf.cache._ISIN_KV
        old = datetime.datetime.now() - datetime.timedelta(days=2)
        row.update(created_at=old).where(row.key == 'US0231351067').execute()
        cache.store('US0231351067', 'AMZN')
        self.assertLess(row.get(row.key == 'US0231351067').created_at,
                        datetime.datetime.now() - datetime.timedelta(days=1))
        cache.store('US0231351067', 'AMZN.MX')
        self.assertGreater(row.get(row.key == 'US0231351067').created_at,
                           datetime.datetime.now() - datetime.timedelta(minutes=1))


if __name__ == '__main__':
    unittest.main()
