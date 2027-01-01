"""
Tests for cache

To run all tests in suite from commandline:
   python -m unittest tests.cache

Specific test class:
   python -m unittest tests.cache.TestCache

"""
from tests.context import yfinance as yf

import gc
import threading
import unittest
from unittest import mock
import tempfile
import os
import shutil
from concurrent.futures import ThreadPoolExecutor


class TestCache(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.original_cache_dir = yf.cache._TzDBManager.get_location()
        cls.tempCacheDir = tempfile.TemporaryDirectory()
        yf.set_tz_cache_location(cls.tempCacheDir.name)

    @classmethod
    def tearDownClass(cls):
        yf.cache._TzDBManager.close_db()
        yf.cache._TzCacheManager._cache = None
        yf.cache._CookieCacheManager._cache = None
        yf.cache._ISINCacheManager._cache = None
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
        yf.cache._CookieCacheManager._cache = None
        yf.cache._CookieDBManager.set_location(cls.tempCacheDir.name)

    @classmethod
    def tearDownClass(cls):
        yf.cache._CookieDBManager.close_db()
        yf.cache._CookieCacheManager._cache = None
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

    @staticmethod
    def _raw(strategy):
        row = yf.cache._CookieSchema.get_or_none(yf.cache._CookieSchema.strategy == strategy)
        return None if row is None else bytes(row.cookie_bytes)

    def test_reads_legacy_pickle_without_rewriting(self):
        import pickle
        for proto in range(pickle.HIGHEST_PROTOCOL + 1):
            strategy = f'test-legacy-{proto}'
            blob = pickle.dumps(self._make_cookies(), proto)
            cache = self._write_raw(strategy, blob)
            res = cache.lookup(strategy)
            self.assertIsNotNone(res, f"protocol {proto}")
            self.assertEqual(res['cookie']['.yahoo.com']['/']['A3'].value, 'abc')
            # yfinance <= 1.8.0 reads this row with pickle.loads: it must stay as it was
            self.assertEqual(self._raw(strategy), blob)

    def test_store_keeps_legacy_row_readable_by_old_versions(self):
        # What yfinance <= 1.8.0 does on the same cache: pickle.loads of the row
        import pickle
        strategy = 'test-shared'
        cache = self._write_raw(strategy, pickle.dumps(self._make_cookies()))
        new = self._make_cookies()
        new['.yahoo.com']['/']['A3'].value = 'new'
        cache.store(strategy, new)
        self.assertEqual(cache.lookup(strategy)['cookie']['.yahoo.com']['/']['A3'].value, 'new')
        old = pickle.loads(self._raw(strategy))
        self.assertEqual(old['.yahoo.com']['/']['A3'].value, 'abc')

    def test_moves_json_out_of_legacy_row(self):
        # Dev builds briefly stored JSON under the legacy key, which old versions cannot read
        strategy = 'test-dev-json'
        cache = self._write_raw(strategy, yf.cache._cookies_to_json(self._make_cookies()))
        res = cache.lookup(strategy)
        self.assertEqual(res['cookie']['.yahoo.com']['/']['A3'].value, 'abc')
        self.assertIsNone(self._raw(strategy))
        self.assertIsNotNone(self._raw(strategy + yf.cache._COOKIE_JSON_SUFFIX))
        self.assertEqual(cache.lookup(strategy)['cookie']['.yahoo.com']['/']['A3'].value, 'abc')

    def test_moved_json_keeps_its_age(self):
        import datetime
        strategy = 'test-dev-json-age'
        cache = self._write_raw(strategy, yf.cache._cookies_to_json(self._make_cookies()))
        old = datetime.datetime.now() - datetime.timedelta(days=3)
        yf.cache._CookieSchema.update(fetch_date=old).where(
            yf.cache._CookieSchema.strategy == strategy).execute()
        self.assertGreater(cache.lookup(strategy)['age'], datetime.timedelta(days=2))
        # second lookup reads the moved row
        self.assertGreater(cache.lookup(strategy)['age'], datetime.timedelta(days=2))

    def test_store_does_not_create_legacy_row(self):
        strategy = 'test-no-legacy'
        cache = yf.cache.get_cookie_cache()
        cache.store(strategy, self._make_cookies())
        self.assertIsNone(self._raw(strategy))
        self.assertIsNotNone(self._raw(strategy + yf.cache._COOKIE_JSON_SUFFIX))

    def test_unreadable_json_row_falls_back_to_legacy_row(self):
        import pickle
        strategy = 'test-bad-json'
        self._write_raw(strategy + yf.cache._COOKIE_JSON_SUFFIX, b'\x00not a cookie')
        cache = self._write_raw(strategy, pickle.dumps(self._make_cookies()))
        self.assertEqual(cache.lookup(strategy)['cookie']['.yahoo.com']['/']['A3'].value, 'abc')

    def test_data_layer_leaves_legacy_cookie_for_old_versions(self):
        # The path a request takes: YfData loads the cookie an old version cached,
        # saves its own, and the old version's row is still a pickle afterwards.
        import pickle
        import time
        from yfinance.data import SingletonMeta, YfData
        cookies = self._make_cookies()
        cookies['.yahoo.com']['/']['A3'].expires = int(time.time()) + 86400
        blob = pickle.dumps(cookies)
        self._write_raw('curlCffi', blob)
        yf.cache._CookieSchema.delete().where(
            yf.cache._CookieSchema.strategy == 'curlCffi' + yf.cache._COOKIE_JSON_SUFFIX).execute()
        SingletonMeta._instances.pop(YfData, None)
        try:
            data = YfData()
            data._cookie = None
            self.assertTrue(data._load_cookie_curlCffi())
            self.assertEqual(data._cookie.value, 'abc')
            self.assertTrue(data._save_cookie_curlCffi())
        finally:
            SingletonMeta._instances.pop(YfData, None)
        self.assertEqual(self._raw('curlCffi'), blob)
        self.assertEqual(pickle.loads(self._raw('curlCffi'))['.yahoo.com']['/']['A3'].value, 'abc')
        self.assertIsNotNone(self._raw('curlCffi' + yf.cache._COOKIE_JSON_SUFFIX))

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
        yf.cache._TzCacheManager._cache = None
        yf.cache._CookieCacheManager._cache = None
        yf.cache._ISINCacheManager._cache = None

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


class TestCacheThreadConnections(unittest.TestCase):
    """Threaded downloads call the caches from many short-lived threads. Those
    calls must not leave database files open after close_db(): on Windows an
    open handle makes the file impossible to remove, elsewhere it shows up in
    /proc/self/fd and eventually exhausts the open-file limit."""

    _managers = (
        (yf.cache._TzDBManager, yf.cache._TzCacheManager),
        (yf.cache._CookieDBManager, yf.cache._CookieCacheManager),
        (yf.cache._ISINDBManager, yf.cache._ISINCacheManager),
    )

    def setUp(self):
        self.original_cache_dir = yf.cache._TzDBManager.get_location()
        self.cache_dir = tempfile.mkdtemp()
        self._reset()
        yf.cache.set_cache_location(self.cache_dir)

    def tearDown(self):
        self._reset()
        shutil.rmtree(self.cache_dir, ignore_errors=True)
        yf.cache.set_cache_location(self.original_cache_dir)

    @classmethod
    def _reset(cls):
        for db_manager, cache_manager in cls._managers:
            db_manager.close_db()
            cache_manager._cache = None

    @staticmethod
    def _use_caches():
        yf.cache.get_tz_cache().store('AMZN', 'America/New_York')
        yf.cache.get_tz_cache().lookup('AMZN')
        yf.cache.get_isin_cache().lookup('US0231351067')
        yf.cache.get_cookie_cache().lookup('basic')

    @staticmethod
    def _open_files():
        return len(os.listdir('/proc/self/fd')) if os.path.isdir('/proc/self/fd') else 0

    def test_threads_leave_no_files_open(self):
        errors = []

        def use_caches():
            try:
                self._use_caches()
            except Exception as e:
                errors.append(e)

        self._use_caches()
        gc.disable()  # a leaked connection is only released by garbage collection
        try:
            before = self._open_files()
            for _ in range(50):
                thread = threading.Thread(target=use_caches)
                thread.start()
                thread.join()
            self.assertEqual(errors, [])
            self.assertLess(self._open_files() - before, 10)
            self._reset()
            for name in os.listdir(self.cache_dir):
                os.remove(os.path.join(self.cache_dir, name))
        finally:
            gc.enable()

    def test_concurrent_threads(self):
        def work(i):
            key = f'TKR{i}'
            cache = yf.cache.get_tz_cache()
            for tz in ('America/New_York', 'Europe/London'):
                cache.store(key, tz)
            return cache.lookup(key)

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(work, range(200)))
        self.assertEqual(results, ['Europe/London'] * 200)


@unittest.skipUnless(os.name == 'posix', "folder modes are a POSIX thing")
class TestCacheFolderMode(unittest.TestCase):
    """The cache folder holds Yahoo's session cookie and every ticker and ISIN
    looked up, so the default folder is readable by its owner only, whatever
    the umask and whether it is new or was there already."""

    MANAGERS = ('_TzDBManager', '_CookieDBManager', '_ISINDBManager')

    def setUp(self):
        self.parent = tempfile.mkdtemp()
        self.originals = {m: getattr(yf.cache, m)._cache_dir for m in self.MANAGERS}
        self.umask = os.umask(0o022)

    def tearDown(self):
        os.umask(self.umask)
        for m, location in self.originals.items():
            getattr(yf.cache, m).set_location(location)
        shutil.rmtree(self.parent, ignore_errors=True)

    def test_created_folder_is_private(self):
        for m in self.MANAGERS:
            with self.subTest(manager=m):
                manager = getattr(yf.cache, m)
                folder = os.path.join(self.parent, m, 'py-yfinance')
                manager.set_location(folder)
                manager.get_database()
                manager.close_db()
                self.assertEqual(os.stat(folder).st_mode & 0o777, 0o700)

    def test_existing_default_folder_is_made_private(self):
        for m in self.MANAGERS:
            with self.subTest(manager=m):
                manager = getattr(yf.cache, m)
                folder = os.path.join(self.parent, m, 'default')
                os.makedirs(folder)
                os.chmod(folder, 0o755)
                with mock.patch.object(yf.cache, '_DEFAULT_CACHE_DIR', folder):
                    manager.set_location(folder)
                    manager.get_database()
                    manager.close_db()
                self.assertEqual(os.stat(folder).st_mode & 0o777, 0o700)

    def test_symlinked_default_folder_keeps_the_mode_of_its_target(self):
        shared = os.path.join(self.parent, 'shared')
        os.mkdir(shared)
        os.chmod(shared, 0o750)
        link = os.path.join(self.parent, 'default')
        os.symlink(shared, link)
        for location in (link, link + os.sep):
            with self.subTest(location=location):
                with mock.patch.object(yf.cache, '_DEFAULT_CACHE_DIR', link):
                    yf.cache._TzDBManager.set_location(location)
                    yf.cache._TzDBManager.get_database()
                    yf.cache._TzDBManager.close_db()
                self.assertEqual(os.stat(shared).st_mode & 0o777, 0o750)

    def test_default_folder_of_another_user_keeps_its_mode(self):
        # Root may change any folder, so a failing chmod is no ownership check.
        folder = os.path.join(self.parent, 'default')
        os.mkdir(folder)
        os.chmod(folder, 0o750)
        other = os.stat(folder).st_uid + 1
        with mock.patch.object(yf.cache, '_DEFAULT_CACHE_DIR', folder), \
                mock.patch.object(os, 'geteuid', return_value=other):
            yf.cache._TzDBManager.set_location(folder)
            yf.cache._TzDBManager.get_database()
            yf.cache._TzDBManager.close_db()
        self.assertEqual(os.stat(folder).st_mode & 0o777, 0o750)

    def test_existing_custom_folder_keeps_its_mode(self):
        folder = os.path.join(self.parent, 'shared')
        os.mkdir(folder)
        os.chmod(folder, 0o750)
        yf.cache._TzDBManager.set_location(folder)
        yf.cache._TzDBManager.get_database()
        yf.cache._TzDBManager.close_db()
        self.assertEqual(os.stat(folder).st_mode & 0o777, 0o750)


if __name__ == '__main__':
    unittest.main()
