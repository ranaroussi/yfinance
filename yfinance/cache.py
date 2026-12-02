import peewee as _peewee
from threading import Lock
import os as _os
import platformdirs as _ad
import atexit as _atexit
import datetime as _dt
import time as _time
import io as _io
import json as _json
import pickle as _pkl
from http.cookiejar import Cookie as _Cookie

from .utils import get_yf_logger

_cache_init_lock = Lock()



# --------------
# TimeZone cache
# --------------

class _TzCacheException(Exception):
    pass


class _TzCacheManager:
    _tz_cache = None

    @classmethod
    def get_tz_cache(cls):
        if cls._tz_cache is None:
            with _cache_init_lock:
                cls._initialise()
        return cls._tz_cache

    @classmethod
    def _initialise(cls, cache_dir=None):
        cls._tz_cache = _TzCache()


class _TzDBManager:
    _db = None
    _cache_dir = _os.path.join(_ad.user_cache_dir(), "py-yfinance")

    @classmethod
    def get_database(cls):
        if cls._db is None:
            cls._initialise()
        return cls._db

    @classmethod
    def close_db(cls):
        if cls._db is not None:
            try:
                cls._db.close()
            except Exception:
                # Must discard exceptions because Python trying to quit.
                pass


    @classmethod
    def _initialise(cls, cache_dir=None):
        if cache_dir is not None:
            cls._cache_dir = cache_dir

        if not _os.path.isdir(cls._cache_dir):
            try:
                _os.makedirs(cls._cache_dir)
            except OSError as err:
                raise _TzCacheException(f"Error creating TzCache folder: '{cls._cache_dir}' reason: {err}")
        elif not (_os.access(cls._cache_dir, _os.R_OK) and _os.access(cls._cache_dir, _os.W_OK)):
            raise _TzCacheException(f"Cannot read and write in TzCache folder: '{cls._cache_dir}'")

        cls._db = _peewee.SqliteDatabase(
            _os.path.join(cls._cache_dir, 'tkr-tz.db'),
            pragmas={'journal_mode': 'wal', 'cache_size': -64}
        )

        old_cache_file_path = _os.path.join(cls._cache_dir, "tkr-tz.csv")
        if _os.path.isfile(old_cache_file_path):
            _os.remove(old_cache_file_path)

    @classmethod
    def set_location(cls, new_cache_dir):
        if cls._db is not None:
            cls._db.close()
            cls._db = None
        cls._cache_dir = new_cache_dir

    @classmethod
    def get_location(cls):
        return cls._cache_dir

# close DB when Python exists
_atexit.register(_TzDBManager.close_db)


tz_db_proxy = _peewee.Proxy()
class _TZ_KV(_peewee.Model):
    key = _peewee.CharField(primary_key=True)
    value = _peewee.CharField(null=True)
    
    class Meta:
        database = tz_db_proxy
        without_rowid = True


class _TzCache:
    def __init__(self):
        self.initialised = -1
        self.db = None
        self.dummy = False

    def get_db(self):
        if self.db is not None:
            return self.db

        try:
            self.db = _TzDBManager.get_database()
        except _TzCacheException as err:
            get_yf_logger().info(f"Failed to create TzCache, reason: {err}. "
                                 "TzCache will not be used. "
                                 "Tip: You can direct cache to use a different location with 'set_tz_cache_location(mylocation)'")
            self.dummy = True
            return None
        return self.db

    def initialise(self):
        _initialise_retrying_locked(self)

    def _initialise(self):
        if self.initialised != -1:
            return

        db = self.get_db()
        if db is None:
            self.initialised = 0  # failure
            return

        db.connect()
        tz_db_proxy.initialize(db)
        try:
            db.create_tables([_TZ_KV])
        except _peewee.OperationalError as e:
            if 'WITHOUT' in str(e):
                _TZ_KV._meta.without_rowid = False
                db.create_tables([_TZ_KV])
            else:
                raise
        self.initialised = 1  # success

    def lookup(self, key):
        if self.dummy:
            return None

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return None

        try:
            return _TZ_KV.get(_TZ_KV.key == key).value
        except _TZ_KV.DoesNotExist:
            return None

    def store(self, key, value):
        if self.dummy:
            return

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return

        db = self.get_db()
        if db is None:
            return
        if value is None:
            q = _TZ_KV.delete().where(_TZ_KV.key == key)
            q.execute()
            return
        # Check for the key first instead of inserting and catching
        # IntegrityError: on Python 3.11 with peewee 3.16 the failed insert
        # keeps the database file open until the next garbage collection.
        old_value = self.lookup(key)
        if old_value == value:
            return
        if old_value is not None:
            get_yf_logger().debug(f"Value for key {key} changed from {old_value} to {value}.")
        _TZ_KV.replace(key=key, value=value).execute()


def get_tz_cache():
    return _TzCacheManager.get_tz_cache()



# --------------
# Cookie cache
# --------------

class _CookieCacheException(Exception):
    pass


class _CookieCacheManager:
    _Cookie_cache = None

    @classmethod
    def get_cookie_cache(cls):
        if cls._Cookie_cache is None:
            with _cache_init_lock:
                cls._initialise()
        return cls._Cookie_cache

    @classmethod
    def _initialise(cls, cache_dir=None):
        cls._Cookie_cache = _CookieCache()


class _CookieDBManager:
    _db = None
    _cache_dir = _os.path.join(_ad.user_cache_dir(), "py-yfinance")

    @classmethod
    def get_database(cls):
        if cls._db is None:
            cls._initialise()
        return cls._db

    @classmethod
    def close_db(cls):
        if cls._db is not None:
            try:
                cls._db.close()
            except Exception:
                # Must discard exceptions because Python trying to quit.
                pass


    @classmethod
    def _initialise(cls, cache_dir=None):
        if cache_dir is not None:
            cls._cache_dir = cache_dir

        if not _os.path.isdir(cls._cache_dir):
            try:
                _os.makedirs(cls._cache_dir)
            except OSError as err:
                raise _CookieCacheException(f"Error creating CookieCache folder: '{cls._cache_dir}' reason: {err}")
        elif not (_os.access(cls._cache_dir, _os.R_OK) and _os.access(cls._cache_dir, _os.W_OK)):
            raise _CookieCacheException(f"Cannot read and write in CookieCache folder: '{cls._cache_dir}'")

        cls._db = _peewee.SqliteDatabase(
            _os.path.join(cls._cache_dir, 'cookies.db'),
            pragmas={'journal_mode': 'wal', 'cache_size': -64}
        )

    @classmethod
    def set_location(cls, new_cache_dir):
        if cls._db is not None:
            cls._db.close()
            cls._db = None
        cls._cache_dir = new_cache_dir

    @classmethod
    def get_location(cls):
        return cls._cache_dir

# close DB when Python exists
_atexit.register(_CookieDBManager.close_db)


Cookie_db_proxy = _peewee.Proxy()
class ISODateTimeField(_peewee.DateTimeField):
    # Ensure Python datetime is read & written correctly for sqlite, 
    # because user discovered peewee allowed an invalid datetime
    # to get written.
    def db_value(self, value):
        if value and isinstance(value, _dt.datetime):
            return value.isoformat()
        return super().db_value(value)
    def python_value(self, value):
        if value and isinstance(value, str) and 'T' in value:
            return _dt.datetime.fromisoformat(value)
        return super().python_value(value)
class _CookieSchema(_peewee.Model):
    strategy = _peewee.CharField(primary_key=True)
    fetch_date = ISODateTimeField(default=_dt.datetime.now)
    
    # Which cookie type depends on strategy
    cookie_bytes = _peewee.BlobField()

    class Meta:
        database = Cookie_db_proxy
        without_rowid = True



_COOKIE_ATTRS = ("version", "name", "value", "port", "port_specified", "domain",
                 "domain_specified", "domain_initial_dot", "path", "path_specified",
                 "secure", "expires", "discard", "comment", "comment_url", "rfc2109")

# Appended to the strategy name to get the key of the row holding the JSON cookie.
_COOKIE_JSON_SUFFIX = "-json"


def _cookies_to_json(cookies):
    """Serialise {domain: {path: {name: http.cookiejar.Cookie}}} to JSON bytes.

    JSON is used instead of pickle so that reading the cache can never execute code."""
    out = {}
    for domain, paths in cookies.items():
        for path, names in paths.items():
            for name, c in names.items():
                d = {a: getattr(c, a) for a in _COOKIE_ATTRS}
                d["rest"] = dict(getattr(c, "_rest", {}) or {})
                out.setdefault(domain, {}).setdefault(path, {})[name] = d
    return _json.dumps(out).encode("utf-8")


def _cookies_from_json(data):
    """Inverse of _cookies_to_json. Raises ValueError on anything unexpected."""
    raw = _json.loads(bytes(data).decode("utf-8"))
    if not isinstance(raw, dict):
        raise ValueError("cookie cache: unexpected format")
    out = {}
    for domain, paths in raw.items():
        for path, names in paths.items():
            for name, d in names.items():
                kwargs = {a: d[a] for a in _COOKIE_ATTRS}
                kwargs["rest"] = d.get("rest", {})
                out.setdefault(domain, {}).setdefault(path, {})[name] = _Cookie(**kwargs)
    return out


class _CookieOnlyUnpickler(_pkl.Unpickler):
    """Unpickler that can only rebuild http.cookiejar.Cookie objects.

    Used solely to migrate cookie caches written by older yfinance versions
    (pickle) to JSON. Any other global referenced by the pickle stream is
    refused, so a tampered cache file cannot execute code."""

    _ALLOWED = {
        ("http.cookiejar", "Cookie"): _Cookie,
        # emitted for http.cookiejar.Cookie by pickle protocols 0 and 1
        ("copyreg", "_reconstructor"): __import__("copyreg")._reconstructor,
        ("builtins", "object"): object,
    }

    def find_class(self, module, name):
        # protocols < 3 store Python 2 module names
        module = {"cookielib": "http.cookiejar", "copy_reg": "copyreg",
                  "__builtin__": "builtins"}.get(module, module)
        try:
            return self._ALLOWED[(module, name)]
        except KeyError:
            raise _pkl.UnpicklingError(f"cookie cache: global '{module}.{name}' is forbidden")


def _cookies_from_legacy_pickle(data):
    """Load a cookie dict pickled by an older yfinance version, safely.

    Returns {domain: {path: {name: Cookie}}} or raises ValueError."""
    try:
        raw = _CookieOnlyUnpickler(_io.BytesIO(bytes(data))).load()
    except Exception as e:
        raise ValueError(f"cookie cache: legacy pickle unreadable ({e})") from e
    if not isinstance(raw, dict):
        raise ValueError("cookie cache: unexpected format")
    for paths in raw.values():
        if not isinstance(paths, dict):
            raise ValueError("cookie cache: unexpected format")
        for names in paths.values():
            if not isinstance(names, dict) or not all(isinstance(c, _Cookie) for c in names.values()):
                raise ValueError("cookie cache: unexpected format")
    return raw


class _CookieCache:
    def __init__(self):
        self.initialised = -1
        self.db = None
        self.dummy = False

    def get_db(self):
        if self.db is not None:
            return self.db

        try:
            self.db = _CookieDBManager.get_database()
        except _CookieCacheException as err:
            get_yf_logger().info(f"Failed to create CookieCache, reason: {err}. "
                                 "CookieCache will not be used. "
                                 "Tip: You can direct cache to use a different location with 'set_tz_cache_location(mylocation)'")
            self.dummy = True
            return None
        return self.db

    def initialise(self):
        _initialise_retrying_locked(self)

    def _initialise(self):
        if self.initialised != -1:
            return

        db = self.get_db()
        if db is None:
            self.initialised = 0  # failure
            return

        db.connect()
        Cookie_db_proxy.initialize(db)
        try:
            db.create_tables([_CookieSchema])
        except _peewee.OperationalError as e:
            if 'WITHOUT' in str(e):
                _CookieSchema._meta.without_rowid = False
                db.create_tables([_CookieSchema])
            else:
                raise
        self.initialised = 1  # success

    def lookup(self, strategy):
        if self.dummy:
            return None

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return None

        _bad = (ValueError, KeyError, TypeError, AttributeError, UnicodeDecodeError)
        json_key = strategy + _COOKIE_JSON_SUFFIX

        # The JSON cookie lives in its own row. The row named just `strategy`
        # belongs to yfinance <= 1.8.0, which reads it with pickle.loads and
        # breaks on anything else, so it is never rewritten here.
        try:
            data = _CookieSchema.get(_CookieSchema.strategy == json_key)
            try:
                cookie = _cookies_from_json(data.cookie_bytes)
                return {'cookie':cookie, 'age':_dt.datetime.now()-data.fetch_date}
            except _bad as e:
                get_yf_logger().debug(f"Discarding unreadable cached cookie: {e}")
        except _CookieSchema.DoesNotExist:
            pass

        try:
            data = _CookieSchema.get(_CookieSchema.strategy == strategy)
        except _CookieSchema.DoesNotExist:
            return None

        try:
            # Written by an older yfinance that pickled the cookie. Read it with
            # a restricted unpickler (only http.cookiejar.Cookie allowed).
            cookie = _cookies_from_legacy_pickle(data.cookie_bytes)
        except _bad:
            try:
                cookie = _cookies_from_json(data.cookie_bytes)
            except _bad as e:
                get_yf_logger().debug(f"Discarding unreadable cached cookie: {e}")
                return None
            # JSON in the legacy row: written by a dev build that stored JSON
            # under this key. Old versions cannot read it, so move it to the
            # JSON row; they then see a cache miss and fetch their own cookie.
            try:
                with self.get_db().atomic():
                    _CookieSchema.delete().where(_CookieSchema.strategy == strategy).execute()
                    _CookieSchema.replace(strategy=json_key, fetch_date=data.fetch_date,
                                          cookie_bytes=_cookies_to_json(cookie)).execute()
                get_yf_logger().debug("Moved JSON cookie out of the legacy cache row")
            except Exception as e:
                get_yf_logger().debug(f"Failed to move JSON cookie out of the legacy cache row: {e}")
        return {'cookie':cookie, 'age':_dt.datetime.now()-data.fetch_date}

    def store(self, strategy, cookie):
        if self.dummy:
            return

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return

        db = self.get_db()
        if db is None:
            return
        # Only the JSON row is written; see lookup() for why the row named
        # just `strategy` is left alone.
        json_key = strategy + _COOKIE_JSON_SUFFIX
        try:
            q = _CookieSchema.delete().where(_CookieSchema.strategy == json_key)
            q.execute()
            if cookie is None:
                return
            with db.atomic():
                cookie_json = _cookies_to_json(cookie)
                _CookieSchema.insert(strategy=json_key, cookie_bytes=cookie_json).execute()
        except _peewee.IntegrityError:
            raise
            # # Integrity error means the strategy already exists. Try updating the strategy.
            # old_value = self.lookup(strategy)
            # if old_value != cookie:
            #     get_yf_logger().debug(f"cookie for strategy {strategy} changed from {old_value} to {cookie}.")
            #     with db.atomic():
            #         q = _CookieSchema.update(cookie=cookie).where(_CookieSchema.strategy == strategy)
            #         q.execute()


def get_cookie_cache():
    return _CookieCacheManager.get_cookie_cache()



# --------------
# ISIN cache
# --------------

class _ISINCacheException(Exception):
    pass


class _ISINCacheManager:
    _isin_cache = None

    @classmethod
    def get_isin_cache(cls):
        if cls._isin_cache is None:
            with _cache_init_lock:
                cls._initialise()
        return cls._isin_cache

    @classmethod
    def _initialise(cls, cache_dir=None):
        cls._isin_cache = _ISINCache()


class _ISINDBManager:
    _db = None
    _cache_dir = _os.path.join(_ad.user_cache_dir(), "py-yfinance")

    @classmethod
    def get_database(cls):
        if cls._db is None:
            cls._initialise()
        return cls._db

    @classmethod
    def close_db(cls):
        if cls._db is not None:
            try:
                cls._db.close()
            except Exception:
                # Must discard exceptions because Python trying to quit.
                pass


    @classmethod
    def _initialise(cls, cache_dir=None):
        if cache_dir is not None:
            cls._cache_dir = cache_dir

        if not _os.path.isdir(cls._cache_dir):
            try:
                _os.makedirs(cls._cache_dir)
            except OSError as err:
                raise _ISINCacheException(f"Error creating ISINCache folder: '{cls._cache_dir}' reason: {err}")
        elif not (_os.access(cls._cache_dir, _os.R_OK) and _os.access(cls._cache_dir, _os.W_OK)):
            raise _ISINCacheException(f"Cannot read and write in ISINCache folder: '{cls._cache_dir}'")

        cls._db = _peewee.SqliteDatabase(
            _os.path.join(cls._cache_dir, 'isin-tkr.db'),
            pragmas={'journal_mode': 'wal', 'cache_size': -64}
        )

    @classmethod
    def set_location(cls, new_cache_dir):
        if cls._db is not None:
            cls._db.close()
            cls._db = None
        cls._cache_dir = new_cache_dir

    @classmethod
    def get_location(cls):
        return cls._cache_dir

# close DB when Python exists
_atexit.register(_ISINDBManager.close_db)


isin_db_proxy = _peewee.Proxy()
class _ISIN_KV(_peewee.Model):
    key = _peewee.CharField(primary_key=True)
    value = _peewee.CharField(null=True)
    created_at = _peewee.DateTimeField(default=_dt.datetime.now)
    
    class Meta:
        database = isin_db_proxy
        without_rowid = True


class _ISINCache:
    def __init__(self):
        self.initialised = -1
        self.db = None
        self.dummy = False

    def get_db(self):
        if self.db is not None:
            return self.db

        try:
            self.db = _ISINDBManager.get_database()
        except _ISINCacheException as err:
            get_yf_logger().info(f"Failed to create ISINCache, reason: {err}. "
                                 "ISINCache will not be used. "
                                 "Tip: You can direct cache to use a different location with 'set_isin_cache_location(mylocation)'")
            self.dummy = True
            return None
        return self.db

    def initialise(self):
        _initialise_retrying_locked(self)

    def _initialise(self):
        if self.initialised != -1:
            return

        db = self.get_db()
        if db is None:
            self.initialised = 0  # failure
            return

        db.connect()
        isin_db_proxy.initialize(db)
        try:
            db.create_tables([_ISIN_KV])
        except _peewee.OperationalError as e:
            if 'WITHOUT' in str(e):
                _ISIN_KV._meta.without_rowid = False
                db.create_tables([_ISIN_KV])
            else:
                raise
        self.initialised = 1  # success

    def lookup(self, key):
        if self.dummy:
            return None

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return None

        try:
            return _ISIN_KV.get(_ISIN_KV.key == key).value
        except _ISIN_KV.DoesNotExist:
            return None

    def store(self, key, value):
        if self.dummy:
            return

        if self.initialised == -1:
            self.initialise()

        if self.initialised == 0:  # failure
            return

        db = self.get_db()
        if db is None:
            return
        if value is None:
            q = _ISIN_KV.delete().where(_ISIN_KV.key == key)
            q.execute()
            return

        # Remove existing rows with same value that are older than 1 week
        one_week_ago = _dt.datetime.now() - _dt.timedelta(weeks=1)
        old_rows_query = _ISIN_KV.delete().where(
            (_ISIN_KV.value == value) &
            (_ISIN_KV.created_at < one_week_ago)
        )
        old_rows_query.execute()

        # Check for the key first instead of inserting and catching
        # IntegrityError, for the same reason as in _TzCache.store().
        old_value = self.lookup(key)
        if old_value == value:
            return
        if old_value is not None:
            get_yf_logger().debug(f"Value for key {key} changed from {old_value} to {value}.")
        _ISIN_KV.replace(key=key, value=value, created_at=_dt.datetime.now()).execute()


def get_isin_cache():
    return _ISINCacheManager.get_isin_cache()


def _initialise_retrying_locked(cache):
    """Processes started together race to create the cache file, and SQLite
    answers the losers with 'database is locked' at once, without waiting for
    the timeout. That is retried. Any other error, or a database still locked
    after the retries, is raised as before."""
    attempts = 10
    for attempt in range(1, attempts + 1):
        try:
            cache._initialise()
            return
        except _peewee.OperationalError as e:
            if 'locked' not in str(e) or attempt == attempts:
                raise
            try:
                cache.db.close()
            except Exception:
                pass
            _time.sleep(0.05 * attempt)


# --------------
# Utils
# --------------

def set_cache_location(cache_dir: str):
    """
    Sets the path to create the "py-yfinance" cache folder in.
    Useful if the default folder returned by "appdir.user_cache_dir()" is not writable.
    Must be called before cache is used (that is, before fetching tickers).
    :param cache_dir: Path to use for caches
    :return: None
    """
    _TzDBManager.set_location(cache_dir)
    _CookieDBManager.set_location(cache_dir)
    _ISINDBManager.set_location(cache_dir)

def set_tz_cache_location(cache_dir: str):
    set_cache_location(cache_dir)

