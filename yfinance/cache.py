import peewee as _peewee
from threading import Lock
from typing import Generic, Optional, TypeVar
import os as _os
import platformdirs as _ad
import atexit as _atexit
import datetime as _dt
import io as _io
import json as _json
import pickle as _pkl
from http.cookiejar import Cookie as _Cookie

from .utils import get_yf_logger

_DEFAULT_CACHE_DIR = _os.path.join(_ad.user_cache_dir(), "py-yfinance")
_cache_init_lock = Lock()


def _restrict_default_folder(cache_dir):
    """Make an existing default cache folder readable by its owner only.

    Any other folder may hold other files or be shared on purpose, so these keep
    their mode: one set with set_cache_location(), the target of a symbolic link,
    and one owned by another user, which root could change as well.
    """
    if _os.name != 'posix':
        return
    path = _os.path.abspath(cache_dir)
    if path != _os.path.abspath(_DEFAULT_CACHE_DIR):
        return
    try:
        # Check and change the same open folder, so it cannot be swapped between.
        fd = _os.open(path, _os.O_RDONLY | _os.O_DIRECTORY | _os.O_NOFOLLOW)
    except OSError:
        # A symbolic link, or not readable.
        return
    try:
        info = _os.fstat(fd)
        if info.st_uid == _os.geteuid() and info.st_mode & 0o077:
            _os.fchmod(fd, 0o700)
    except OSError:
        # A file system without modes: the folder stays as it is.
        pass
    finally:
        _os.close(fd)


class _CacheException(Exception):
    pass


_C = TypeVar("_C", bound="_Cache")


class _CacheManager(Generic[_C]):
    _cache: Optional[_C] = None
    _cache_cls: type[_C]

    @classmethod
    def get_cache(cls):
        if cls._cache is None:
            with _cache_init_lock:
                if cls._cache is None:
                    cls._cache = cls._cache_cls()
        return cls._cache


class _DBManager:
    label: str
    _filename: str
    _db = None
    _cache_dir = _DEFAULT_CACHE_DIR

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
                # Ignore errors during interpreter shutdown.
                pass

    @classmethod
    def _initialise(cls):
        # The caches have separate locks but share a directory.
        with _cache_init_lock:
            if not _os.path.isdir(cls._cache_dir):
                try:
                    _os.makedirs(cls._cache_dir, mode=0o700, exist_ok=True)
                except OSError as err:
                    raise _CacheException(f"Error creating {cls.label} folder: '{cls._cache_dir}' reason: {err}")
            elif not (_os.access(cls._cache_dir, _os.R_OK) and _os.access(cls._cache_dir, _os.W_OK)):
                raise _CacheException(f"Cannot read and write in {cls.label} folder: '{cls._cache_dir}'")
            else:
                _restrict_default_folder(cls._cache_dir)

        # One connection shared by all threads and closed at exit; _Cache
        # serialises access to it. peewee's default opens a connection per
        # thread and never closes it, so every thread of a threaded download
        # left the database files open until the next garbage collection.
        cls._db = _peewee.SqliteDatabase(
            _os.path.join(cls._cache_dir, cls._filename),
            thread_safe=False,
            check_same_thread=False,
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


class _TzDBManager(_DBManager):
    label = "TzCache"
    _filename = "tkr-tz.db"

    @classmethod
    def _initialise(cls):
        super()._initialise()
        old_cache_file_path = _os.path.join(cls._cache_dir, "tkr-tz.csv")
        if _os.path.isfile(old_cache_file_path):
            _os.remove(old_cache_file_path)


class _CookieDBManager(_DBManager):
    label = "CookieCache"
    _filename = "cookies.db"


class _ISINDBManager(_DBManager):
    label = "ISINCache"
    _filename = "isin-tkr.db"


_DB_MANAGERS = (_TzDBManager, _CookieDBManager, _ISINDBManager)
for _manager in _DB_MANAGERS:
    _atexit.register(_manager.close_db)


class _Cache:
    _db_manager: type[_DBManager]
    _model: type[_peewee.Model]

    def __init__(self):
        self.initialised = -1  # -1: not attempted, 0: failed, 1: ready
        self.db = None
        self._lock = Lock()

    @property
    def dummy(self):
        return self.initialised == 0

    def get_db(self):
        if self.db is not None:
            return self.db

        try:
            self.db = self._db_manager.get_database()
        except _CacheException as err:
            label = self._db_manager.label
            get_yf_logger().info(f"Failed to create {label}, reason: {err}. "
                                 f"{label} will not be used. "
                                 "Tip: You can direct cache to use a different location with 'set_tz_cache_location(mylocation)'")
            self.initialised = 0
        return self.db

    def initialise(self):
        if self.initialised != -1:
            return

        db = self.get_db()
        if db is None:
            return

        db.connect(reuse_if_open=True)
        self._model._meta.database.initialize(db)
        try:
            db.create_tables([self._model])
        except _peewee.OperationalError as e:
            if 'WITHOUT' not in str(e):
                raise
            self._model._meta.without_rowid = False
            db.create_tables([self._model])
        self.initialised = 1

    def lookup(self, key):
        with self._lock:
            self.initialise()
            if self.db is None:
                return None
            return self._lookup(self.db, key)

    def store(self, key, value):
        with self._lock:
            self.initialise()
            if self.db is None:
                return
            self._store(self.db, key, value)

    def _lookup(self, db, key):
        raise NotImplementedError

    def _store(self, db, key, value):
        raise NotImplementedError


class _KVCache(_Cache):
    _model: "type[_TZ_KV] | type[_ISIN_KV]"

    def _lookup(self, db, key):
        try:
            return self._model.get(self._model.key == key).value
        except self._model.DoesNotExist:
            return None

    def _store(self, db, key, value):
        if value is None:
            self._model.delete().where(self._model.key == key).execute()
            return
        self._replace(key, value)

    def _replace(self, key, value):
        # Check for the key first instead of inserting and catching
        # IntegrityError: on Python 3.11 with peewee 3.16 the failed insert
        # keeps the database file open until the next garbage collection.
        old_value = self._lookup(self.db, key)
        if old_value == value:
            return
        if old_value is not None:
            get_yf_logger().debug(f"Value for key {key} changed from {old_value} to {value}.")
        self._model.replace(key=key, value=value).execute()


# --------------
# TimeZone cache
# --------------

tz_db_proxy = _peewee.Proxy()


class _TZ_KV(_peewee.Model):
    key = _peewee.CharField(primary_key=True)
    value = _peewee.CharField(null=True)

    class Meta:
        database = tz_db_proxy
        without_rowid = True


class _TzCache(_KVCache):
    _db_manager = _TzDBManager
    _model = _TZ_KV


class _TzCacheManager(_CacheManager[_TzCache]):
    _cache_cls = _TzCache


def get_tz_cache():
    return _TzCacheManager.get_cache()


# --------------
# Cookie cache
# --------------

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


class _CookieCache(_Cache):
    _db_manager = _CookieDBManager
    _model = _CookieSchema

    # Keep the cookie cache's own parameter names for keyword callers.
    def lookup(self, strategy):
        return super().lookup(strategy)

    def store(self, strategy, cookie):
        super().store(strategy, cookie)

    def _lookup(self, db, strategy):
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
                with db.atomic():
                    _CookieSchema.delete().where(_CookieSchema.strategy == strategy).execute()
                    _CookieSchema.replace(strategy=json_key, fetch_date=data.fetch_date,
                                          cookie_bytes=_cookies_to_json(cookie)).execute()
                get_yf_logger().debug("Moved JSON cookie out of the legacy cache row")
            except Exception as e:
                get_yf_logger().debug(f"Failed to move JSON cookie out of the legacy cache row: {e}")
        return {'cookie':cookie, 'age':_dt.datetime.now()-data.fetch_date}

    def _store(self, db, strategy, cookie):
        # Only the JSON row is written; see _lookup() for why the row named
        # just `strategy` is left alone.
        json_key = strategy + _COOKIE_JSON_SUFFIX
        _CookieSchema.delete().where(_CookieSchema.strategy == json_key).execute()
        if cookie is None:
            return
        with db.atomic():
            cookie_json = _cookies_to_json(cookie)
            _CookieSchema.insert(strategy=json_key, cookie_bytes=cookie_json).execute()


class _CookieCacheManager(_CacheManager[_CookieCache]):
    _cache_cls = _CookieCache


def get_cookie_cache():
    return _CookieCacheManager.get_cache()


# --------------
# ISIN cache
# --------------

isin_db_proxy = _peewee.Proxy()


class _ISIN_KV(_peewee.Model):
    key = _peewee.CharField(primary_key=True)
    value = _peewee.CharField(null=True)
    created_at = _peewee.DateTimeField(default=_dt.datetime.now)
    
    class Meta:
        database = isin_db_proxy
        without_rowid = True


class _ISINCache(_KVCache):
    _db_manager = _ISINDBManager
    _model = _ISIN_KV

    def _replace(self, key, value):
        # Remove existing rows with the same value that are older than one week.
        one_week_ago = _dt.datetime.now() - _dt.timedelta(weeks=1)
        _ISIN_KV.delete().where(
            (_ISIN_KV.value == value) &
            (_ISIN_KV.created_at < one_week_ago)
        ).execute()
        super()._replace(key, value)


class _ISINCacheManager(_CacheManager[_ISINCache]):
    _cache_cls = _ISINCache


def get_isin_cache():
    return _ISINCacheManager.get_cache()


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
    for manager in _DB_MANAGERS:
        manager.set_location(cache_dir)


def set_tz_cache_location(cache_dir: str):
    set_cache_location(cache_dir)

