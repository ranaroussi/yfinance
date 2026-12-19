******
Config
******

`yfinance` has a new global config for sharing common values:

.. code-block:: python

  >>> import yfinance as yf
  >>> yf.config
  {
    "network": {
      "proxy": null,
      "retries": 0
    },
    "debug": {
      "hide_exceptions": true,
      "logging": false
    }
  }
  >>> yf.config.network
  {
    "proxy": null,
    "retries": 0
  }


Network
-------

* **proxy** - Set proxy for all yfinance data fetches.

  .. code-block:: python

     yf.config.network.proxy = "PROXY_SERVER"

* **retries** - Configure automatic retry for transient network errors. The retry mechanism uses exponential backoff (1s, 2s, 4s...).

  .. code-block:: python

     yf.config.network.retries = 2

Debug
-----

* **hide_exceptions** - Set to `False` to stop yfinance hiding exceptions.

  .. code-block:: python

     yf.config.debug.hide_exceptions = False

* **logging** - Set to `True` to enable verbose debug logging.

  .. code-block:: python

     yf.config.debug.logging = True

DataFrame
---------

* **backend** - Use ``"pandas"`` (default) or ``"polars"`` (requires the ``polars`` extra).

  .. code-block:: python

     yf.config.dataframe.backend = "polars"

  With Polars, the index becomes a column, except for the default unnamed
  ``RangeIndex``, which is dropped. Series become two-column DataFrames.
  ``download()`` returns long-form data with a ``Ticker`` column and one
  row per timestamp and ticker. Fetching and conversion are eager; call
  ``.lazy()`` on a returned DataFrame to start a lazy query.
  For ``option_chain(tz=...)``, use an IANA name like ``Asia/Kolkata`` instead of a fixed offset like ``+05:30``.

Locale
------

Localized fields (``longName``, ``shortName``, ...) follow
``yf.config.locale``. The default is ``en-US`` / ``US``. Switch the Yahoo
locale once at session start and every subsequent v7 / v10 endpoint call
(``Ticker.info``, ``Ticker.fast_info``, ``Ticker.calendar``,
``earnings_dates``, ...) inherits it:

.. code-block:: python

   import yfinance as yf
   yf.config.locale.lang = "zh-Hant-HK"
   yf.config.locale.region = "HK"
   yf.Ticker("1810.HK").info["longName"]   # → '小米集團－Ｗ'

   yf.config.locale.lang = "ja-JP"
   yf.config.locale.region = "JP"
   yf.Ticker("7203.T").info["longName"]    # → 'トヨタ自動車'

Yahoo only returns translated values for tickers natively listed in that
locale; ``Ticker("AAPL")`` keeps returning ``"Apple Inc."`` under
``ja-JP``.
