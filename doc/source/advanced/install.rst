Installation
============

Price repair (``repair=True``) needs ``scipy`` and ``scikit-learn``. They are not installed by default, so install the ``repair`` extra:

.. code-block:: bash

    pip install "yfinance[repair]"

To install without ``curl_cffi`` for requests fallback:

.. code-block:: bash

    pip install --no-deps yfinance
    pip install beautifulsoup4 lxml numpy pandas peewee platformdirs protobuf pytz requests websockets

The second command installs the dependencies listed in ``pyproject.toml``, apart from ``curl_cffi``.
