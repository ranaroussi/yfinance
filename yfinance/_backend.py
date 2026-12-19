"""DataFrame backend dispatch.

Strategy: yfinance pipelines are pandas-native end-to-end. Polars
support is implemented as a thin output adapter — when
``YfConfig.dataframe.backend == "polars"`` we convert the pandas
DataFrame (or Series) at the public-API boundary via
``df_to_backend`` / ``series_to_backend``. There is **one** code path
internally; polars is never used to build or transform frames.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Union

import pandas as pd

from .config import YfConfig

if TYPE_CHECKING:
    import polars as pl  # noqa: F401

# Public return-type aliases for methods whose runtime type depends on
# ``YfConfig.dataframe.backend``. Quote the optional polars type so
# nothing is imported at runtime when the optional dep is absent.
DataFrameLike = Union[pd.DataFrame, "pl.DataFrame"]
SeriesLike = Union[pd.Series, DataFrameLike]


def current_backend() -> str:
    """Active dataframe backend: ``"pandas"`` (default) or ``"polars"``."""
    return YfConfig.dataframe.backend or "pandas"


def _polars():
    """Lazy-import polars. Raises a clear error if the user opted into
    ``polars`` without installing the optional dependency."""
    try:
        import polars as pl
    except ImportError as e:
        raise ImportError(
            "polars backend requires the optional dependency. "
            "Install with: pip install yfinance[polars]"
        ) from e
    return pl


def df_to_backend(df: pd.DataFrame | None, *, index_as_column: str | None = None,
                  backend: str | None = None) -> Any:
    """Convert a pandas DataFrame to the active backend at an output
    boundary. Polars has no row index concept, so the pandas index becomes
    a column: ``index_as_column`` overrides its name, otherwise the existing
    index name (or ``"index"``) is kept. A default unnamed RangeIndex carries
    no data and is dropped. Download columns become one row per timestamp
    and ticker. Pass-through for pandas.
    """
    if df is None or (backend or current_backend()) == "pandas":
        return df
    pl = _polars()
    if df.shape == (0, 0) and df.index.name is None and index_as_column is None:
        return pl.DataFrame()
    if isinstance(df.columns, pd.MultiIndex) and "Ticker" in df.columns.names:
        tickers = df.columns.get_level_values("Ticker").unique()
        df = pd.concat(
            [df.xs(ticker, axis=1, level="Ticker") for ticker in tickers],
            keys=tickers, names=["Ticker"],
        ).dropna(how="all")
        if len(tickers) == 1:
            # A single-frame concat can still share buffers under copy-on-write.
            df = df.copy()
        df.reset_index(level="Ticker", inplace=True)
        df.sort_index(kind="mergesort", inplace=True)
    else:
        # Polars can retain NumPy buffers after pandas releases its copy-on-write references.
        df = df.copy()
    if not (len(df.columns) and isinstance(df.index, pd.RangeIndex) and df.index.name is None):
        if index_as_column is not None and df.index.nlevels == 1:
            df.index = df.index.rename(index_as_column)
        if not (df.empty and df.index.name in df.columns):
            df.reset_index(inplace=True)
    if not all(isinstance(c, str) for c in df.columns):
        df.columns = df.columns.map(str)
    nulls = {c: pl.Null for c, dtype in df.dtypes.items()
             if pd.api.types.is_object_dtype(dtype) and df[c].first_valid_index() is None}
    return pl.from_pandas(df, schema_overrides=nulls)


def series_to_backend(s: pd.Series | pd.DataFrame | None, *, index_as_column: str | None = None,
                      value_name: str | None = None) -> Any:
    """Convert a pandas Series to the active backend. Polars Series have
    no index, so the result is a two-column frame
    ``(index_as_column, value_name)`` when ``index_as_column`` is given.
    Some getters return a DataFrame instead (e.g. dividends paid in several
    currencies carry a ``currency`` column): those go through df_to_backend.
    Pass-through for pandas backend.
    """
    backend = current_backend()
    if s is None or backend == "pandas":
        return s
    if isinstance(s, pd.DataFrame):
        return df_to_backend(s, index_as_column=index_as_column, backend=backend)
    if s.empty and pd.api.types.is_object_dtype(s.dtype):
        s = s.astype(float)
    df = s.to_frame().copy()
    if index_as_column is not None:
        if s.empty and not isinstance(s.index, pd.DatetimeIndex):
            df.index = pd.DatetimeIndex([])
        df.reset_index(inplace=True)
        df.columns = [index_as_column, df.columns[-1] if value_name is None else value_name]
    return _polars().from_pandas(df)
