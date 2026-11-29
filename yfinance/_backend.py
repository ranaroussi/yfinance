"""DataFrame backend dispatch.

Strategy: yfinance pipelines are pandas-native end-to-end. Polars
support is implemented as a thin output adapter — when
``YfConfig.dataframe.backend == "polars"`` we convert the pandas
DataFrame (or Series) at the public-API boundary via
``df_to_backend`` / ``series_to_backend``. There is **one** code path
internally; polars is never used to build or transform frames.

This directly answers the maintenance concern raised on PR #2808:
a parallel polars implementation doubles surface area; an output
adapter does not.
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Union

import pandas as pd

from .config import YfConfig

if TYPE_CHECKING:
    import polars as pl  # noqa: F401

# Public return-type aliases for methods whose runtime type depends on
# ``YfConfig.dataframe.backend``. Both polars symbols are quoted so
# nothing is imported at runtime when the optional dep is absent.
DataFrameLike = Union[pd.DataFrame, "pl.DataFrame"]
SeriesLike = Union[pd.Series, "pl.DataFrame"]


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


def empty_df() -> Any:
    """Empty DataFrame in the active backend."""
    if current_backend() == "polars":
        return _polars().DataFrame()
    return pd.DataFrame()


def df_to_backend(df: pd.DataFrame, *, index_as_column: str | None = None) -> Any:
    """Convert a pandas DataFrame to the active backend at an output
    boundary. Polars has no row index concept, so the pandas index becomes
    a column: ``index_as_column`` overrides its name, otherwise the existing
    index name (or ``"index"``) is kept. A default unnamed RangeIndex carries
    no data and is dropped. MultiIndex columns are flattened with ``_``,
    e.g. download()'s ``('Close', 'AAPL')`` -> ``Close_AAPL``.
    Pass-through for pandas.
    """
    if current_backend() == "pandas":
        return df
    pl = _polars()
    if df.empty and len(df.columns) == 0:
        return pl.DataFrame()
    if not (isinstance(df.index, pd.RangeIndex) and df.index.name is None):
        if index_as_column is not None and df.index.nlevels == 1:
            df = df.rename_axis(index_as_column)
        df = df.reset_index()
    if isinstance(df.columns, pd.MultiIndex):
        columns = ["_".join(str(level) for level in col if level != "") for col in df.columns]
    else:
        columns = [str(c) for c in df.columns]
    return pl.from_pandas(df.set_axis(columns, axis=1))


def series_to_backend(s: pd.Series, *, index_as_column: str | None = None, value_name: str | None = None) -> Any:
    """Convert a pandas Series to the active backend. Polars Series have
    no index, so the result is a two-column frame
    ``(index_as_column, value_name)`` when ``index_as_column`` is given.
    Some getters return a DataFrame instead (e.g. dividends paid in several
    currencies carry a ``currency`` column): those go through df_to_backend.
    Pass-through for pandas backend.
    """
    if current_backend() == "pandas":
        return s
    if isinstance(s, pd.DataFrame):
        return df_to_backend(s, index_as_column=index_as_column)
    pl = _polars()
    if index_as_column is not None:
        df = s.reset_index()
        if value_name is not None and df.columns[-1] != value_name:
            df = df.rename(columns={df.columns[-1]: value_name})
        if df.columns[0] != index_as_column:
            df = df.rename(columns={df.columns[0]: index_as_column})
        return pl.from_pandas(df)
    return pl.from_pandas(s.to_frame())
