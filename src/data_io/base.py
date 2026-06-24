from __future__ import annotations

from abc import ABC, abstractmethod

from pyspark.sql import DataFrame, DataFrameReader

from config.settings import CatalogEntry


class DataReader(ABC):
    @property
    @abstractmethod
    def format_name(self) -> str:
        """Returns the handled input format."""

    @property
    @abstractmethod
    def file_extension(self) -> str:
        """Returns the handled file extension."""

    @abstractmethod
    def read(self, source: CatalogEntry) -> DataFrame:
        """Reads a dataframe from the configured source."""

    def _configure_reader(self, reader: DataFrameReader, source: CatalogEntry) -> DataFrameReader:
        if source.options:
            reader = reader.options(**source.options)

        path_glob_filter = self._build_path_glob_filter(source)
        if path_glob_filter is not None:
            reader = reader.option("pathGlobFilter", path_glob_filter)

        return reader

    def _build_path_glob_filter(self, source: CatalogEntry) -> str | None:
        normalized_compression = self._normalize_compression(source.compression)
        if normalized_compression == "gzip":
            return f"*.{self.file_extension}.gz"
        if normalized_compression is None:
            return f"*.{self.file_extension}"
        return None

    def _normalize_compression(self, compression: str | None) -> str | None:
        if compression is None:
            return None
        if compression.lower() in {"gzip", "gz"}:
            return "gzip"
        return compression.lower()
