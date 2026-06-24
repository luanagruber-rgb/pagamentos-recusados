from __future__ import annotations

from pyspark.sql import DataFrame

from config.settings import CatalogEntry
from data_io.base import DataReader


class DummyReader(DataReader):
    @property
    def format_name(self) -> str:
        return "dummy"

    @property
    def file_extension(self) -> str:
        return "json"

    def read(self, source: CatalogEntry) -> DataFrame:
        raise NotImplementedError


def test_build_path_glob_filter_uses_gzip_suffix() -> None:
    reader = DummyReader()
    source = CatalogEntry(path="data/input", format="json", compression="gzip")

    assert reader._build_path_glob_filter(source) == "*.json.gz"


def test_build_path_glob_filter_uses_plain_extension_when_no_compression() -> None:
    reader = DummyReader()
    source = CatalogEntry(path="data/input", format="json", compression=None)

    assert reader._build_path_glob_filter(source) == "*.json"


def test_normalize_compression_accepts_gz_alias() -> None:
    reader = DummyReader()

    assert reader._normalize_compression("gz") == "gzip"
