from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass(frozen=True)
class SparkConfig:
    app_name: str
    master: str
    config: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class CatalogEntry:
    path: str
    format: str
    compression: str | None = None
    options: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class OutputEntry:
    path: str
    format: str
    mode: str
    options: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class BusinessFilters:
    ano_referencia: int
    status_recusado: bool
    fraude_legitima: bool


@dataclass(frozen=True)
class BusinessColumns:
    join_key: str
    data_pedido: str
    forma_pagamento: str
    uf: str


@dataclass(frozen=True)
class CalculationColumns:
    column_a: str
    column_b: str


class Settings:
    def __init__(self, settings_path: str | Path) -> None:
        self._settings_path = Path(settings_path)
        self._raw_settings: dict[str, Any] = self._load_yaml()
        self._validate()

    @property
    def spark(self) -> SparkConfig:
        spark = self._raw_settings["spark"]
        return SparkConfig(
            app_name=str(spark["app_name"]),
            master=str(spark["master"]),
            config={str(key): str(value) for key, value in spark.get("config", {}).items()},
        )

    @property
    def catalog(self) -> dict[str, CatalogEntry]:
        catalog: dict[str, CatalogEntry] = {}
        for name, values in self._raw_settings["catalog"].items():
            catalog[name] = CatalogEntry(
                path=str(Path(__file__).resolve().parents[2] / str(values["path"])),
                format=str(values["format"]).lower(),
                compression=(
                    str(values["compression"]).lower()
                    if values.get("compression") is not None
                    else None
                ),
                options={str(key): str(value) for key, value in values.get("options", {}).items()},
            )
        return catalog

    @property
    def output(self) -> dict[str, OutputEntry]:
        outputs: dict[str, OutputEntry] = {}
        for name, values in self._raw_settings["output"].items():
            outputs[name] = OutputEntry(
                path=str(Path(__file__).resolve().parents[2] / str(values["path"])),
                format=str(values["format"]).lower(),
                mode=str(values["mode"]),
                options={str(key): str(value) for key, value in values.get("options", {}).items()},
            )
        return outputs

    @property
    def filters(self) -> BusinessFilters:
        filters = self._raw_settings["business"]["filters"]
        return BusinessFilters(
            ano_referencia=int(filters["ano_referencia"]),
            status_recusado=bool(filters["status_recusado"]),
            fraude_legitima=bool(filters["fraude_legitima"]),
        )

    @property
    def columns(self) -> BusinessColumns:
        columns = self._raw_settings["business"]["columns"]
        return BusinessColumns(
            join_key=str(columns["join_key"]),
            data_pedido=str(columns["data_pedido"]),
            forma_pagamento=str(columns["forma_pagamento"]),
            uf=str(columns["uf"]),
        )

    @property
    def valor_total_columns(self) -> CalculationColumns:
        calculation = self._raw_settings["business"]["calculations"]["valor_total"]
        return CalculationColumns(
            column_a=str(calculation["column_a"]),
            column_b=str(calculation["column_b"]),
        )

    @property
    def settings_path(self) -> Path:
        return self._settings_path

    def _load_yaml(self) -> dict[str, Any]:
        if not self._settings_path.exists():
            raise FileNotFoundError(
                f"Arquivo de configuracao nao encontrado: {self._settings_path}"
            )

        with self._settings_path.open("r", encoding="utf-8") as file:
            loaded = yaml.safe_load(file)

        if not isinstance(loaded, dict):
            raise ValueError("O arquivo de configuracao deve conter um objeto YAML valido.")
        return loaded

    def _validate(self) -> None:
        required_sections = ["spark", "catalog", "output", "business"]
        for section in required_sections:
            if section not in self._raw_settings:
                raise ValueError(f"Secao obrigatoria ausente na configuracao: {section}")

        if "pagamentos_bronze" not in self._raw_settings["catalog"]:
            raise ValueError("Catalogo deve conter a entrada 'pagamentos_bronze'.")
        if "pedidos_bronze" not in self._raw_settings["catalog"]:
            raise ValueError("Catalogo deve conter a entrada 'pedidos_bronze'.")
        if "relatorio_pagamentos_recusados" not in self._raw_settings["output"]:
            raise ValueError("Output deve conter a entrada 'relatorio_pagamentos_recusados'.")
