from __future__ import annotations

import logging
import os
import shutil

from pyspark.sql import SparkSession

from config.settings import Settings

logger = logging.getLogger(__name__)


class SparkSessionManager:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._session: SparkSession | None = None

    def get_session(self) -> SparkSession:
        if self._session is None:
            self._ensure_java_available()
            logger.info("Criando SparkSession")
            builder = SparkSession.builder.appName(self._settings.spark.app_name).master(
                self._settings.spark.master
            )
            for key, value in self._settings.spark.config.items():
                builder = builder.config(key, value)
            self._session = builder.getOrCreate()
        return self._session

    def stop_session(self) -> None:
        if self._session is not None:
            logger.info("Encerrando SparkSession")
            self._session.stop()
            self._session = None

    def _ensure_java_available(self) -> None:
        java_home = os.environ.get("JAVA_HOME")
        java_executable = shutil.which("java")
        if java_home or java_executable:
            return

        message = (
            "Java nao encontrado. Instale o Java e configure JAVA_HOME para executar o PySpark."
        )
        logger.error(message)
        raise EnvironmentError(message)
