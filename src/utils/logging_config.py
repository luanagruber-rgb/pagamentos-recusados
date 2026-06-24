import logging


def configurar_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[
            logging.FileHandler("dataeng-pyspark-poo.log"),
            logging.StreamHandler(),
        ],
        force=True,
    )

    logging.info("Logging configurado.")
