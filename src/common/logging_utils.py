"""Logger del pipeline. Cada linea lleva el run_id para poder rastrear algunaa ejecucion."""
import logging
import sys


def obtener_logger(nombre: str, run_id: str | None = None) -> logging.LoggerAdapter:
    logger = logging.getLogger(nombre)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(
            "%(asctime)s | %(levelname)s | %(name)s | run_id=%(run_id)s | %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
        logger.propagate = False
    return logging.LoggerAdapter(logger, {"run_id": run_id or "-"})
