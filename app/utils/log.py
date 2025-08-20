import os
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path

# Lee configuración desde ENV (con defaults)
_LOG_DIR = Path(os.getenv("LOG_DIR", "./logs"))
_LOG_FILE = os.getenv("LOG_FILE", "app.log")
_LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

_FMT = "%(asctime)s - %(levelname)s - %(name)s - %(message)s"
_DATEFMT = "%Y-%m-%d %H:%M:%S"

def _ensure_dir():
    try:
        _LOG_DIR.mkdir(parents=True, exist_ok=True)
    except Exception:
        # Si no se puede crear, no levantamos excepción para no tumbar la app.
        pass

def get_logger(name: str = "app_logger") -> logging.Logger:
    """
    Crea (o reutiliza) un logger que escribe SOLO a archivo con rotación.
    - Crea la carpeta LOG_DIR si no existe.
    - NO agrega handler de consola.
    - Evita duplicar handlers.
    ENV:
      LOG_DIR (default ./logs)
      LOG_FILE (default app.log)
      LOG_LEVEL (default INFO)
    """
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger  # Ya configurado

    _ensure_dir()
    logger.setLevel(_LOG_LEVEL)

    file_path = _LOG_DIR / _LOG_FILE
    fh = RotatingFileHandler(
        file_path,
        maxBytes=5 * 1024 * 1024,  # 5 MiB
        backupCount=5,
        encoding="utf-8"
    )
    formatter = logging.Formatter(_FMT, datefmt=_DATEFMT)
    fh.setFormatter(formatter)
    fh.setLevel(_LOG_LEVEL)
    logger.addHandler(fh)

    # No propagar a raíz (evita duplicados si root tiene handlers)
    logger.propagate = False
    return logger

