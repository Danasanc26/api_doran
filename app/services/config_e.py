# app/services/config_e.py
from __future__ import annotations

import os
from typing import Dict, Any
from asyncio_mqtt import Client
from app.utils.log import get_logger
from .mqtt import request_and_wait_ack

logger = get_logger("services.config_e")

# Exporta TIMEOUT_S para que main y __init__ puedan importarlo
TIMEOUT_S: float = float(os.getenv("ACK_TIMEOUT_S", "5.0"))

def validate_e_triplet(data: Dict[str, Any]) -> bool:
    """
    Valida que cal_enter, e_ack y cal_exit sean "*".
    """
    return (
        str(data.get("cal_enter", "")) == "*" and
        str(data.get("e_ack", "")) == "*" and
        str(data.get("cal_exit", "")) == "*"
    )

async def do_config_e(
    mqtt: Client,
    bal_id: str,
    rid: str,
    *,
    menu: str,
    data_str: str,
    verify: bool = True,
    timeout_s: float | None = None,
) -> Dict[str, Any]:
    """
    Envía cmd='config' con category='e':
      payload = { "category":"e", "menu": "<m>", "data": "<d>", "verify": true|false }

    Retorna el ACK completo (dict).
    Puede lanzar:
      - asyncio.TimeoutError
      - ValueError (ACK inválido o verificación fallida)
      - MqttError
    """
    payload = {
        "category": "e",
        "menu": str(menu),
        "data": str(data_str),
        "verify": bool(verify)
    }
    ack = await request_and_wait_ack(
        mqtt, bal_id, rid, cmd="config", payload=payload, timeout_s=timeout_s
    )
    data = ack.get("data", {})
    if not validate_e_triplet(data):
        raise ValueError(f"ACK E inválido (tripleta '*'): {data!r}")
    logger.info("[%s] config_e OK (rid=%s, menu=%s)", bal_id, rid, menu)
    return ack
