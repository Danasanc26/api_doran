# app/services/report.py
from __future__ import annotations

import os
from typing import Dict, Any
from asyncio_mqtt import Client
from app.utils.log import get_logger
from .mqtt import request_and_wait_ack

logger = get_logger("services.report")

# Exporta TIMEOUT_S para que main y __init__ puedan importarlo
TIMEOUT_S: float = float(os.getenv("ACK_TIMEOUT_S", "5.0"))

async def do_report_menu(
    mqtt: Client,
    bal_id: str,
    rid: str,
    menu: str,
    *,
    timeout_s: float | None = None,
) -> Dict[str, Any]:
    """
    cmd=report, payload={ "category":"menu", "value": "<menu>" }
    """
    payload = {"category": "menu", "value": str(menu)}
    ack = await request_and_wait_ack(
        mqtt, bal_id, rid, cmd="report", payload=payload, timeout_s=timeout_s
    )
    logger.info("[%s] report_menu OK (rid=%s, menu=%s)", bal_id, rid, menu)
    return ack

async def do_report_rcp(
    mqtt: Client,
    bal_id: str,
    rid: str,
    value: str,
    *,
    timeout_s: float | None = None,
) -> Dict[str, Any]:
    """
    cmd=report, payload={ "category":"rcp", "value": "<RCP>" }
    Ejemplos de value: "W", "U", "Z", "RV", "^R", "^RP", ...
    """
    payload = {"category": "rcp", "value": str(value)}
    ack = await request_and_wait_ack(
        mqtt, bal_id, rid, cmd="report", payload=payload, timeout_s=timeout_s
    )
    logger.info("[%s] report_rcp OK (rid=%s, value=%s)", bal_id, rid, value)
    return ack
