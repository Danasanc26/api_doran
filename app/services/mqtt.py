# app/services/mqtt.py
from __future__ import annotations

import os, json, time, asyncio
from typing import Any, Dict, Optional
from asyncio_mqtt import Client, MqttError
from app.utils.log import get_logger

logger = get_logger("services.mqtt")
TIMEOUT_S: float = float(os.getenv("ACK_TIMEOUT_S", "5.0"))

def cmd_topic_for(bal_id: str) -> str: return f"doran/{bal_id}/cmd"
def ack_topic_for(bal_id: str) -> str: return f"doran/{bal_id}/ack"

def build_cmd_message(rid: str, cmd: str, payload: Dict[str, Any]) -> str:
    return json.dumps({"rid": rid, "cmd": cmd, "payload": payload})

async def request_and_wait_ack(
    mqtt: Client,
    bal_id: str,
    rid: str,
    cmd: str,
    payload: Dict[str, Any],
    *,
    timeout_s: Optional[float] = None,
    qos: int = 1,
    retain: bool = False,
) -> Dict[str, Any]:
    """
    Suscribe a doran/{id}/ack, publica a doran/{id}/cmd y espera un ACK ok=true con rid coincidente.
    Compatible con asyncio-mqtt (filtered_messages) y aiomqtt (messages).
    """
    if mqtt is None:
        raise RuntimeError("MQTT client no inicializado")

    ack_topic = ack_topic_for(bal_id)
    cmd_topic = cmd_topic_for(bal_id)
    message   = build_cmd_message(rid, cmd, payload)
    wait_s    = float(timeout_s or TIMEOUT_S)

    # ¿La API nueva está disponible?
    use_messages_api = hasattr(mqtt, "messages")

    deadline = time.monotonic() + wait_s
    try:
        if use_messages_api:
            # API moderna: messages() + topic.matches()
            async with mqtt.messages() as msgs:
                await mqtt.subscribe(ack_topic, qos=qos)
                await mqtt.publish(cmd_topic, message, qos=qos, retain=retain)
                logger.info("[%s] cmd=%s publicado (rid=%s)", bal_id, cmd, rid)

                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise asyncio.TimeoutError(f"timeout esperando ACK de {bal_id} ({wait_s}s)")
                    msg = await asyncio.wait_for(msgs.__anext__(), timeout=remaining)

                    # Filtro de tópico (aiomqtt expone Topic con .matches(); en asyncio-mqtt topic es str)
                    topic_ok = getattr(msg.topic, "matches", None)
                    if callable(topic_ok):
                        if not msg.topic.matches(ack_topic):
                            continue
                    else:
                        if str(getattr(msg, "topic", "")) != ack_topic:
                            continue

                    if getattr(msg, "retain", False):
                        logger.debug("[%s] descartado ACK retained", bal_id)
                        continue

                    try:
                        ack = json.loads(msg.payload.decode())
                    except Exception:
                        logger.debug("[%s] mensaje no-JSON descartado", bal_id)
                        continue

                    if ack.get("rid") != rid:
                        logger.debug("[%s] ACK rid distinto (%s)", bal_id, ack.get("rid"))
                        continue

                    if not ack.get("ok", False):
                        raise ValueError(f"ACK ok=false de {bal_id}")

                    if "data" not in ack:
                        raise ValueError(f"ACK sin 'data' de {bal_id}")

                    return ack

        else:
            # API legacy: filtered_messages() (deprecándose)
            async with mqtt.filtered_messages(ack_topic) as msgs:
                await mqtt.subscribe(ack_topic, qos=qos)
                await mqtt.publish(cmd_topic, message, qos=qos, retain=retain)
                logger.info("[%s] cmd=%s publicado (rid=%s)", bal_id, cmd, rid)

                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise asyncio.TimeoutError(f"timeout esperando ACK de {bal_id} ({wait_s}s)")
                    msg = await asyncio.wait_for(msgs.__anext__(), timeout=remaining)

                    if getattr(msg, "retain", False):
                        logger.debug("[%s] descartado ACK retained", bal_id)
                        continue

                    try:
                        ack = json.loads(msg.payload.decode())
                    except Exception:
                        logger.debug("[%s] mensaje no-JSON descartado", bal_id)
                        continue

                    if ack.get("rid") != rid:
                        logger.debug("[%s] ACK rid distinto (%s)", bal_id, ack.get("rid"))
                        continue

                    if not ack.get("ok", False):
                        raise ValueError(f"ACK ok=false de {bal_id}")

                    if "data" not in ack:
                        raise ValueError(f"ACK sin 'data' de {bal_id}")

                    return ack

    except asyncio.TimeoutError:
        # Propaga timeout (lo manejas en los endpoints)
        raise
    except MqttError as e:
        # Desconexión o fallo MQTT: propaga para que el endpoint etiquete PUBLISH_FAIL y/o 503 en preflight
        logger.warning("[%s] MqttError en request_and_wait_ack: %r", bal_id, e)
        raise
    except Exception:
        # Errores lógicos/parseo
        raise
