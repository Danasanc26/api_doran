# app/services/relay.py
import os, json, asyncio, time
from typing import Dict, Any
from asyncio_mqtt import Client, MqttError

TIMEOUT_S = float(os.getenv("ACK_TIMEOUT_S", "5.0"))

def _cmd_topic(bid: str) -> str: return f"doran/{bid}/cmd"
def _ack_topic(bid: str) -> str: return f"doran/{bid}/ack"

async def send_relay_cmd(mqtt: Client, id_balanza: str, rid: str, state: int) -> None:
    if mqtt is None:
        raise MqttError("MQTT client is None")
    payload = {"rid": rid, "cmd": "relay", "payload": {"state": int(state)}}
    await mqtt.publish(_cmd_topic(id_balanza), json.dumps(payload), qos=1, retain=False)

async def wait_relay_ack(mqtt: Client, id_balanza: str, rid: str) -> Dict[str, Any]:
    if mqtt is None:
        raise MqttError("MQTT client is None")
    topic = _ack_topic(id_balanza)
    deadline = time.monotonic() + TIMEOUT_S
    async with mqtt.filtered_messages(topic) as messages:
        await mqtt.subscribe(topic, qos=1)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise asyncio.TimeoutError()
            msg = await asyncio.wait_for(messages.__anext__(), timeout=remaining)
            if getattr(msg, "retain", False):
                continue
            try:
                ack = json.loads(msg.payload.decode())
            except Exception:
                continue
            if ack.get("rid") != rid:
                continue
            if not ack.get("ok", False):
                raise RuntimeError(f"ACK ok=false para {id_balanza}")
            # si tu firmware usa data.relay, valida aquí si quieres
            return ack

