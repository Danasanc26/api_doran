# app/main.py
import os, socket
import asyncio
import datetime as dt
from uuid import uuid4
from typing import List, Dict, Any
import contextlib
from contextlib import asynccontextmanager
from time import perf_counter

from fastapi import FastAPI, HTTPException, Request
from dotenv import load_dotenv
from motor.motor_asyncio import AsyncIOMotorClient
from asyncio_mqtt import Client, MqttError

from app.utils.log import get_logger
from app.utils.timezone import now_local_iso
from app.schemas import (
    RelayBatchRequest, RelayAckItem,
    ReportMenuBatchRequest, ReportMenuAckItem,
    ReportRcpBatchRequest, ReportRcpAckItem,
    ConfigEBatchRequest, ConfigEAckItem
)

# Servicios (firmas coherentes)
from app.services.relay import send_relay_cmd, wait_relay_ack, TIMEOUT_S as RELAY_TIMEOUT
from app.services.report import do_report_menu, do_report_rcp, TIMEOUT_S as REPORT_TIMEOUT
from app.services.config_e import do_config_e, TIMEOUT_S as E_TIMEOUT

# -----------------------------------------------------------------------------
# Carga .env y logger (sólo a archivo, sin consola)
# -----------------------------------------------------------------------------
load_dotenv()
logger = get_logger("app_logger")

# -----------------------------------------------------------------------------
# Config desde ENV
# -----------------------------------------------------------------------------
MQTT_HOST       = os.getenv("MQTT_HOST")
MQTT_PORT       = int(os.getenv("MQTT_PORT", "1883"))
CLIENT_ID = os.getenv("MQTT_CLIENT_ID", f"api_doran-{socket.gethostname()}-{os.getpid()}")
MQTT_KEEPALIVE  = int(os.getenv("MQTT_KEEPALIVE", "45"))   # 30–60s recomendado

MONGO_URI   = os.getenv("MONGO_URI")
MONGO_DB    = os.getenv("MONGO_DB", "test_db")
COL_REQ     = os.getenv("MONGO_COLLECTION_REQ", "DORAN_REQUESTS")
COL_ACK     = os.getenv("MONGO_COLLECTION_ACK", "DORAN_ACKS")

# Concurrencia en endpoints batch
CONCURRENCY_LIMIT = int(os.getenv("CONCURRENCY_LIMIT", "5"))
ACK_TIMEOUT_MULT  = float(os.getenv("ACK_TIMEOUT_MULT", "1.0"))

# Política de espera cuando no hay MQTT:
WAIT_FOR_MQTT_S          = float(os.getenv("WAIT_FOR_MQTT_S", "8"))
PRE_PUBLISH_TIMEOUT_S    = float(os.getenv("PRE_PUBLISH_TIMEOUT_S", "1.0"))

# Guardian
GUARDIAN_PING_S = int(os.getenv("GUARDIAN_PING_S", "30"))

# Política ACK/NAK para timeouts de equipo (si necesitas variar comportamiento)
ACK_ON_TIMEOUT_AS_NAK = int(os.getenv("ACK_ON_TIMEOUT_AS_NAK", "1"))

# -----------------------------------------------------------------------------
# Helpers MQTT (locales)
# -----------------------------------------------------------------------------
def _new_mqtt_client() -> Client:
    if not MQTT_HOST:
        raise RuntimeError("MQTT_HOST no definido")
    return Client(
        hostname=MQTT_HOST,
        port=MQTT_PORT,
        client_id=CLIENT_ID,
        keepalive=MQTT_KEEPALIVE,
    )

async def _wait_mqtt_or_503(request: Request):
    try:
        if WAIT_FOR_MQTT_S <= 0:
            raise asyncio.TimeoutError()
        await asyncio.wait_for(request.app.state.mqtt_connected.wait(), timeout=WAIT_FOR_MQTT_S)
    except asyncio.TimeoutError:
        raise HTTPException(
            status_code=503,
            detail={
                "code": "MQTT_UNAVAILABLE",
                "message": f"No hay conexión al broker MQTT tras {WAIT_FOR_MQTT_S}s. Intenta más tarde.",
                "mqtt_host": MQTT_HOST,
                "mqtt_port": MQTT_PORT,
            },
            headers={"Retry-After": "10"}
        )

def normalize_ack(value) -> str:
    try:
        s = str(value).strip().upper()
    except Exception:
        return "NAK"
    if s in {"*", "ACK", "1", "OK", "TRUE"}:
        return "*"
    return "NAK"

async def _ensure_mqtt_alive_or_503(request: Request):
    """
    Preflight: publish QoS0 muy rápido. Si falla, marcamos desconectado y 503.
    """
    mqtt = request.app.state.mqtt
    if not mqtt:
        logger.warning("Preflight: mqtt=None. Esperando reconexión breve…")
        await _wait_mqtt_or_503(request)
        mqtt = request.app.state.mqtt

    try:
        await asyncio.wait_for(
            mqtt.publish("status/api", b'{"preflight":1}', qos=0, retain=False),
            timeout=PRE_PUBLISH_TIMEOUT_S
        )
    except Exception as e:
        if getattr(request.app.state, "mqtt_connected", None):
            request.app.state.mqtt_connected.clear()
        logger.error(
            "Preflight: FALLÓ publish de sonda (broker no disponible). err=%s host=%s port=%s",
            e, MQTT_HOST, MQTT_PORT
        )
        raise HTTPException(
            status_code=503,
            detail={
                "code": "MQTT_UNAVAILABLE",
                "message": "Broker MQTT no disponible (preflight falló).",
                "error": str(e),
                "mqtt_host": MQTT_HOST,
                "mqtt_port": MQTT_PORT
            },
            headers={"Retry-After": "10"}
        )

async def _mqtt_guardian(app: FastAPI):
    """
    Mantiene viva la conexión:
      - Autoreconexión con backoff.
      - Ping cada GUARDIAN_PING_S.
      - Si falla ping → desconecta y reintenta.
    """
    backoff = 1
    while True:
        try:
            if not getattr(app.state, "mqtt", None) or not app.state.mqtt_connected.is_set():
                try:
                    client = _new_mqtt_client()
                    logger.info("Guardian: conectando MQTT a %s:%s (client_id=%s)", MQTT_HOST, MQTT_PORT, CLIENT_ID)
                    await client.connect()
                    app.state.mqtt = client
                    app.state.mqtt_connected.set()
                    logger.info("Guardian: conexión MQTT exitosa")
                    backoff = 1
                except MqttError as e:
                    app.state.mqtt = None
                    app.state.mqtt_connected.clear()
                    logger.warning("Guardian: conexión MQTT falló: %s. Reintento en %ss", e, backoff)
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 30)
                    continue

            # Ping
            await asyncio.sleep(GUARDIAN_PING_S)
            try:
                await app.state.mqtt.publish("status/api", b'{"ping":1}', qos=0, retain=False)
            except MqttError as e:
                logger.warning("Guardian: ping falló (%s). Marcando desconectado y reconectando…", e)
                app.state.mqtt_connected.clear()
                with contextlib.suppress(Exception):
                    await app.state.mqtt.disconnect()
                app.state.mqtt = None

        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.exception("Guardian: error inesperado: %s", e)
            await asyncio.sleep(5)

# -----------------------------------------------------------------------------
# App + Mongo + Guardian (lifespan)
# -----------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    if not MONGO_URI:
        raise RuntimeError("MONGO_URI no definido")

    app.state.mqtt = None
    app.state.mqtt_connected = asyncio.Event()
    app.state.mqtt_connected.clear()

    # Mongo
    mongo_client = AsyncIOMotorClient(MONGO_URI)
    app.state.mongo_db = mongo_client[MONGO_DB]
    logger.info("Conectado a MongoDB %s -> DB '%s'", MONGO_URI, MONGO_DB)

    # Guardian
    guardian_task = asyncio.create_task(_mqtt_guardian(app), name="mqtt-guardian")

    try:
        yield
    finally:
        guardian_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await guardian_task
        mongo_client.close()
        try:
            if getattr(app.state, "mqtt", None):
                await app.state.mqtt.disconnect()
                logger.info("Desconectado de MQTT (shutdown)")
        except Exception as e:
            logger.warning("Error al desconectar MQTT en shutdown: %s", e)

app = FastAPI(title="API Doran (batch) — asyncio-mqtt", lifespan=lifespan)

# -----------------------------------------------------------------------------
# Utilidades Mongo
# -----------------------------------------------------------------------------
async def mongo_insert(collection, doc: dict):
    try:
        result = await collection.insert_one(doc)
        logger.debug("Mongo insert _id=%s", result.inserted_id)
    except Exception:
        logger.exception("Error insertando en Mongo")
        raise

# -----------------------------------------------------------------------------
# Endpoints
# -----------------------------------------------------------------------------
@app.get("/health")
async def health(request: Request):
    connected = bool(getattr(request.app.state, "mqtt_connected", None) and request.app.state.mqtt_connected.is_set())
    return {
        "status": "ok",
        "mqtt_host": MQTT_HOST,
        "mqtt_port": MQTT_PORT,
        "mqtt_connected": connected,
    }

# --------------------------- RELAY /batch ---------------------------
@app.post("/relay/batch")
async def relay_batch(req: RelayBatchRequest, request: Request):
    await _wait_mqtt_or_503(request)
    await _ensure_mqtt_alive_or_503(request)

    db   = request.app.state.mongo_db
    mqtt = request.app.state.mqtt

    doc_req = req.model_dump(mode="json") | {"timestamp": now_local_iso(), "kind": "relay"}
    await mongo_insert(db[COL_REQ], doc_req)

    op_rid = str(req.rid or uuid4())
    ids = list(dict.fromkeys([i.strip() for i in req.ids if i and i.strip()]))
    state = int(req.payload.state)

    logger.info("[BATCH][RELAY] op_rid=%s ids=%d state=%d concurr=%d", op_rid, len(ids), state, CONCURRENCY_LIMIT)

    sem = asyncio.Semaphore(CONCURRENCY_LIMIT)
    results: List[Dict[str, Any]] = []
    broker_ok = True

    # buckets para el summary detallado
    ok_ids: List[str] = []
    timeout_ids: List[str] = []
    publish_fail_ids: List[str] = []
    error_ids: List[str] = []

    async def one_balance(bid: str):
        nonlocal broker_ok
        t0 = perf_counter()
        try:
            logger.info("******************************  NEW RELAY CMD  id=%s  rid=%s  ******************************", bid, op_rid)
            async with sem:
                await send_relay_cmd(mqtt, bid, op_rid, state)
                ack = await asyncio.wait_for(
                    wait_relay_ack(mqtt, bid, op_rid),
                    timeout=RELAY_TIMEOUT * ACK_TIMEOUT_MULT
                )

            # Si llegamos aquí, el ACK fue ok=true (wait_relay_ack ya valida eso)
            res = {
                "id": bid,
                "status": "ACK_OK",
                "ack": "*",
                "timestamp": now_local_iso(),
                "latency_ms": int((perf_counter() - t0) * 1000),
            }
            results.append(res)
            ok_ids.append(bid)
            logger.info("[BATCH][%s] OK (rid=%s)", bid, op_rid)

        except asyncio.TimeoutError:
            res = {
                "id": bid,
                "status": "ACK_TIMEOUT",
                "ack": "NAK",
                "timestamp": now_local_iso(),
                "latency_ms": int((perf_counter() - t0) * 1000),
            }
            results.append(res)
            timeout_ids.append(bid)
            logger.warning("[BATCH][%s] ACK_TIMEOUT (rid=%s)", bid, op_rid)

        except MqttError as e:
            broker_ok = False
            res = {
                "id": bid,
                "status": "PUBLISH_FAIL",
                "ack": "NAK",
                "error": str(e),
                "timestamp": now_local_iso(),
                "latency_ms": int((perf_counter() - t0) * 1000),
            }
            results.append(res)
            publish_fail_ids.append(bid)
            logger.warning("[BATCH][%s] PUBLISH_FAIL (rid=%s) err=%s", bid, op_rid, e)

        except Exception as e:
            res = {
                "id": bid,
                "status": "ERROR",
                "ack": "NAK",
                "error": str(e),
                "timestamp": now_local_iso(),
                "latency_ms": int((perf_counter() - t0) * 1000),
            }
            results.append(res)
            error_ids.append(bid)
            logger.warning("[BATCH][%s] ERROR (rid=%s) err=%s", bid, op_rid, e)

    await asyncio.gather(*(one_balance(b) for b in ids))

    summary = {
        "ok":           len(ok_ids),
        "timeout":      len(timeout_ids),
        "publish_fail": len(publish_fail_ids),
        "error":        len(error_ids),
        "total":        len(ids),            # total de equipos solicitados
        "ok_ids":           ok_ids,
        "timeout_ids":      timeout_ids,
        "publish_fail_ids": publish_fail_ids,
        "error_ids":        error_ids,
    }

    logger.info("[BATCH][RELAY] Fin op_rid=%s summary=%s broker_ok=%s", op_rid, summary, broker_ok)

    # Guarda ACKs
    if results:
        with contextlib.suppress(Exception):
            await db[COL_ACK].insert_many(
                [r | {"rid": op_rid, "kind": "relay"} for r in results],
                ordered=False
            )

    return {
        "statusCode": 200,
        "rid": op_rid,
        "message": "relay",
        "broker_ok": broker_ok,
        "summary": summary,
        "results": results,
        "echo": {"payload": req.payload.model_dump(mode="json")}
    }

# ------------------------ REPORT MENU /batch ------------------------
@app.post("/report_menu/batch")
async def report_menu_batch(req: ReportMenuBatchRequest, request: Request):
    await _wait_mqtt_or_503(request)
    await _ensure_mqtt_alive_or_503(request)

    db   = request.app.state.mongo_db
    mqtt = request.app.state.mqtt

    doc_req = req.model_dump(mode="json") | {"timestamp": now_local_iso(), "kind": "report_menu"}
    await mongo_insert(db[COL_REQ], doc_req)

    op_rid = str(req.rid or uuid4())
    ids = list(dict.fromkeys([i.strip() for i in req.ids if i and i.strip()]))
    value = req.payload.value

    logger.info("[BATCH][REPORT_MENU] op_rid=%s ids=%d value=%s concurr=%d", op_rid, len(ids), value, CONCURRENCY_LIMIT)

    sem = asyncio.Semaphore(CONCURRENCY_LIMIT)
    results: List[Dict[str, Any]] = []
    broker_ok = True

    async def one_balance(bid: str):
        nonlocal broker_ok
        t0 = perf_counter()
        try:
            logger.info("******************************  NEW REPORT MENU  id=%s  rid=%s  ******************************", bid, op_rid)
            async with sem:
                ack = await asyncio.wait_for(
                    do_report_menu(mqtt, bid, op_rid, value, timeout_s=REPORT_TIMEOUT * ACK_TIMEOUT_MULT),
                    timeout=REPORT_TIMEOUT * ACK_TIMEOUT_MULT
                )
            data = ack.get("data", {})
            results.append(ReportMenuAckItem(
                id_balanza=bid,
                raw=data.get("raw"),
                parsed=data.get("parsed"),
                timestamp=now_local_iso(),
                latency_ms=int((perf_counter() - t0) * 1000)
            ).model_dump(mode="json"))
            logger.info("[BATCH][%s] OK (rid=%s)", bid, op_rid)

        except asyncio.TimeoutError:
            results.append({
                "id_balanza": bid, "status": "ACK_TIMEOUT", "timestamp": now_local_iso(),
                "latency_ms": int((perf_counter() - t0) * 1000)
            })
            logger.warning("[BATCH][%s] ACK_TIMEOUT (rid=%s)", bid, op_rid)

        except MqttError as e:
            broker_ok = False
            results.append({"id_balanza": bid, "status": "PUBLISH_FAIL", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] PUBLISH_FAIL (rid=%s) err=%s", bid, op_rid, e)

        except Exception as e:
            results.append({"id_balanza": bid, "status": "ERROR", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] ERROR (rid=%s) err=%s", bid, op_rid, e)

    await asyncio.gather(*(one_balance(b) for b in ids))

    summary = {
        "ok":          sum(1 for r in results if r.get("status") in (None, "ACK_OK")),
        "timeout":     sum(1 for r in results if r.get("status") == "ACK_TIMEOUT"),
        "publish_fail":sum(1 for r in results if r.get("status") == "PUBLISH_FAIL"),
        "error":       sum(1 for r in results if r.get("status") == "ERROR"),
        "total":       len(results),
    }
    logger.info("[BATCH][REPORT_MENU] Fin op_rid=%s summary=%s broker_ok=%s", op_rid, summary, broker_ok)

    if results:
        with contextlib.suppress(Exception):
            await db[COL_ACK].insert_many([r | {"rid": op_rid, "kind": "report_menu"} for r in results], ordered=False)

    return {
        "statusCode": 200, "rid": op_rid, "message": "report_menu",
        "broker_ok": broker_ok, "summary": summary, "results": results,
        "echo": {"payload": req.payload.model_dump(mode="json")}
    }

# ------------------------- REPORT RCP /batch -------------------------
@app.post("/report_rcp/batch")
async def report_rcp_batch(req: ReportRcpBatchRequest, request: Request):
    await _wait_mqtt_or_503(request)
    await _ensure_mqtt_alive_or_503(request)

    db   = request.app.state.mongo_db
    mqtt = request.app.state.mqtt

    doc_req = req.model_dump(mode="json") | {"timestamp": now_local_iso(), "kind": "report_rcp"}
    await mongo_insert(db[COL_REQ], doc_req)

    op_rid = str(req.rid or uuid4())
    ids = list(dict.fromkeys([i.strip() for i in req.ids if i and i.strip()]))
    value = req.payload.value

    logger.info("[BATCH][REPORT_RCP] op_rid=%s ids=%d value=%s concurr=%d", op_rid, len(ids), value, CONCURRENCY_LIMIT)

    sem = asyncio.Semaphore(CONCURRENCY_LIMIT)
    results: List[Dict[str, Any]] = []
    broker_ok = True

    async def one_balance(bid: str):
        nonlocal broker_ok
        t0 = perf_counter()
        try:
            logger.info("******************************  NEW REPORT RCP  id=%s  rid=%s  ******************************", bid, op_rid)
            async with sem:
                ack = await asyncio.wait_for(
                    do_report_rcp(mqtt, bid, op_rid, value, timeout_s=REPORT_TIMEOUT * ACK_TIMEOUT_MULT),
                    timeout=REPORT_TIMEOUT * ACK_TIMEOUT_MULT
                )
            data = ack.get("data", {})
            results.append(ReportRcpAckItem(
                id_balanza=bid,
                raw=data.get("raw"),
                parsed=data.get("parsed"),
                timestamp=now_local_iso(),
                latency_ms=int((perf_counter() - t0) * 1000)
            ).model_dump(mode="json"))
            logger.info("[BATCH][%s] OK (rid=%s)", bid, op_rid)

        except asyncio.TimeoutError:
            results.append({"id_balanza": bid, "status": "ACK_TIMEOUT", "timestamp": now_local_iso(),
                            "latency_ms": int((perf_counter() - t0) * 1000)})
            logger.warning("[BATCH][%s] ACK_TIMEOUT (rid=%s)", bid, op_rid)

        except MqttError as e:
            broker_ok = False
            results.append({"id_balanza": bid, "status": "PUBLISH_FAIL", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] PUBLISH_FAIL (rid=%s) err=%s", bid, op_rid, e)

        except Exception as e:
            results.append({"id_balanza": bid, "status": "ERROR", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] ERROR (rid=%s) err=%s", bid, op_rid, e)

    await asyncio.gather(*(one_balance(b) for b in ids))

    summary = {
        "ok":          sum(1 for r in results if r.get("status") in (None, "ACK_OK")),
        "timeout":     sum(1 for r in results if r.get("status") == "ACK_TIMEOUT"),
        "publish_fail":sum(1 for r in results if r.get("status") == "PUBLISH_FAIL"),
        "error":       sum(1 for r in results if r.get("status") == "ERROR"),
        "total":       len(results),
    }
    logger.info("[BATCH][REPORT_RCP] Fin op_rid=%s summary=%s broker_ok=%s", op_rid, summary, broker_ok)

    if results:
        with contextlib.suppress(Exception):
            await db[COL_ACK].insert_many([r | {"rid": op_rid, "kind": "report_rcp"} for r in results], ordered=False)

    return {
        "statusCode": 200, "rid": op_rid, "message": "report_rcp",
        "broker_ok": broker_ok, "summary": summary, "results": results,
        "echo": {"payload": req.payload.model_dump(mode="json")}
    }

# --------------------------- CONFIG E /batch ---------------------------
@app.post("/config_e/batch")
async def config_e_batch(req: ConfigEBatchRequest, request: Request):
    await _wait_mqtt_or_503(request)
    await _ensure_mqtt_alive_or_503(request)

    db   = request.app.state.mongo_db
    mqtt = request.app.state.mqtt

    doc_req = req.model_dump(mode="json") | {"timestamp": now_local_iso(), "kind": "config_e"}
    await mongo_insert(db[COL_REQ], doc_req)

    op_rid = str(req.rid or uuid4())
    ids = list(dict.fromkeys([i.strip() for i in req.ids if i and i.strip()]))
    menu = req.payload.menu
    data = req.payload.data
    verify = bool(req.payload.verify)

    logger.info("[BATCH][CONFIG_E] op_rid=%s ids=%d menu=%s verify=%s concurr=%d", op_rid, len(ids), menu, verify, CONCURRENCY_LIMIT)

    sem = asyncio.Semaphore(CONCURRENCY_LIMIT)
    results: List[Dict[str, Any]] = []
    broker_ok = True

    async def one_balance(bid: str):
        nonlocal broker_ok
        t0 = perf_counter()
        try:
            logger.info("******************************  NEW CONFIG E  id=%s  rid=%s  ******************************", bid, op_rid)
            async with sem:
                ack = await asyncio.wait_for(
                    do_config_e(mqtt, bid, op_rid, menu=menu, data_str=data, verify=verify, timeout_s=E_TIMEOUT * ACK_TIMEOUT_MULT),
                    timeout=E_TIMEOUT * ACK_TIMEOUT_MULT
                )

            d = ack.get("data", {})
            ok_all = (str(d.get("cal_enter", "")).strip() == "*" and
                      str(d.get("e_ack", "")).strip() == "*" and
                      str(d.get("cal_exit", "")).strip() == "*")
            results.append(ConfigEAckItem(
                id_balanza=bid,
                cal_enter=d.get("cal_enter"),
                e_ack=d.get("e_ack"),
                verify=d.get("verify"),
                cal_exit=d.get("cal_exit"),
                ok=bool(ok_all),
                timestamp=now_local_iso(),
                latency_ms=int((perf_counter() - t0) * 1000)
            ).model_dump(mode="json"))
            logger.info("[BATCH][%s] OK (rid=%s)", bid, op_rid)

        except asyncio.TimeoutError:
            results.append({"id_balanza": bid, "status": "ACK_TIMEOUT", "timestamp": now_local_iso(),
                            "latency_ms": int((perf_counter() - t0) * 1000)})
            logger.warning("[BATCH][%s] ACK_TIMEOUT (rid=%s)", bid, op_rid)

        except MqttError as e:
            broker_ok = False
            results.append({"id_balanza": bid, "status": "PUBLISH_FAIL", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] PUBLISH_FAIL (rid=%s) err=%s", bid, op_rid, e)

        except Exception as e:
            results.append({"id_balanza": bid, "status": "ERROR", "error": str(e), "timestamp": now_local_iso()})
            logger.warning("[BATCH][%s] ERROR (rid=%s) err=%s", bid, op_rid, e)

    await asyncio.gather(*(one_balance(b) for b in ids))

    summary = {
        "ok":          sum(1 for r in results if r.get("ok") is True),
        "timeout":     sum(1 for r in results if r.get("status") == "ACK_TIMEOUT"),
        "publish_fail":sum(1 for r in results if r.get("status") == "PUBLISH_FAIL"),
        "error":       sum(1 for r in results if r.get("status") == "ERROR"),
        "total":       len(results),
    }
    logger.info("[BATCH][CONFIG_E] Fin op_rid=%s summary=%s broker_ok=%s", op_rid, summary, broker_ok)

    if results:
        with contextlib.suppress(Exception):
            await db[COL_ACK].insert_many([r | {"rid": op_rid, "kind": "config_e"} for r in results], ordered=False)

    return {
        "statusCode": 200, "rid": op_rid, "message": "config_e",
        "broker_ok": broker_ok, "summary": summary, "results": results,
        "echo": {"payload": req.payload.model_dump(mode="json")}
    }
