from typing import List, Optional, Dict, Any
from pydantic import BaseModel, Field, field_validator, ConfigDict
from uuid import UUID
import re

# -------------------------------------------------------------------
# RELAY
# -------------------------------------------------------------------
class RelayPayload(BaseModel):
    state: int = Field(..., ge=0, le=1, description="0=OFF, 1=ON")

class RelayBatchRequest(BaseModel):
    ids: List[str]
    rid: Optional[str] = None  # acepta UUID como string también
    payload: RelayPayload

    @field_validator("ids")
    @classmethod
    def _non_empty_ids(cls, v):
        items = [i.strip() for i in v if i and i.strip()]
        if not items:
            raise ValueError("ids no puede estar vacío")
        return items

class RelayAckItem(BaseModel):
    id_balanza: str
    ack: Optional[str] = None  # "*" | "NAK" | None
    state_echo: Optional[int] = None
    timestamp: str
    latency_ms: Optional[int] = None
    status: Optional[str] = None  # "ACK_TIMEOUT" | "PUBLISH_FAIL" | "ERROR"

# -------------------------------------------------------------------
# REPORT MENU  (value como "1.2")
# -------------------------------------------------------------------
class ReportMenuPayload(BaseModel):
    value: str = Field(..., description="Menú E, formato d.d (p.ej. '1.2')")

    @field_validator("value")
    @classmethod
    def _menu_format(cls, v):
        if not re.fullmatch(r"\d{1,2}\.\d{1,2}", v.strip()):
            raise ValueError("value debe tener formato 'd.d', p.ej. '1.2', '2.3'")
        return v.strip()

class ReportMenuBatchRequest(BaseModel):
    ids: List[str]
    rid: Optional[str] = None
    payload: ReportMenuPayload

    @field_validator("ids")
    @classmethod
    def _non_empty_ids(cls, v):
        items = [i.strip() for i in v if i and i.strip()]
        if not items:
            raise ValueError("ids no puede estar vacío")
        return items

class ReportMenuAckItem(BaseModel):
    id_balanza: str
    raw: Optional[str] = None
    parsed: Optional[Dict[str, Any]] = None
    timestamp: str
    latency_ms: Optional[int] = None
    status: Optional[str] = None  # "ACK_TIMEOUT" | "PUBLISH_FAIL" | "ERROR"

# -------------------------------------------------------------------
# REPORT RCP (value como "W", "Z", "^RP", etc.)
# -------------------------------------------------------------------
class ReportRcpPayload(BaseModel):
    value: str = Field(..., description="Comando RCP, ej. 'W','Z','^RP','RV','^R<'...")

    @field_validator("value")
    @classmethod
    def _rcp_format(cls, v):
        v = v.strip()
        if not v:
            raise ValueError("value no puede ser vacío")
        # Permitimos letras, dígitos, ^, ., <, > y espacios simples
        if not re.fullmatch(r"[A-Za-z0-9\^\.\s<>/\\_-]+", v):
            raise ValueError("value contiene caracteres no permitidos")
        return v

class ReportRcpBatchRequest(BaseModel):
    ids: List[str]
    rid: Optional[str] = None
    payload: ReportRcpPayload

    @field_validator("ids")
    @classmethod
    def _non_empty_ids(cls, v):
        items = [i.strip() for i in v if i and i.strip()]
        if not items:
            raise ValueError("ids no puede estar vacío")
        return items

class ReportRcpAckItem(BaseModel):
    id_balanza: str
    raw: Optional[str] = None
    parsed: Optional[Dict[str, Any]] = None
    timestamp: str
    latency_ms: Optional[int] = None
    status: Optional[str] = None  # "ACK_TIMEOUT" | "PUBLISH_FAIL" | "ERROR"

# -------------------------------------------------------------------
# CONFIG E (menu "d.d", data string libre, verify bool)
# -------------------------------------------------------------------
class ConfigEPayload(BaseModel):
    menu: str = Field(..., description="Menú E, formato d.d (p.ej. '2.3')")
    data: str = Field(..., description="Dato a enviar, p.ej. '01','10','11100111111'")
    verify: bool = Field(default=True, description="Solicitar verificación en ACK")

    @field_validator("menu")
    @classmethod
    def _menu_format(cls, v):
        if not re.fullmatch(r"\d{1,2}\.\d{1,2}", v.strip()):
            raise ValueError("menu debe tener formato 'd.d', p.ej. '1.2', '2.3'")
        return v.strip()

    @field_validator("data")
    @classmethod
    def _data_non_empty(cls, v):
        if not isinstance(v, str) or not v.strip():
            raise ValueError("data debe ser string no vacío")
        return v.strip()

class ConfigEBatchRequest(BaseModel):
    ids: List[str]
    rid: Optional[str] = None
    payload: ConfigEPayload

    @field_validator("ids")
    @classmethod
    def _non_empty_ids(cls, v):
        items = [i.strip() for i in v if i and i.strip()]
        if not items:
            raise ValueError("ids no puede estar vacío")
        return items

class ConfigEAckItem(BaseModel):
    id_balanza: str
    cal_enter: Optional[str] = None
    e_ack: Optional[str] = None
    verify: Optional[Dict[str, Any] | str] = None  # puede venir como dict o crudo
    cal_exit: Optional[str] = None
    ok: Optional[bool] = None
    timestamp: str
    latency_ms: Optional[int] = None
    status: Optional[str] = None  # "ACK_TIMEOUT" | "PUBLISH_FAIL" | "ERROR"
