# syntax=docker/dockerfile:1
# ---------- 1) Imagen base ----------
FROM python:3.12-slim AS base

# Logs en tiempo real, sin .pyc, pip sin caché
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    TZ=America/Guayaquil

# Dependencias mínimas del sistema
RUN apt-get update && apt-get install -y --no-install-recommends \
    tzdata curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# ---------- 2) Dependencias Python ----------
# Mejor cacheo: primero requirements.txt
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ---------- 3) Código ----------
COPY . .

# Carpeta de logs (montada por compose)
RUN mkdir -p /app/logs

# ---------- 4) Puerto y arranque ----------
ARG APP_PORT=8082
ENV APP_PORT=${APP_PORT}

EXPOSE ${APP_PORT}

# 1 worker: evita duplicar conexiones MQTT
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port $APP_PORT --workers 1"]
