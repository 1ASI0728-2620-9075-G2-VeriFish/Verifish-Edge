# Verifish Edge (`YakuControl`)

Nodo de borde IoT para simulación de sensores, filtrado de falsos positivos, cálculo del Índice de Calidad del Agua (ICA), cola resiliente en Redis, sincronización firmada HMAC-SHA256 con el backend y pronóstico preventivo de pH.

## Requisitos
- Docker Desktop (con Docker Compose v2)
- Python 3.9+ (3.11 en contenedor) para ejecutar pruebas localmente

## Arranque rápido con Docker Compose (stack completo + mock del backend)

```bash
cp .env.example .env
docker compose up --build
```

Servicios levantados:
- `edge-mosquitto` (`localhost:1883`): broker MQTT local.
- `edge-redis` (`localhost:6379`): cola resiliente con persistencia AOF.
- `edge-mock-backend` (`http://localhost:8080`): backend simulado con el contrato Edge ↔ Backend v1.
- `edge-processor` (`http://localhost:5000`): nodo Edge (`/ingest`, `/queue`).
- `virtual-device`: simulador de telemetría hacia el Edge.

> **Nota para macOS:** si el puerto `5000` está ocupado por *Receptor AirPlay*, ejecuta `EDGE_PORT=5050 docker compose up --build` (o desactiva Receptor AirPlay en Ajustes).

### Endpoints útiles del mock (`localhost:8080`)
- `GET /health` — estado del mock.
- `GET /mock/state` — lecturas recibidas, pronósticos, órdenes y configuración actual.
- `PUT /mock/config` — actualiza umbrales o `lastCareAt` e incrementa `configVersion`.
- `POST /mock/commands` — encola una orden remota (`PUMP1_ON`, `PUMP2_ON`, etc.).
- `POST /mock/fault` — inyecta un código HTTP en `/manual-ingest` (ej. `{"statusCode": 500}` o `{"statusCode": null}`).

### Apuntar contra el backend en Azure
Edita `.env` con tu granja real (`FARM_ID`, `FARM_TOKEN` desde `GET /api/v1/farms`, y código único `DEVICE_ID`):

```env
API_BASE_URL=https://yaku-backend-hjbmb2btfzece4c0.brazilsouth-01.azurewebsites.net
API_URL=https://yaku-backend-hjbmb2btfzece4c0.brazilsouth-01.azurewebsites.net/api/v1/telemetry/manual-ingest
FARM_ID=<tu-farm-id>
FARM_TOKEN=<tu-farm-token>
DEVICE_ID=YAKU-EDGE-001
```

Luego reinicia `edge-processor`:

```bash
docker compose up -d --build edge-processor
```

## Pruebas automatizadas (`pytest`)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest -v
```
