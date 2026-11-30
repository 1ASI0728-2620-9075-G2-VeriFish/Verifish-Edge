# Verifish Edge (`YakuControl`)

Nodo de borde IoT para simulación de sensores, filtrado de falsos positivos, cálculo del Índice de Calidad del Agua (ICA sin oxígeno), reacción local autónoma, cola resiliente en Redis, sincronización firmada HMAC-SHA256 con el backend y pronóstico preventivo de pH con regresión lineal.

## Requisitos
- Docker Desktop (con Docker Compose v2)
- Python 3.9+ (3.11 en contenedor) para ejecutar pruebas localmente

## Arranque rápido con Docker Compose (stack completo + mock del backend)

```bash
cp .env.example .env
docker compose up --build
```

> **Nota para macOS:** si el puerto `5000` está ocupado por *Receptor AirPlay*, ejecuta:
> ```bash
> EDGE_PORT=5050 docker compose up --build
> ```

Servicios levantados:
- `edge-mosquitto` (`localhost:1883`): broker MQTT local.
- `edge-redis` (`localhost:6379`): cola resiliente con persistencia AOF (`edge:config`, `telemetry_queue`, `edge:ack_queue`, `edge:executed_commands`).
- `edge-mock-backend` (`http://localhost:8080`): backend simulado con el contrato Edge ↔ Backend v1.
- `edge-processor` (`http://localhost:5000` o `5050` en macOS): nodo Edge (`/ingest`, `/queue`, `/status`, `/debug/offline`).
- `virtual-device` (`http://localhost:5001`): panel web con dos dispositivos virtuales (`YAKU-EDGE-001` y `YAKU-EDGE-002`).

## Panel de Dispositivo Virtual (`http://localhost:5001`)

Controles disponibles por dispositivo:
- Sliders/inputs de **pH**, **Temperatura (°C)**, **Turbidez (NTU)**, **Ruido** e **Intervalo (s)** (por defecto 5 s).
- **7 escenarios:**
  1. `Estable`: parámetros dentro del rango óptimo de trucha (`pH 6.5–8.0`, `10–18 °C`, `≤ 25 NTU`).
  2. `Caída pH`: descenso acelerado de pH para activar el pronóstico preventivo antes del cruce de `6.5`.
  3. `Subida pH`: ascenso progresivo hacia el límite superior (`8.0`).
  4. `Pico aislado`: inyecta un pico puntual extremo y regresa a `Estable` (el filtro de mediana lo descarta sin disparar bombas).
  5. `Fuera de rango`: lectura sostenida crítica que activa la reacción local en el Edge (`PUMP1_ON` / `PUMP2_ON`).
  6. `Sensor ausente`: omite temperatura y turbidez del JSON (el Edge los omite en `/manual-ingest` en vez de enviar `0`).
  7. `Sin internet`: activa modo offline en el Edge; la cola Redis crece y al reconectar se vacía manteniendo la reacción local activa.
- Botón **Mantenimiento**: recupera el agua a valores óptimos y apaga bombas locales (opcionalmente actualiza `lastCareAt` en el mock para reiniciar la ventana del modelo).

### Probar dos granjas en paralelo
El mock incluye por defecto la Granja 1 (`FARM_ID=1`, `FARM_TOKEN=dev-farm-token-1234`, dispositivos `YAKU-EDGE-001` y `YAKU-EDGE-002`) y la Granja 2 (`FARM_ID=2`, `FARM2_TOKEN=dev-farm2-token-5678`, dispositivo `YAKU-F2-001`). Puedes levantar una segunda instancia local apuntando al mismo mock con otros puertos y variables:

```bash
FARM_ID=2 FARM_TOKEN=dev-farm2-token-5678 DEVICE_ID=YAKU-F2-001 \
EDGE_PORT=5060 PANEL_PORT=5002 COMPOSE_PROJECT_NAME=verifish-farm2 \
API_BASE_URL=http://host.docker.internal:8080 \
API_URL=http://host.docker.internal:8080/api/v1/telemetry/manual-ingest \
docker compose up -d edge-mosquitto edge-redis edge-processor virtual-device
```

## Endpoints del Mock Backend (`localhost:8080`)
- Contrato v1 (firmado HMAC-SHA256):
  - `POST /api/v1/telemetry/manual-ingest`
  - `GET /api/v1/edge/config`
  - `GET /api/v1/edge/commands`
  - `POST /api/v1/edge/commands/{commandId}/ack`
  - `POST /api/v1/edge/forecasts`
- Controles de prueba (sin HMAC):
  - `GET /health`, `GET /mock/state`, `PUT /mock/config`, `POST /mock/commands`, `POST /mock/fault`.

## Modelo de pronóstico de pH (`ph-lr-1`)

Entrenamiento reproducible con `LinearRegression` (`scikit-learn`) sobre ventanas remuestreadas a medianas de 15 s (20 cubetas = 5 min) para predecir pH a `+1`, `+3` y `+5` min e interpolar el cruce con los límites `[minPh, maxPh]`:

```bash
.venv/bin/python3 -m ph_model.train_model
```

Métricas out-of-sample (`ph_model/artifacts/metrics.json`, **evaluadas sobre 1,800 ventanas sintéticas no vistas; validación en campo pendiente**):

| Horizonte | MAE Modelo (`ph-lr-1`) | MAE Persistencia | RMSE Modelo | RMSE Persistencia |
|---|---|---|---|---|
| `+1 min` | `0.0197` | `0.1147` | `0.0272` | `0.1399` |
| `+3 min` | `0.0523` | `0.3423` | `0.0859` | `0.4202` |
| `+5 min` | `0.1332` | `0.5590` | `0.1963` | `0.6856` |

- Falsas alarmas en series estables no vistas: **0 / 540** (`0.0%`).
- Anticipación en series con deterioro: **4.32 min** de media (`4.0 min` de mediana) antes de cruzar el umbral.

## Apuntar contra el backend en Azure
Edita `.env` con tu granja real (`FARM_ID`, `FARM_TOKEN` desde `GET /api/v1/farms`, y código único `DEVICE_ID`):

```env
API_BASE_URL=https://yaku-backend-hjbmb2btfzece4c0.brazilsouth-01.azurewebsites.net
API_URL=https://yaku-backend-hjbmb2btfzece4c0.brazilsouth-01.azurewebsites.net/api/v1/telemetry/manual-ingest
FARM_ID=<tu-farm-id>
FARM_TOKEN=<tu-farm-token>
DEVICE_ID=YAKU-EDGE-001
```

## Pruebas automatizadas (`pytest`)

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest -v
```
