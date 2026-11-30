# Yaku Edge — Stack Técnico y Guía de Ejecución

## 1. Información General del Proyecto
- **Tipo de Proyecto**: Nodo de Borde IoT (Edge Gateway) para simulación virtual, filtrado de falsos positivos, cálculo del ICA, reacción local autónoma, cola resiliente en Redis, sincronización firmada HMAC con el backend y pronóstico preventivo de pH.
- **Lenguaje**: Python 3.9+ (3.11 en imagen Docker).
- **Frameworks / Librerías**: Flask, paho-mqtt, redis, requests, numpy, scikit-learn, joblib, pytest.

---

## 2. Componentes Principales

| Archivo / Módulo | Propósito |
|---|---|
| `edge_processor.py` | `EdgeRuntime` + API Flask (`/ingest`, `/queue`, `/status`, `/debug/offline`, `/health`) y workers de sincronización, configuración (15 s) y órdenes (5 s). |
| `sync_client.py` | Cliente HTTP firmado HMAC-SHA256 (`POST` y `GET` con `X-Timestamp`) para el contrato Edge ↔ Backend v1 y clasificación de códigos HTTP (`2xx`, `400/404/422`, `401/403`, `5xx`/red). |
| `false_positive_filter.py` | Filtro de mediana móvil (ventana de 3 lecturas) por dispositivo y parámetro antes del ICA y reacción local. |
| `water_quality.py` / `config.py` | Cálculo del ICA sin oxígeno (`pH`, `temperature`, `turbidity`) con renormalización ante sensores ausentes y umbrales dinámicos por estanque. |
| `ph_model/` y `ph_forecaster.py` | Generador de series sintéticas, entrenamiento reproducible (`LinearRegression`), artefacto versionado `ph_lr_v1.joblib`, interpolación de cruce de límites y envío throttled cada 60 s (o inmediato al iniciar riesgo). |
| `virtual_device.py` y `templates/panel.html` | Simulador multi-dispositivo HTTP y panel web en puerto `5001` con 7 escenarios, control de ruido/intervalo, mantenimiento y visualización en tiempo real. |
| `mock_backend.py` | Backend simulado del contrato v1 en puerto `8080` con validación HMAC y endpoints `/mock/*` para pruebas locales. |

---

## 3. Ejecución

Ver guía completa de Docker Compose, pruebas multi-granja, métricas y `pytest` en [README.md](README.md).
