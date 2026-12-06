"""
Configuración del Escáner Multitemporal 24/7 en Tiempo Real (Render + Telegram).
"""
import os

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# Pares activos en Binance Spot
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "PAXGUSDT", "EURUSDT", "BNBUSDT"]

# Riesgo fijo en USD por operación
RIESGO_POR_TRADE_USD = 10.0

# Probabilidad mínima para disparar alerta (80% = Tendencia + Fibo óptimo + EMA 50)
MIN_PROBABILITY = 80

# Frecuencia de escaneo continuo en segundos (20s captura velas de 1M sin demoras)
SCAN_INTERVAL_SECONDS = 20

# Minutos antes de volver a alertar el mismo par + estrategia + dirección
COOLDOWN_MINUTES = 25

BINANCE_ENDPOINTS = [
    "https://api.binance.com/api/v3",
    "https://data-api.binance.vision/api/v3",
]
