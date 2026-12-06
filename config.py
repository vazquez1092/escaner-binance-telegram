"""
Configuración central del Escáner Multitemporal Binance -> Telegram (Modo Cloud).
"""
import os

TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

# Pares activos en Binance Spot (podés agregar o quitar los que operes)
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "PAXGUSDT", "EURUSDT"]

# Riesgo fijo en USD por operación para calcular el capital necesario
RIESGO_POR_TRADE_USD = 10.0

# Probabilidad mínima (80% = Tendencia + Fibo óptimo + Cruce EMA 50)
MIN_PROBABILITY = 80

# Tiempo mínimo en minutos antes de repetir la misma alerta
COOLDOWN_MINUTES = 30

# Endpoints de Binance (incluye servidor global sin bloqueo geográfico)
BINANCE_ENDPOINTS = [
    "https://api.binance.com/api/v3",
    "https://data-api.binance.vision/api/v3",
]
