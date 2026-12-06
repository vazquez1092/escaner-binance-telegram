"""
Motor de Escaneo Multitemporal en la Nube (Scalping, Day Trading, Swing Trading).
"""
import json
import os
import re
import logging
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
import requests

import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

STATE_FILE = "alerts_state.json"

STRATEGIES = {
    "SCALPING": {"high": "1h", "mid": "5m", "low": "1m"},
    "DAY TRADING": {"high": "1d", "mid": "1h", "low": "5m"},
    "SWING TRADING": {"high": "1w", "mid": "1d", "low": "1h"},
}


def sanitize_symbol(symbol: str) -> str:
    cleaned = re.sub(r"[^A-Z0-9]", "", symbol.upper().strip())
    if not cleaned or len(cleaned) > 15:
        raise ValueError(f"Símbolo inválido: {symbol}")
    return cleaned


def load_state() -> Dict[str, str]:
    if not os.path.exists(STATE_FILE):
        return {}
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(state: Dict[str, str]) -> None:
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
    except OSError as exc:
        logging.error("No se pudo guardar el estado local: %s", exc)


def send_telegram_message(text: str) -> bool:
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        logging.error("Faltan variables TELEGRAM_BOT_TOKEN o TELEGRAM_CHAT_ID.")
        return False

    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": config.TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        return True
    except requests.RequestException as exc:
        logging.error("Error enviando alerta a Telegram: %s", exc)
        return False


def fetch_klines(symbol: str, interval: str, limit: int = 120) -> Optional[List[dict]]:
    safe_symbol = sanitize_symbol(symbol)
    params = {"symbol": safe_symbol, "interval": interval, "limit": limit}

    for base_url in config.BINANCE_ENDPOINTS:
        try:
            resp = requests.get(f"{base_url}/klines", params=params, timeout=8)
            if resp.status_code == 200:
                return [
                    {
                        "open_time": int(k[0]),
                        "open": float(k[1]),
                        "high": float(k[2]),
                        "low": float(k[3]),
                        "close": float(k[4]),
                    }
                    for k in resp.json()
                ]
        except requests.RequestException:
            continue
    return None


def calculate_ema(closes: List[float], period: int = 50) -> List[float]:
    if len(closes) < period:
        return []
    k = 2 / (period + 1)
    ema_values = [sum(closes[:period]) / period]
    for price in closes[period:]:
        ema_values.append(price * k + ema_values[-1] * (1 - k))
    return ema_values


def analyze_trend_direction(klines: List[dict]) -> str:
    recent = klines[-30:]
    half = len(recent) // 2
    first_half, second_half = recent[:half], recent[half:]

    high_1, low_1 = max(c["high"] for c in first_half), min(c["low"] for c in first_half)
    high_2, low_2 = max(c["high"] for c in second_half), min(c["low"] for c in second_half)

    closes = [c["close"] for c in klines]
    ema_50 = calculate_ema(closes, 50)
    current_close = closes[-1]
    current_ema = ema_50[-1] if ema_50 else current_close

    total_range_pct = ((max(high_1, high_2) - min(low_1, low_2)) / current_close) * 100
    if total_range_pct < 0.35:
        return "RANGO"

    if high_2 > high_1 and low_2 > low_1 and current_close > current_ema:
        return "ALCISTA"
    if high_2 < high_1 and low_2 < low_1 and current_close < current_ema:
        return "BAJISTA"

    return "RANGO"


def analyze_fibonacci_pullback(klines: List[dict], direction: str) -> Tuple[bool, float, float, float]:
    window = klines[-40:]
    swing_high = max(c["high"] for c in window)
    swing_low = min(c["low"] for c in window)
    current_price = window[-1]["close"]

    impulse = swing_high - swing_low
    if impulse <= 0:
        return False, 0.0, swing_low, swing_high

    if direction == "ALCISTA":
        retracement = ((swing_high - current_price) / impulse) * 100
    else:
        retracement = ((current_price - swing_low) / impulse) * 100

    is_valid = 35.0 <= retracement <= 65.0
    return is_valid, round(retracement, 1), swing_low, swing_high


def evaluate_strategy(symbol: str, strategy_name: str, timeframes: dict, data_cache: dict) -> Optional[dict]:
    k_high = data_cache.get(timeframes["high"])
    k_mid = data_cache.get(timeframes["mid"])
    k_low = data_cache.get(timeframes["low"])
    if not k_high or not k_mid or not k_low:
        return None

    direction = analyze_trend_direction(k_high)
    if direction == "RANGO":
        return None

    fibo_valid, fibo_pct, swing_low, swing_high = analyze_fibonacci_pullback(k_mid, direction)
    if not fibo_valid:
        return None

    low_closes = [c["close"] for c in k_low]
    ema_50_series = calculate_ema(low_closes, 50)
    if len(ema_50_series) < 2:
        return None

    prev_close, last_close = low_closes[-2], low_closes[-1]
    prev_ema, last_ema = ema_50_series[-2], ema_50_series[-1]

    ema_confirmed = False
    if direction == "ALCISTA" and last_close > last_ema and (prev_close <= prev_ema or last_close > k_low[-2]["high"]):
        ema_confirmed = True
    elif direction == "BAJISTA" and last_close < last_ema and (prev_close >= prev_ema or last_close < k_low[-2]["low"]):
        ema_confirmed = True

    if not ema_confirmed:
        return None

    entry = last_close
    if direction == "ALCISTA":
        stop_loss = min(c["low"] for c in k_low[-10:]) * 0.999
        take_profit = swing_high
    else:
        stop_loss = max(c["high"] for c in k_low[-10:]) * 1.001
        take_profit = swing_low

    sl_distance_pct = abs((entry - stop_loss) / entry) * 100
    if sl_distance_pct <= 0:
        return None

    capital_necesario = (config.RIESGO_POR_TRADE_USD / sl_distance_pct) * 100
    rr_ratio = abs(take_profit - entry) / abs(entry - stop_loss)

    return {
        "symbol": symbol,
        "strategy": strategy_name,
        "timeframes": f"{timeframes['high'].upper()} → {timeframes['mid'].upper()} → {timeframes['low'].upper()}",
        "direction": "COMPRA (LONG)" if direction == "ALCISTA" else "VENTA (SHORT)",
        "probability": 100,
        "fibo_pct": fibo_pct,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "sl_pct": round(sl_distance_pct, 2),
        "capital_usd": round(capital_necesario, 2),
        "rr": round(rr_ratio, 2),
    }


def format_alert_message(sig: dict) -> str:
    emoji = "🟢" if "COMPRA" in sig["direction"] else "🔴"
    return (
        f"{emoji} <b>SEÑAL DETECTADA: {sig['symbol']}</b>\n"
        f"📊 <b>Estilo:</b> {sig['strategy']} ({sig['timeframes']})\n"
        f"🎯 <b>Acción:</b> {sig['direction']} | <b>Confluencia:</b> {sig['probability']}%\n\n"
        f"📐 <b>Confirmaciones:</b>\n"
        f"• Tendencia Mayor: Alineada\n"
        f"• Retroceso Fibo ({sig['timeframes'].split(' → ')[1]}): <b>{sig['fibo_pct']}%</b>\n"
        f"• Gatillo EMA 50 ({sig['timeframes'].split(' → ')[2]}): Confirmado\n\n"
        f"💰 <b>Plan de Ejecución:</b>\n"
        f"• <b>Entrada:</b> <code>{sig['entry']:.4f}</code>\n"
        f"• <b>Stop Loss:</b> <code>{sig['stop_loss']:.4f}</code> (-{sig['sl_pct']}%)\n"
        f"• <b>Take Profit:</b> <code>{sig['take_profit']:.4f}</code> (R:R 1:{sig['rr']})\n"
        f"• <b>Posición (Riesgo ${config.RIESGO_POR_TRADE_USD}):</b> <b>${sig['capital_usd']} USD</b>"
    )


def run_single_scan():
    state = load_state()
    now = datetime.now(timezone.utc)
    all_intervals = {"1w", "1d", "1h", "5m", "1m"}
    alerts_triggered = 0

    for raw_symbol in config.SYMBOLS:
        symbol = sanitize_symbol(raw_symbol)
        data_cache = {}
        for tf in all_intervals:
            klines = fetch_klines(symbol, tf, limit=120)
            if klines:
                data_cache[tf] = klines

        for strat_name, tfs in STRATEGIES.items():
            signal = evaluate_strategy(symbol, strat_name, tfs, data_cache)
            if not signal:
                continue

            cache_key = f"{symbol}_{strat_name}_{signal['direction']}"
            last_sent_iso = state.get(cache_key)
            can_send = True

            if last_sent_iso:
                last_dt = datetime.fromisoformat(last_sent_iso)
                if (now - last_dt) < timedelta(minutes=config.COOLDOWN_MINUTES):
                    can_send = False

            if can_send and send_telegram_message(format_alert_message(signal)):
                state[cache_key] = now.isoformat()
                alerts_triggered += 1
                logging.info("Alerta enviada: %s %s %s", symbol, strat_name, signal["direction"])

    save_state(state)

    # Si se ejecutó manualmente desde GitHub Actions, manda un mensaje de estado
    if os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch":
        send_telegram_message(
            f"✅ <b>Prueba de Conexión Exitosa</b>\n"
            f"• Pares escaneados: <code>{', '.join(config.SYMBOLS)}</code>\n"
            f"• Señales activas encontradas en este ciclo: <b>{alerts_triggered}</b>\n"
            f"• El bot queda operando automáticamente en la nube 24/7."
        )

    logging.info("Ciclo finalizado. Señales enviadas: %d", alerts_triggered)


if __name__ == "__main__":
    try:
        run_single_scan()
    except Exception as exc:
        logging.exception("Fallo controlado en ejecución cloud: %s", exc)
        send_telegram_message(f"⚠️ <b>Error en Escáner Cloud:</b> <code>{exc}</code>")