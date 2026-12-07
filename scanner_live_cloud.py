"""
Escáner Multitemporal 24/7 en Tiempo Real con Seguimiento de Efectividad (Win Rate) en Supabase.
"""
import os
import re
import time
import threading
import logging
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Dict, List, Optional, Tuple
import requests

import config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_ANON_KEY", "").strip()

STRATEGIES = {
    "SCALPING": {"high": "1h", "mid": "5m", "low": "1m"},
    "DAY TRADING": {"high": "1d", "mid": "1h", "low": "5m"},
    "SWING TRADING": {"high": "1w", "mid": "1d", "low": "1h"},
}

sent_alerts_cache: Dict[str, datetime] = {}
stats = {"cycles": 0, "last_scan": "Iniciando...", "alerts_sent": 0}


def sanitize_symbol(symbol: str) -> str:
    cleaned = re.sub(r"[^A-Z0-9]", "", symbol.upper().strip())
    if not cleaned or len(cleaned) > 15:
        raise ValueError(f"Símbolo inválido: {symbol}")
    return cleaned


def sb_headers() -> dict:
    return {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "return=representation",
    }


def sb_insert_signal(sig: dict) -> Optional[dict]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return None
    try:
        payload = {
            "symbol": sig["symbol"],
            "strategy": sig["strategy"],
            "direction": sig["direction"],
            "fibo_pct": sig["fibo_pct"],
            "entry": sig["entry"],
            "stop_loss": sig["stop_loss"],
            "take_profit": sig["take_profit"],
            "sl_pct": sig["sl_pct"],
            "capital_usd": sig["capital_usd"],
            "rr": sig["rr"],
            "status": "ABIERTA",
        }
        r = requests.post(f"{SUPABASE_URL}/rest/v1/senales_bot", headers=sb_headers(), json=payload, timeout=8)
        r.raise_for_status()
        data = r.json()
        return data[0] if data else None
    except Exception as exc:
        logging.error("Error guardando señal en Supabase: %s", exc)
        return None


def sb_get_open_signals() -> List[dict]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return []
    try:
        url = f"{SUPABASE_URL}/rest/v1/senales_bot?status=eq.ABIERTA&select=*"
        r = requests.get(url, headers=sb_headers(), timeout=8)
        r.raise_for_status()
        return r.json()
    except Exception as exc:
        logging.error("Error leyendo señales abiertas: %s", exc)
        return []


def sb_close_signal(sig_id: str, status: str, resultado_r: float) -> None:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return
    try:
        url = f"{SUPABASE_URL}/rest/v1/senales_bot?id=eq.{sig_id}"
        payload = {
            "status": status,
            "resultado_r": round(resultado_r, 2),
            "closed_at": datetime.now(timezone.utc).isoformat(),
        }
        requests.patch(url, headers=sb_headers(), json=payload, timeout=8).raise_for_status()
    except Exception as exc:
        logging.error("Error cerrando señal %s: %s", sig_id, exc)


def sb_get_win_rate_summary() -> Tuple[int, int, float]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return 0, 0, 0.0
    try:
        url = f"{SUPABASE_URL}/rest/v1/senales_bot?status=in.(GANADA,PERDIDA)&select=status"
        r = requests.get(url, headers=sb_headers(), timeout=8)
        r.raise_for_status()
        rows = r.json()
        total = len(rows)
        won = sum(1 for row in rows if row.get("status") == "GANADA")
        rate = (won / total * 100) if total > 0 else 0.0
        return won, total, round(rate, 1)
    except Exception:
        return 0, 0, 0.0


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


def fetch_klines(symbol: str, interval: str, limit: int = 100) -> Optional[List[dict]]:
    safe_symbol = sanitize_symbol(symbol)
    params = {"symbol": safe_symbol, "interval": interval, "limit": limit}

    for base_url in config.BINANCE_ENDPOINTS:
        try:
            resp = requests.get(f"{base_url}/klines", params=params, timeout=6)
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

    high_1 = max(c["high"] for c in first_half)
    low_1 = min(c["low"] for c in first_half)
    high_2 = max(c["high"] for c in second_half)
    low_2 = min(c["low"] for c in second_half)
    last_close = recent[-1]["close"]

    total_range_pct = ((max(high_1, high_2) - min(low_1, low_2)) / last_close) * 100
    if total_range_pct < 0.35:
        return "RANGO"
    if high_2 > high_1 and low_2 > low_1:
        return "ALCISTA"
    if high_2 < high_1 and low_2 < low_1:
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

    retracement = ((current_price - swing_low) / impulse) * 100 if direction == "BAJISTA" else ((swing_high - current_price) / impulse) * 100
    return (35.0 <= retracement <= 65.0), round(retracement, 1), swing_low, swing_high


def evaluate_strategy(symbol: str, strategy_name: str, timeframes: dict, data_cache: dict) -> Optional[dict]:
    k_high, k_mid, k_low = data_cache.get(timeframes["high"]), data_cache.get(timeframes["mid"]), data_cache.get(timeframes["low"])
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
    if not ema_50_series:
        return None

    last_close, last_ema = low_closes[-1], ema_50_series[-1]
    ema_confirmed = (direction == "ALCISTA" and last_close > last_ema) or (direction == "BAJISTA" and last_close < last_ema)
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


def check_open_signals(market_candles_1m: Dict[str, List[dict]]) -> None:
    """Evalúa si las señales abiertas en Supabase tocaron Take Profit o Stop Loss."""
    open_signals = sb_get_open_signals()
    for sig in open_signals:
        sym = sig["symbol"]
        candles = market_candles_1m.get(sym)
        if not candles:
            continue

        recent_high = max(c["high"] for c in candles[-3:])
        recent_low = min(c["low"] for c in candles[-3:])
        tp = float(sig["take_profit"])
        sl = float(sig["stop_loss"])
        rr = float(sig.get("rr") or 1.0)
        is_long = "COMPRA" in sig["direction"]

        outcome = None
        res_r = 0.0
        if is_long:
            if recent_low <= sl:
                outcome, res_r = "PERDIDA", -1.0
            elif recent_high >= tp:
                outcome, res_r = "GANADA", rr
        else:
            if recent_high >= sl:
                outcome, res_r = "PERDIDA", -1.0
            elif recent_low <= tp:
                outcome, res_r = "GANADA", rr

        if outcome:
            sb_close_signal(sig["id"], outcome, res_r)
            won, total, win_rate = sb_get_win_rate_summary()
            badge = "✅ GANADA" if outcome == "GANADA" else "❌ PERDIDA"
            r_txt = f"+{res_r:.2f}R" if res_r > 0 else "-1.00R"
            send_telegram_message(
                f"🏁 <b>SEÑAL CERRADA: {sym}</b>\n"
                f"• <b>Estrategia:</b> {sig['strategy']} ({sig['direction']})\n"
                f"• <b>Resultado:</b> <b>{badge}</b> ({r_txt})\n"
                f"• <b>Efectividad del Bot:</b> <b>{win_rate}%</b> ({won}/{total} ganadas)"
            )


def format_alert_message(sig: dict, win_rate: float, total_closed: int) -> str:
    emoji = "🟢" if "COMPRA" in sig["direction"] else "🔴"
    eff_line = f"\n📈 <b>Efectividad Histórica del Bot:</b> <b>{win_rate}%</b> ({total_closed} cerradas)" if total_closed > 0 else ""
    return (
        f"{emoji} <b>SEÑAL EN VIVO: {sig['symbol']}</b>\n"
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
        f"{eff_line}"
    )


def scanner_worker():
    logging.info("🚀 Hilo de escaneo continuo iniciado (cada %ds).", config.SCAN_INTERVAL_SECONDS)
    send_telegram_message(
        f"⚡ <b>Escáner 24/7 + Auditoría Win Rate Activo</b>\n"
        f"• Frecuencia: cada <b>{config.SCAN_INTERVAL_SECONDS}s</b>\n"
        f"• Registro automático en Bitácora: <b>Activado</b>"
    )

    all_intervals = {"1w", "1d", "1h", "5m", "1m"}

    while True:
        try:
            now = datetime.now(timezone.utc)
            candles_1m_map: Dict[str, List[dict]] = {}

            for raw_symbol in config.SYMBOLS:
                symbol = sanitize_symbol(raw_symbol)
                data_cache = {}
                for tf in all_intervals:
                    klines = fetch_klines(symbol, tf, limit=100)
                    if klines:
                        data_cache[tf] = klines

                if "1m" in data_cache:
                    candles_1m_map[symbol] = data_cache["1m"]

                for strat_name, tfs in STRATEGIES.items():
                    signal = evaluate_strategy(symbol, strat_name, tfs, data_cache)
                    if not signal:
                        continue

                    cache_key = f"{symbol}_{strat_name}_{signal['direction']}"
                    last_sent = sent_alerts_cache.get(cache_key)

                    if not last_sent or (now - last_sent) >= timedelta(minutes=config.COOLDOWN_MINUTES):
                        sb_insert_signal(signal)
                        _, total_c, win_r = sb_get_win_rate_summary()
                        if send_telegram_message(format_alert_message(signal, win_r, total_c)):
                            sent_alerts_cache[cache_key] = now
                            stats["alerts_sent"] += 1
                            logging.info("✅ Señal registrada y enviada: %s %s", symbol, strat_name)

            check_open_signals(candles_1m_map)
            stats["cycles"] += 1
            stats["last_scan"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        except Exception as exc:
            logging.exception("Error controlado en ciclo continuo: %s", exc)

        time.sleep(config.SCAN_INTERVAL_SECONDS)


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "text/plain; charset=utf-8")
        self.end_headers()
        body = f"OK | Ciclos: {stats['cycles']} | Alertas: {stats['alerts_sent']} | Ultimo escaneo: {stats['last_scan']}"
        self.wfile.write(body.encode("utf-8"))

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    worker = threading.Thread(target=scanner_worker, daemon=True)
    worker.start()

    port = int(os.getenv("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    logging.info("🌐 Servidor de salud escuchando en puerto %d", port)
    server.serve_forever()
