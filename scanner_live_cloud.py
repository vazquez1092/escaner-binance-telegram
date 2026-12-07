"""
Escáner Multitemporal 24/7 con Diagnóstico Técnico de Pérdidas,
Configuración Dinámica en Supabase y Auto-Optimización Mensual con Gemini AI.
"""
import os
import re
import json
import time
import calendar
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
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
ARG_TZ = timezone(timedelta(hours=-3))

STRATEGIES = {
    "SCALPING": {"high": "1h", "mid": "5m", "low": "1m"},
    "DAY TRADING": {"high": "1d", "mid": "1h", "low": "5m"},
    "SWING TRADING": {"high": "1w", "mid": "1d", "low": "1h"},
}

DEFAULT_BOT_CONFIG = {
    "fibo_min": 35.0,
    "fibo_max": 65.0,
    "min_range_pct": 0.35,
    "sl_buffer_pct": 0.10,
    "min_rr": 1.0,
    "cooldown_minutes": 25,
    "last_monthly_report": "",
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
        "Content-Type": "application/json",
        "Prefer": "return=representation",
    }


def sb_get_bot_config() -> dict:
    """Lee los parámetros auto-calibrados desde Supabase."""
    cfg = DEFAULT_BOT_CONFIG.copy()
    if not SUPABASE_URL or not SUPABASE_KEY:
        return cfg
    try:
        r = requests.get(f"{SUPABASE_URL}/rest/v1/bot_config?id=eq.1&select=*", headers=sb_headers(), timeout=6)
        if r.status_code == 200 and r.json():
            row = r.json()[0]
            for k in cfg:
                if row.get(k) is not None:
                    cfg[k] = float(row[k]) if isinstance(cfg[k], float) else (int(row[k]) if isinstance(cfg[k], int) else row[k])
    except Exception as exc:
        logging.warning("Usando configuración por defecto (error leyendo bot_config): %s", exc)
    return cfg


def sb_update_bot_config(updates: dict) -> None:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return
    try:
        updates["updated_at"] = datetime.now(timezone.utc).isoformat()
        requests.patch(f"{SUPABASE_URL}/rest/v1/bot_config?id=eq.1", headers=sb_headers(), json=updates, timeout=8).raise_for_status()
    except Exception as exc:
        logging.error("Error actualizando bot_config: %s", exc)


def sb_insert_signal(sig: dict) -> Optional[dict]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return None
    try:
        payload = {
            "symbol": sig["symbol"],
            "strategy": sig["strategy"],
            "direction": sig["direction"],
            "fibo_pct": sig["fibo_pct"],
            "range_pct": sig["range_pct"],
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


def sb_close_signal(sig_id: str, status: str, resultado_r: float, duration_min: float, loss_reason: Optional[str] = None) -> None:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return
    try:
        url = f"{SUPABASE_URL}/rest/v1/senales_bot?id=eq.{sig_id}"
        payload = {
            "status": status,
            "resultado_r": round(resultado_r, 2),
            "duration_min": round(duration_min, 1),
            "loss_reason": loss_reason,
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


def analyze_trend_direction(klines: List[dict], min_range_pct: float) -> Tuple[str, float]:
    recent = klines[-30:]
    half = len(recent) // 2
    first_half, second_half = recent[:half], recent[half:]

    high_1 = max(c["high"] for c in first_half)
    low_1 = min(c["low"] for c in first_half)
    high_2 = max(c["high"] for c in second_half)
    low_2 = min(c["low"] for c in second_half)
    last_close = recent[-1]["close"]

    total_range_pct = round(((max(high_1, high_2) - min(low_1, low_2)) / last_close) * 100, 3)
    if total_range_pct < min_range_pct:
        return "RANGO", total_range_pct
    if high_2 > high_1 and low_2 > low_1:
        return "ALCISTA", total_range_pct
    if high_2 < high_1 and low_2 < low_1:
        return "BAJISTA", total_range_pct
    return "RANGO", total_range_pct


def analyze_fibonacci_pullback(klines: List[dict], direction: str, fibo_min: float, fibo_max: float) -> Tuple[bool, float, float, float]:
    window = klines[-40:]
    swing_high = max(c["high"] for c in window)
    swing_low = min(c["low"] for c in window)
    current_price = window[-1]["close"]

    impulse = swing_high - swing_low
    if impulse <= 0:
        return False, 0.0, swing_low, swing_high

    retracement = ((current_price - swing_low) / impulse) * 100 if direction == "BAJISTA" else ((swing_high - current_price) / impulse) * 100
    return (fibo_min <= retracement <= fibo_max), round(retracement, 1), swing_low, swing_high


def evaluate_strategy(symbol: str, strategy_name: str, timeframes: dict, data_cache: dict, bot_cfg: dict) -> Optional[dict]:
    k_high, k_mid, k_low = data_cache.get(timeframes["high"]), data_cache.get(timeframes["mid"]), data_cache.get(timeframes["low"])
    if not k_high or not k_mid or not k_low:
        return None

    direction, range_pct = analyze_trend_direction(k_high, bot_cfg["min_range_pct"])
    if direction == "RANGO":
        return None

    fibo_valid, fibo_pct, swing_low, swing_high = analyze_fibonacci_pullback(
        k_mid, direction, bot_cfg["fibo_min"], bot_cfg["fibo_max"]
    )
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
    buffer_mult = bot_cfg["sl_buffer_pct"] / 100.0
    if direction == "ALCISTA":
        stop_loss = min(c["low"] for c in k_low[-10:]) * (1.0 - buffer_mult)
        take_profit = swing_high
    else:
        stop_loss = max(c["high"] for c in k_low[-10:]) * (1.0 + buffer_mult)
        take_profit = swing_low

    sl_distance_pct = abs((entry - stop_loss) / entry) * 100
    if sl_distance_pct <= 0:
        return None

    rr_ratio = abs(take_profit - entry) / abs(entry - stop_loss)
    if rr_ratio < bot_cfg["min_rr"]:
        return None

    capital_necesario = (config.RIESGO_POR_TRADE_USD / sl_distance_pct) * 100

    return {
        "symbol": symbol,
        "strategy": strategy_name,
        "timeframes": f"{timeframes['high'].upper()} → {timeframes['mid'].upper()} → {timeframes['low'].upper()}",
        "direction": "COMPRA (LONG)" if direction == "ALCISTA" else "VENTA (SHORT)",
        "probability": 100,
        "fibo_pct": fibo_pct,
        "range_pct": range_pct,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "sl_pct": round(sl_distance_pct, 2),
        "capital_usd": round(capital_necesario, 2),
        "rr": round(rr_ratio, 2),
    }


def diagnose_loss_reason(sig: dict, candles: List[dict], duration_min: float) -> str:
    """Genera un diagnóstico técnico objetivo de por qué tocó el Stop Loss."""
    reasons = []
    sl_pct = float(sig.get("sl_pct") or 0)
    fibo = float(sig.get("fibo_pct") or 50)
    rng = float(sig.get("range_pct") or 0)
    last_candle = candles[-1]
    is_long = "COMPRA" in sig["direction"]

    # 1. Barrido de liquidez por mecha
    if is_long and last_candle["close"] > float(sig["stop_loss"]):
        reasons.append("Barrido de mecha (SL perforado intravela y cierre por encima)")
    elif not is_long and last_candle["close"] < float(sig["stop_loss"]):
        reasons.append("Barrido de mecha (SL perforado intravela y cierre por debajo)")

    # 2. Stop Loss demasiado ajustado
    if sl_pct < 0.25:
        reasons.append(f"SL muy ajustado ({sl_pct}%) frente al ruido de mercado")

    # 3. Retroceso profundo o prematuro en Fibonacci
    if fibo > 58.0:
        reasons.append(f"Retroceso profundo ({fibo}%), impulso perdió fuerza")
    elif fibo < 39.0:
        reasons.append(f"Entrada prematura en Fibo ({fibo}%) antes de completar corrección")

    # 4. Tendencia mayor débil o caída abrupta
    if rng and rng < 0.55:
        reasons.append(f"Tendencia mayor con poca amplitud ({rng}%)")
    if duration_min <= 3.0:
        reasons.append(f"Reversión violenta en {duration_min:.1f} min")

    return " | ".join(reasons) if reasons else "Reversión estructural contra tendencia mayor"


def check_open_signals(market_candles_1m: Dict[str, List[dict]]) -> None:
    open_signals = sb_get_open_signals()
    now_utc = datetime.now(timezone.utc)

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

        created_dt = datetime.fromisoformat(sig["created_at"].replace("Z", "+00:00"))
        duration_min = max((now_utc - created_dt).total_seconds() / 60.0, 0.1)

        outcome = None
        res_r = 0.0
        loss_reason = None

        if is_long:
            if recent_low <= sl:
                outcome, res_r = "PERDIDA", -1.0
                loss_reason = diagnose_loss_reason(sig, candles, duration_min)
            elif recent_high >= tp:
                outcome, res_r = "GANADA", rr
        else:
            if recent_high >= sl:
                outcome, res_r = "PERDIDA", -1.0
                loss_reason = diagnose_loss_reason(sig, candles, duration_min)
            elif recent_low <= tp:
                outcome, res_r = "GANADA", rr

        if outcome:
            sb_close_signal(sig["id"], outcome, res_r, duration_min, loss_reason)
            won, total, win_rate = sb_get_win_rate_summary()
            badge = "✅ GANADA" if outcome == "GANADA" else "❌ PERDIDA"
            r_txt = f"+{res_r:.2f}R" if res_r > 0 else "-1.00R"
            reason_line = f"\n🔍 <b>Motivo técnico:</b> {loss_reason}" if loss_reason else ""
            send_telegram_message(
                f"🏁 <b>SEÑAL CERRADA: {sym}</b>\n"
                f"• <b>Estrategia:</b> {sig['strategy']} ({sig['direction']})\n"
                f"• <b>Resultado:</b> <b>{badge}</b> ({r_txt} en {duration_min:.0f}m)\n"
                f"• <b>Efectividad del Bot:</b> <b>{win_rate}%</b> ({won}/{total} ganadas)"
                f"{reason_line}"
            )


def run_monthly_ai_optimization(bot_cfg: dict) -> None:
    """Se ejecuta el último día de cada mes a las 23:50 (ARG) para auditar y auto-calibrar el bot."""
    now_arg = datetime.now(ARG_TZ)
    last_day = calendar.monthrange(now_arg.year, now_arg.month)[1]
    month_tag = now_arg.strftime("%Y-%m")

    if now_arg.day != last_day or now_arg.hour != 23 or now_arg.minute < 50:
        return
    if bot_cfg.get("last_monthly_report") == month_tag:
        return

    logging.info("📊 Iniciando cierre mensual y optimización con IA para %s...", month_tag)
    start_month_utc = datetime(now_arg.year, now_arg.month, 1, 0, 0, tzinfo=ARG_TZ).astimezone(timezone.utc).isoformat()

    try:
        url = f"{SUPABASE_URL}/rest/v1/senales_bot?created_at=gte.{start_month_utc}&status=in.(GANADA,PERDIDA)&select=*"
        rows = requests.get(url, headers=sb_headers(), timeout=10).json()
    except Exception as exc:
        logging.error("Error leyendo operaciones del mes: %s", exc)
        return

    total = len(rows)
    won = sum(1 for r in rows if r["status"] == "GANADA")
    lost_rows = [r for r in rows if r["status"] == "PERDIDA"]
    lost = len(lost_rows)
    win_rate = round((won / total * 100), 1) if total > 0 else 0.0
    net_r = round(sum(float(r.get("resultado_r") or 0) for r in rows), 2)

    loss_details = [
        {
            "symbol": r["symbol"],
            "strategy": r["strategy"],
            "fibo_pct": r.get("fibo_pct"),
            "sl_pct": r.get("sl_pct"),
            "rr": r.get("rr"),
            "duration_min": r.get("duration_min"),
            "loss_reason": r.get("loss_reason"),
        }
        for r in lost_rows[:30]
    ]

    ai_analysis = "No se configuró GEMINI_API_KEY; se mantienen los parámetros actuales."
    applied_changes_txt = "Sin cambios automáticos."

    if GEMINI_API_KEY and total > 0:
        prompt = (
            f"Sos un ingeniero cuantitativo de trading algorítmico. Analizá los resultados del mes {month_tag} de este bot de crypto:\n"
            f"- Entradas cerradas: {total} | Ganadas: {won} | Perdidas: {lost} | Efectividad: {win_rate}% | Resultado neto: {net_r}R\n"
            f"- Parámetros actuales: {json.dumps({k: bot_cfg[k] for k in ['fibo_min', 'fibo_max', 'min_range_pct', 'sl_buffer_pct', 'min_rr', 'cooldown_minutes']})}\n"
            f"- Detalle técnico de las pérdidas: {json.dumps(loss_details, ensure_ascii=False)}\n\n"
            "Respondé EXCLUSIVAMENTE en formato JSON válido con esta estructura exacta:\n"
            "{\n"
            '  "diagnostico_tecnico": "Explicación concisa en español (máx 4 líneas) de por qué se perdieron las operaciones.",\n'
            '  "nuevos_parametros": {\n'
            '    "fibo_min": 38.0,\n'
            '    "fibo_max": 61.8,\n'
            '    "min_range_pct": 0.40,\n'
            '    "sl_buffer_pct": 0.15,\n'
            '    "min_rr": 1.2,\n'
            '    "cooldown_minutes": 30\n'
            "  }\n"
            "}"
        )
        try:
            g_url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_API_KEY}"
            g_resp = requests.post(
                g_url,
                json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"responseMimeType": "application/json"}},
                timeout=20,
            )
            g_resp.raise_for_status()
            raw_text = g_resp.json()["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(raw_text)
            ai_analysis = parsed.get("diagnostico_tecnico", ai_analysis)
            np = parsed.get("nuevos_parametros", {})

            # Límites de seguridad estrictos para evitar calibraciones extremas
            safe_updates = {
                "fibo_min": max(30.0, min(45.0, float(np.get("fibo_min", bot_cfg["fibo_min"])))),
                "fibo_max": max(55.0, min(68.0, float(np.get("fibo_max", bot_cfg["fibo_max"])))),
                "min_range_pct": max(0.25, min(0.80, float(np.get("min_range_pct", bot_cfg["min_range_pct"])))),
                "sl_buffer_pct": max(0.05, min(0.35, float(np.get("sl_buffer_pct", bot_cfg["sl_buffer_pct"])))),
                "min_rr": max(1.0, min(2.0, float(np.get("min_rr", bot_cfg["min_rr"])))),
                "cooldown_minutes": int(max(15, min(60, int(np.get("cooldown_minutes", bot_cfg["cooldown_minutes"]))))),
                "last_monthly_report": month_tag,
            }
            sb_update_bot_config(safe_updates)
            applied_changes_txt = (
                f"• Zona Fibo: <b>{safe_updates['fibo_min']}% - {safe_updates['fibo_max']}%</b>\n"
                f"• Rango mínimo tendencia: <b>{safe_updates['min_range_pct']}%</b>\n"
                f"• Buffer Stop Loss: <b>{safe_updates['sl_buffer_pct']}%</b>\n"
                f"• R:R mínimo exigido: <b>1:{safe_updates['min_rr']}</b>\n"
                f"• Cooldown: <b>{safe_updates['cooldown_minutes']} min</b>"
            )
        except Exception as exc:
            logging.error("Error en optimización mensual Gemini: %s", exc)
            sb_update_bot_config({"last_monthly_report": month_tag})
    else:
        sb_update_bot_config({"last_monthly_report": month_tag})

    report_msg = (
        f"📅 <b>INFORME MENSUAL DEL BOT ({month_tag})</b>\n\n"
        f"📊 <b>Rendimiento del Mes:</b>\n"
        f"• Entradas cerradas: <b>{total}</b>\n"
        f"• Ganadas: <b>{won} ✅</b> | Perdidas: <b>{lost} ❌</b>\n"
        f"• Efectividad: <b>{win_rate}%</b> | Balance: <b>{net_r:+.2f}R</b>\n\n"
        f"🧠 <b>Diagnóstico Técnico (IA):</b>\n{ai_analysis}\n\n"
        f"⚙️ <b>Ajustes Aplicados para el Próximo Mes:</b>\n{applied_changes_txt}"
    )
    send_telegram_message(report_msg)


def format_alert_message(sig: dict, win_rate: float, total_closed: int) -> str:
    emoji = "🟢" if "COMPRA" in sig["direction"] else "🔴"
    eff_line = f"\n📈 <b>Efectividad Histórica del Bot:</b> <b>{win_rate}%</b> ({total_closed} cerradas)" if total_closed > 0 else ""
    return (
        f"{emoji} <b>SEÑAL EN VIVO: {sig['symbol']}</b>\n"
        f"📊 <b>Estilo:</b> {sig['strategy']} ({sig['timeframes']})\n"
        f"🎯 <b>Acción:</b> {sig['direction']} | <b>Confluencia:</b> {sig['probability']}%\n\n"
        f"📐 <b>Confirmaciones:</b>\n"
        f"• Tendencia Mayor: Alineada ({sig['range_pct']}%)\n"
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
    logging.info("🚀 Hilo continuo iniciado con auto-optimización mensual IA.")
    send_telegram_message(
        f"⚡ <b>Escáner 24/7 + Auto-Optimización IA Activo</b>\n"
        f"• Diagnóstico técnico por pérdida: <b>Activado</b>\n"
        f"• Cierre e informe mensual automático: <b>Último día del mes 23:50h</b>"
    )

    all_intervals = {"1w", "1d", "1h", "5m", "1m"}

    while True:
        try:
            now = datetime.now(timezone.utc)
            bot_cfg = sb_get_bot_config()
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
                    signal = evaluate_strategy(symbol, strat_name, tfs, data_cache, bot_cfg)
                    if not signal:
                        continue

                    cache_key = f"{symbol}_{strat_name}_{signal['direction']}"
                    last_sent = sent_alerts_cache.get(cache_key)

                    if not last_sent or (now - last_sent) >= timedelta(minutes=bot_cfg["cooldown_minutes"]):
                        sb_insert_signal(signal)
                        _, total_c, win_r = sb_get_win_rate_summary()
                        if send_telegram_message(format_alert_message(signal, win_r, total_c)):
                            sent_alerts_cache[cache_key] = now
                            stats["alerts_sent"] += 1

            check_open_signals(candles_1m_map)
            run_monthly_ai_optimization(bot_cfg)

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
