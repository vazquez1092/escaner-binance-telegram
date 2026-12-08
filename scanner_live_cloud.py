"""
Escáner Multitemporal 24/7 Calibrado (Scalping + Day Trading: Estructura + Fibo + Rechazo EMA 50 + RSI 14)
con Diagnóstico Técnico de Pérdidas y Auto-Optimización Mensual con Gemini AI.
"""
import os
import re
import html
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

# Scalping y Day Trading activos con filtro de Rechazo EMA 50 + RSI(14) + Tope 3.5R
STRATEGIES = {
    "SCALPING": {"high": "1h", "mid": "5m", "low": "1m"},
    "DAY TRADING": {"high": "1d", "mid": "1h", "low": "5m"},
}

DEFAULT_BOT_CONFIG = {
    "fibo_min": 32.0,
    "fibo_max": 61.8,
    "min_range_pct": 0.35,
    "sl_buffer_pct": 0.20,
    "min_rr": 1.15,
    "cooldown_minutes": 45,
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
    """Lee los parámetros calibrados desde Supabase."""
    cfg = DEFAULT_BOT_CONFIG.copy()
    if not SUPABASE_URL or not SUPABASE_KEY:
        return cfg
    try:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/bot_config",
            headers=sb_headers(),
            params={"id": "eq.1", "select": "*"},
            timeout=6,
        )
        if r.status_code == 200 and isinstance(r.json(), list) and r.json():
            row = r.json()[0]
            for k in cfg:
                if row.get(k) is not None:
                    cfg[k] = float(row[k]) if isinstance(cfg[k], float) else (int(row[k]) if isinstance(cfg[k], int) else row[k])
    except Exception as exc:
        logging.warning("Usando configuración calibrada por defecto: %s", exc)
    return cfg


def sb_update_bot_config(updates: dict) -> None:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return
    try:
        updates["updated_at"] = datetime.now(timezone.utc).isoformat()
        requests.patch(
            f"{SUPABASE_URL}/rest/v1/bot_config",
            headers=sb_headers(),
            params={"id": "eq.1"},
            json=updates,
            timeout=8,
        ).raise_for_status()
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
        return data[0] if isinstance(data, list) and data else None
    except Exception as exc:
        logging.error("Error guardando señal en Supabase: %s", exc)
        return None


def sb_get_open_signals() -> List[dict]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return []
    try:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/senales_bot",
            headers=sb_headers(),
            params={"status": "eq.ABIERTA", "select": "*"},
            timeout=8,
        )
        r.raise_for_status()
        data = r.json()
        return data if isinstance(data, list) else []
    except Exception as exc:
        logging.error("Error leyendo señales abiertas: %s", exc)
        return []


def sb_close_signal(sig_id: str, status: str, resultado_r: float, duration_min: float, loss_reason: Optional[str] = None) -> None:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return
    try:
        payload = {
            "status": status,
            "resultado_r": round(resultado_r, 2),
            "duration_min": round(duration_min, 1),
            "loss_reason": loss_reason,
            "closed_at": datetime.now(timezone.utc).isoformat(),
        }
        requests.patch(
            f"{SUPABASE_URL}/rest/v1/senales_bot",
            headers=sb_headers(),
            params={"id": f"eq.{sig_id}"},
            json=payload,
            timeout=8,
        ).raise_for_status()
    except Exception as exc:
        logging.error("Error cerrando señal %s: %s", sig_id, exc)


def sb_get_win_rate_summary() -> Tuple[int, int, float]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return 0, 0, 0.0
    try:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/senales_bot",
            headers=sb_headers(),
            params={"status": "in.(GANADA,PERDIDA)", "select": "status"},
            timeout=8,
        )
        r.raise_for_status()
        rows = r.json()
        if not isinstance(rows, list):
            return 0, 0, 0.0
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


def calculate_rsi(closes: List[float], period: int = 14) -> Optional[float]:
    if len(closes) < period + 1:
        return None
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    gains = [max(d, 0.0) for d in deltas]
    losses = [abs(min(d, 0.0)) for d in deltas]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(deltas)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period

    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 1)


def analyze_trend_direction(klines: List[dict], min_range_pct: float) -> Tuple[str, float]:
    recent = klines[-30:]
    half = len(recent) // 2
    first_half, second_half = recent[:half], recent[half:]

    high_1 = max(c["high"] for c in first_half)
    low_1 = min(c["low"] for c in first_half)
    high_2 = max(c["high"] for c in second_half)
    low_2 = min(c["low"] for c in second_half)
    last_close = recent[-1]["close"]

    # Confirmar que la tendencia mayor tenga pendiente real (EMA 50 alineada)
    closes_h = [c["close"] for c in klines]
    ema_h = calculate_ema(closes_h, 50)
    if not ema_h:
        return "RANGO", 0.0

    total_range_pct = round(((max(high_1, high_2) - min(low_1, low_2)) / last_close) * 100, 3)
    if total_range_pct < min_range_pct:
        return "RANGO", total_range_pct

    if high_2 > high_1 and low_2 > low_1 and last_close > ema_h[-1]:
        return "ALCISTA", total_range_pct
    if high_2 < high_1 and low_2 < low_1 and last_close < ema_h[-1]:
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
    k_high = data_cache.get(timeframes["high"])
    k_mid = data_cache.get(timeframes["mid"])
    k_low = data_cache.get(timeframes["low"])
    if not k_high or not k_mid or not k_low:
        return None

    # Paso 1: Tendencia mayor sólida y alineada con su EMA 50
    direction, range_pct = analyze_trend_direction(k_high, bot_cfg["min_range_pct"])
    if direction == "RANGO":
        return None

    # Paso 2: Retroceso saludable de Fibonacci en marco medio (32.0% - 61.8%)
    fibo_valid, fibo_pct, swing_low, swing_high = analyze_fibonacci_pullback(
        k_mid, direction, bot_cfg["fibo_min"], bot_cfg["fibo_max"]
    )
    if not fibo_valid:
        return None

    # Paso 3: Gatillo de rechazo en EMA 50 + Filtro RSI(14) en temporalidad de ejecución
    low_closes = [c["close"] for c in k_low]
    ema_50_series = calculate_ema(low_closes, 50)
    rsi_14 = calculate_rsi(low_closes, 14)
    if not ema_50_series or rsi_14 is None:
        return None

    last_candle = k_low[-1]
    prev_candle = k_low[-2]
    last_close = last_candle["close"]
    last_ema = ema_50_series[-1]

    # Verificar acercamiento real a la EMA 50 en las últimas 4 velas (pullback real)
    recent_4 = k_low[-4:]
    near_ema = any(abs(c["low"] - last_ema) / last_ema <= 0.0025 or abs(c["high"] - last_ema) / last_ema <= 0.0025 for c in recent_4)
    if not near_ema:
        return None

    if direction == "ALCISTA":
        candle_ok = last_close > last_ema and last_close > last_candle["open"] and last_close > prev_candle["close"]
        rsi_ok = 42.0 <= rsi_14 <= 64.0
    else:
        candle_ok = last_close < last_ema and last_close < last_candle["open"] and last_close < prev_candle["close"]
        rsi_ok = 36.0 <= rsi_14 <= 58.0

    if not (candle_ok and rsi_ok):
        return None

    # Paso 4: Cálculo de Stop Loss holgado y Take Profit realista (acotado entre min_rr y 3.5R)
    entry = last_close
    buffer_mult = bot_cfg["sl_buffer_pct"] / 100.0
    if direction == "ALCISTA":
        stop_loss = min(c["low"] for c in k_low[-12:]) * (1.0 - buffer_mult)
        risk_dist = abs(entry - stop_loss)
        raw_tp = swing_high
        max_tp = entry + (risk_dist * 3.5)
        take_profit = min(raw_tp, max_tp)
    else:
        stop_loss = max(c["high"] for c in k_low[-12:]) * (1.0 + buffer_mult)
        risk_dist = abs(entry - stop_loss)
        raw_tp = swing_low
        min_tp = entry - (risk_dist * 3.5)
        take_profit = max(raw_tp, min_tp)

    sl_distance_pct = (risk_dist / entry) * 100
    if sl_distance_pct < 0.14:
        return None

    rr_ratio = abs(take_profit - entry) / risk_dist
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
        "rsi_14": rsi_14,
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

    if is_long and last_candle["close"] > float(sig["stop_loss"]):
        reasons.append("Barrido de mecha (SL perforado intravela y cierre por encima)")
    elif not is_long and last_candle["close"] < float(sig["stop_loss"]):
        reasons.append("Barrido de mecha (SL perforado intravela y cierre por debajo)")

    if sl_pct < 0.25:
        reasons.append(f"SL ajustado ({sl_pct}%) frente a volatilidad")

    if fibo > 58.0:
        reasons.append(f"Retroceso profundo ({fibo}%), impulso perdió fuerza")
    elif fibo < 35.0:
        reasons.append(f"Entrada prematura en Fibo ({fibo}%)")

    if rng and rng < 0.45:
        reasons.append(f"Tendencia mayor con poca amplitud ({rng}%)")
    if duration_min <= 3.0:
        reasons.append(f"Reversión violenta en {duration_min:.1f} min")

    return " | ".join(reasons) if reasons else "Reversión estructural contra tendencia mayor"


def check_open_signals(market_candles_1m: Dict[str, List[dict]], open_signals: List[dict]) -> None:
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
            reason_line = f"\n🔍 <b>Motivo técnico:</b> {html.escape(loss_reason)}" if loss_reason else ""
            send_telegram_message(
                f"🏁 <b>SEÑAL CERRADA: {sym}</b>\n"
                f"• <b>Estrategia:</b> {sig['strategy']} ({sig['direction']})\n"
                f"• <b>Resultado:</b> <b>{badge}</b> ({r_txt} en {duration_min:.0f}m)\n"
                f"• <b>Efectividad del Bot:</b> <b>{win_rate}%</b> ({won}/{total} ganadas)"
                f"{reason_line}"
            )


def run_monthly_ai_optimization(bot_cfg: dict, force_test: bool = False) -> Tuple[bool, str]:
    """Ejecuta la auditoría mensual con Gemini AI autodetectando los modelos activos en la cuenta."""
    now_arg = datetime.now(ARG_TZ)
    last_day = calendar.monthrange(now_arg.year, now_arg.month)[1]
    month_tag = now_arg.strftime("%Y-%m")

    if not force_test:
        if now_arg.day != last_day or now_arg.hour != 23 or now_arg.minute < 50:
            return False, "No es horario de cierre."
        if bot_cfg.get("last_monthly_report") == month_tag:
            return False, "Informe mensual ya enviado."

    logging.info("📊 Generando informe mensual con Gemini AI (test=%s)...", force_test)
    start_month_utc = datetime(now_arg.year, now_arg.month, 1, 0, 0, tzinfo=ARG_TZ).astimezone(timezone.utc).isoformat()

    try:
        resp = requests.get(
            f"{SUPABASE_URL}/rest/v1/senales_bot",
            headers=sb_headers(),
            params={
                "created_at": f"gte.{start_month_utc}",
                "status": "in.(GANADA,PERDIDA)",
                "select": "*",
            },
            timeout=10,
        )
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list):
            return False, f"Respuesta inesperada de Supabase: {rows}"
    except Exception as exc:
        logging.error("Error leyendo Supabase: %s", exc)
        return False, f"Error leyendo Supabase: {exc}"

    total = len(rows)
    won = sum(1 for r in rows if r.get("status") == "GANADA")
    lost_rows = [r for r in rows if r.get("status") == "PERDIDA"]
    lost = len(lost_rows)
    win_rate = round((won / total * 100), 1) if total > 0 else 0.0
    net_r = round(sum(float(r.get("resultado_r") or 0) for r in rows), 2)

    loss_details = [
        {
            "symbol": r.get("symbol"),
            "strategy": r.get("strategy"),
            "fibo_pct": r.get("fibo_pct"),
            "sl_pct": r.get("sl_pct"),
            "rr": r.get("rr"),
            "duration_min": r.get("duration_min"),
            "loss_reason": r.get("loss_reason") or "Reversión contra tendencia",
        }
        for r in lost_rows[:30]
    ]

    ai_analysis = "Sin datos suficientes aún."
    applied_changes_txt = "Sin cambios aplicados."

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
            '    "fibo_min": 32.0,\n'
            '    "fibo_max": 61.8,\n'
            '    "min_range_pct": 0.35,\n'
            '    "sl_buffer_pct": 0.20,\n'
            '    "min_rr": 1.15,\n'
            '    "cooldown_minutes": 45\n'
            "  }\n"
            "}"
        )
        try:
            parsed = None
            last_err = None

            # 1. Consultar dinámicamente los modelos activos habilitados en la clave
            candidate_models = ["gemini-3-flash-preview", "gemini-2.5-flash-lite", "gemini-flash-latest"]
            try:
                m_resp = requests.get(
                    "https://generativelanguage.googleapis.com/v1beta/models",
                    params={"key": GEMINI_API_KEY},
                    timeout=10,
                )
                if m_resp.status_code == 200:
                    active_flash = [
                        m["name"].replace("models/", "")
                        for m in m_resp.json().get("models", [])
                        if "generateContent" in m.get("supportedGenerationMethods", [])
                        and ("flash" in m["name"].lower() or "gemini-3" in m["name"].lower())
                        and not m["name"].lower().endswith("models/gemini-2.5-flash")
                    ]
                    if active_flash:
                        candidate_models = active_flash + candidate_models
            except Exception:
                pass

            # 2. Probar con el primer modelo disponible que responda 200 OK
            for model_name in dict.fromkeys(candidate_models):
                g_url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
                g_resp = requests.post(
                    g_url,
                    params={"key": GEMINI_API_KEY},
                    json={
                        "contents": [{"parts": [{"text": prompt}]}],
                        "generationConfig": {"responseMimeType": "application/json"},
                    },
                    timeout=25,
                )
                if g_resp.status_code == 200:
                    raw_text = g_resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                    parsed = json.loads(raw_text)
                    logging.info("✅ Informe generado con modelo: %s", model_name)
                    break
                last_err = f"{model_name} -> HTTP {g_resp.status_code}: {g_resp.text[:160]}"

            if not parsed:
                return False, f"Error llamando a Gemini API: {last_err}"

            ai_analysis = html.escape(str(parsed.get("diagnostico_tecnico", ai_analysis)))
            np = parsed.get("nuevos_parametros", {})

            safe_updates = {
                "fibo_min": max(28.0, min(45.0, float(np.get("fibo_min", bot_cfg["fibo_min"])))),
                "fibo_max": max(52.0, min(65.0, float(np.get("fibo_max", bot_cfg["fibo_max"])))),
                "min_range_pct": max(0.30, min(0.90, float(np.get("min_range_pct", bot_cfg["min_range_pct"])))),
                "sl_buffer_pct": max(0.10, min(0.40, float(np.get("sl_buffer_pct", bot_cfg["sl_buffer_pct"])))),
                "min_rr": max(1.1, min(2.5, float(np.get("min_rr", bot_cfg["min_rr"])))),
                "cooldown_minutes": int(max(20, min(90, int(np.get("cooldown_minutes", bot_cfg["cooldown_minutes"]))))),
            }
            if not force_test:
                safe_updates["last_monthly_report"] = month_tag
                sb_update_bot_config(safe_updates)

            modo_lbl = "(Vista previa sugerida por IA)" if force_test else "(Aplicados en Supabase)"
            applied_changes_txt = (
                f"<i>{modo_lbl}</i>\n"
                f"• Zona Fibo: <b>{safe_updates['fibo_min']}% - {safe_updates['fibo_max']}%</b>\n"
                f"• Rango mínimo tendencia: <b>{safe_updates['min_range_pct']}%</b>\n"
                f"• Buffer Stop Loss: <b>{safe_updates['sl_buffer_pct']}%</b>\n"
                f"• R:R mínimo exigido: <b>1:{safe_updates['min_rr']}</b>\n"
                f"• Cooldown: <b>{safe_updates['cooldown_minutes']} min</b>"
            )
        except Exception as exc:
            logging.error("Error llamando a Gemini API: %s", exc)
            return False, f"Error llamando a Gemini API: {exc}"
    elif not force_test:
        sb_update_bot_config({"last_monthly_report": month_tag})

    header_title = "🧪 <b>PRUEBA INFORME MENSUAL IA" if force_test else "📅 <b>INFORME MENSUAL DEL BOT"
    report_msg = (
        f"{header_title} ({month_tag})</b>\n\n"
        f"📊 <b>Rendimiento del Mes:</b>\n"
        f"• Entradas cerradas: <b>{total}</b>\n"
        f"• Ganadas: <b>{won} ✅</b> | Perdidas: <b>{lost} ❌</b>\n"
        f"• Efectividad: <b>{win_rate}%</b> | Balance: <b>{net_r:+.2f}R</b>\n\n"
        f"🧠 <b>Diagnóstico Técnico (Gemini AI):</b>\n{ai_analysis}\n\n"
        f"⚙️ <b>Ajustes para el Próximo Mes:</b>\n{applied_changes_txt}"
    )
    ok = send_telegram_message(report_msg)
    return ok, "Informe enviado a Telegram correctamente." if ok else "Falló el envío a Telegram."


def format_alert_message(sig: dict, win_rate: float, total_closed: int) -> str:
    emoji = "🟢" if "COMPRA" in sig["direction"] else "🔴"
    eff_line = f"\n📈 <b>Efectividad Histórica del Bot:</b> <b>{win_rate}%</b> ({total_closed} cerradas)" if total_closed > 0 else ""
    return (
        f"{emoji} <b>SEÑAL CALIBRADA: {sig['symbol']}</b>\n"
        f"📊 <b>Estilo:</b> {sig['strategy']} ({sig['timeframes']})\n"
        f"🎯 <b>Acción:</b> {sig['direction']} | <b>Filtro:</b> Rechazo EMA50 + RSI {sig['rsi_14']}\n\n"
        f"📐 <b>Confirmaciones:</b>\n"
        f"• Tendencia Mayor + EMA50: Alineada ({sig['range_pct']}%)\n"
        f"• Retroceso Fibo: <b>{sig['fibo_pct']}%</b>\n"
        f"• Gatillo: Rechazo EMA 50 + RSI <b>{sig['rsi_14']}</b>\n\n"
        f"💰 <b>Plan de Ejecución:</b>\n"
        f"• <b>Entrada:</b> <code>{sig['entry']:.4f}</code>\n"
        f"• <b>Stop Loss:</b> <code>{sig['stop_loss']:.4f}</code> (-{sig['sl_pct']}%)\n"
        f"• <b>Take Profit:</b> <code>{sig['take_profit']:.4f}</code> (R:R 1:{sig['rr']})\n"
        f"• <b>Posición (Riesgo ${config.RIESGO_POR_TRADE_USD}):</b> <b>${sig['capital_usd']} USD</b>"
        f"{eff_line}"
    )


def scanner_worker():
    logging.info("🚀 Hilo continuo calibrado iniciado (Scalping + Day Trading + RSI + Rechazo EMA50).")
    send_telegram_message(
        f"🎯 <b>Motor Calibrado Activo (Equilibrado)</b>\n"
        f"• Estrategias: <b>Scalping (1H→5M→1M) + Day (1D→1H→5M)</b>\n"
        f"• Filtros: <b>Fibo 32–61.8% + Rechazo EMA 50 + RSI(14)</b>\n"
        f"• Límite: <b>Máx. 1 operación abierta por par</b>"
    )

    all_intervals = {"1d", "1h", "5m", "1m"}

    while True:
        try:
            now = datetime.now(timezone.utc)
            bot_cfg = sb_get_bot_config()
            open_signals = sb_get_open_signals()
            open_symbols = {s["symbol"] for s in open_signals}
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

                # No abrir otra operación en el mismo par mientras ya haya una abierta
                if symbol in open_symbols:
                    continue

                for strat_name, tfs in STRATEGIES.items():
                    signal = evaluate_strategy(symbol, strat_name, tfs, data_cache, bot_cfg)
                    if not signal:
                        continue

                    cache_key = f"{symbol}_{strat_name}_{signal['direction']}"
                    last_sent = sent_alerts_cache.get(cache_key)

                    if not last_sent or (now - last_sent) >= timedelta(minutes=bot_cfg["cooldown_minutes"]):
                        sb_insert_signal(signal)
                        open_symbols.add(symbol)
                        _, total_c, win_r = sb_get_win_rate_summary()
                        if send_telegram_message(format_alert_message(signal, win_r, total_c)):
                            sent_alerts_cache[cache_key] = now
                            stats["alerts_sent"] += 1

            check_open_signals(candles_1m_map, open_signals)
            run_monthly_ai_optimization(bot_cfg, force_test=False)

            stats["cycles"] += 1
            stats["last_scan"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        except Exception as exc:
            logging.exception("Error controlado en ciclo continuo: %s", exc)

        time.sleep(config.SCAN_INTERVAL_SECONDS)


class HealthHandler(BaseHTTPRequestHandler):
    def _send_text(self, text: str, status: int = 200):
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/test-informe"):
            def _bg_test():
                cfg = sb_get_bot_config()
                ok, msg = run_monthly_ai_optimization(cfg, force_test=True)
                logging.info("Resultado prueba informe IA: %s - %s", ok, msg)

            threading.Thread(target=_bg_test, daemon=True).start()
            self._send_text("OK: Procesando informe con Gemini AI. Revisá tu Telegram en 5 segundos.")
            return

        body = f"OK | Ciclos: {stats['cycles']} | Alertas: {stats['alerts_sent']} | Ultimo escaneo: {stats['last_scan']}"
        self._send_text(body)

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    worker = threading.Thread(target=scanner_worker, daemon=True)
    worker.start()

    port = int(os.getenv("PORT", "10000"))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    logging.info("🌐 Servidor de salud escuchando en puerto %d", port)
    server.serve_forever()
