"""
Escáner Cuantitativo 24/7 (Estrategia Swing Trend-Following 1D -> 4H):
Ruptura Canal Donchian(20) + Cruce EMA 20/50 + Fuerza ADX(14) + RSI(14) + Gestión Dinámica por ATR(14) (R:R 1:2.5),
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

# Estrategia única de alta fiabilidad en temporalidades mayores (sin ruido de 1M/5M)
STRATEGIES = {
    "SWING 4H": {"high": "1d", "exec": "4h"},
}

DEFAULT_BOT_CONFIG = {
    "donchian_period": 20,
    "adx_min": 22.0,
    "atr_sl_mult": 2.0,
    "min_rr": 2.5,
    "cooldown_minutes": 240,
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
    """Lee parámetros desde Supabase manteniendo valores seguros para Swing 4H."""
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
            if row.get("last_monthly_report") is not None:
                cfg["last_monthly_report"] = str(row["last_monthly_report"])
            if row.get("min_rr") is not None and float(row["min_rr"]) >= 2.0:
                cfg["min_rr"] = float(row["min_rr"])
            if row.get("cooldown_minutes") is not None and int(row["cooldown_minutes"]) >= 120:
                cfg["cooldown_minutes"] = int(row["cooldown_minutes"])
    except Exception as exc:
        logging.warning("Usando configuración Swing 4H por defecto: %s", exc)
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
            "fibo_pct": sig["adx_14"],       # Guardamos ADX(14) en métrica de fuerza
            "range_pct": sig["atr_pct"],     # Guardamos volatilidad ATR%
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


def fetch_klines(symbol: str, interval: str, limit: int = 120) -> Optional[List[dict]]:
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


def calculate_ema(closes: List[float], period: int) -> List[float]:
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


def calculate_atr(klines: List[dict], period: int = 14) -> Optional[float]:
    """Calcula el Average True Range (ATR) suavizado de Wilder."""
    if len(klines) < period + 1:
        return None
    trs = []
    for i in range(1, len(klines)):
        high = klines[i]["high"]
        low = klines[i]["low"]
        prev_close = klines[i - 1]["close"]
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        trs.append(tr)

    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


def calculate_adx(klines: List[dict], period: int = 14) -> Optional[float]:
    """Calcula el ADX(14) de Wilder para filtrar mercados en rango."""
    if len(klines) < (period * 2) + 1:
        return None

    trs, plus_dms, minus_dms = [], [], []
    for i in range(1, len(klines)):
        up_move = klines[i]["high"] - klines[i - 1]["high"]
        down_move = klines[i - 1]["low"] - klines[i]["low"]
        plus_dm = up_move if (up_move > down_move and up_move > 0) else 0.0
        minus_dm = down_move if (down_move > up_move and down_move > 0) else 0.0

        high, low, prev_close = klines[i]["high"], klines[i]["low"], klines[i - 1]["close"]
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))

        trs.append(tr)
        plus_dms.append(plus_dm)
        minus_dms.append(minus_dm)

    sm_tr = sum(trs[:period])
    sm_plus = sum(plus_dms[:period])
    sm_minus = sum(minus_dms[:period])

    dxs = []
    for i in range(period, len(trs)):
        sm_tr = sm_tr - (sm_tr / period) + trs[i]
        sm_plus = sm_plus - (sm_plus / period) + plus_dms[i]
        sm_minus = sm_minus - (sm_minus / period) + minus_dms[i]
        if sm_tr == 0:
            continue
        pdi = 100.0 * (sm_plus / sm_tr)
        mdi = 100.0 * (sm_minus / sm_tr)
        denom = pdi + mdi
        if denom > 0:
            dxs.append(100.0 * abs(pdi - mdi) / denom)

    if len(dxs) < period:
        return None
    adx = sum(dxs[:period]) / period
    for dx in dxs[period:]:
        adx = (adx * (period - 1) + dx) / period
    return round(adx, 1)


def evaluate_swing_4h_strategy(symbol: str, data_cache: dict, bot_cfg: dict) -> Optional[dict]:
    """
    Estrategia Swing Trend-Following (1D -> 4H):
    1. Filtro Macro 1D: Precio alineado con EMA 50 diaria.
    2. Fuerza Tendencial 4H: EMA 20 > EMA 50 (Long) / EMA 20 < EMA 50 (Short) + ADX(14) >= 22.
    3. Gatillo 4H: Ruptura de Canal Donchian(20) + RSI(14) con impulso sano.
    4. Gestión ATR(14): SL = 2.0 * ATR(14) | TP = 2.5 * Riesgo (R:R 1:2.5).
    """
    k_1d = data_cache.get("1d")
    k_4h = data_cache.get("4h")
    if not k_1d or not k_4h or len(k_1d) < 55 or len(k_4h) < 55:
        return None

    # 1. Sesgo Macro en 1D (EMA 50 diaria)
    closes_1d = [c["close"] for c in k_1d]
    ema50_1d = calculate_ema(closes_1d, 50)
    if not ema50_1d:
        return None
    price_1d = closes_1d[-1]
    macro_bull = price_1d > ema50_1d[-1]
    macro_bear = price_1d < ema50_1d[-1]

    # 2. Estructura, Fuerza (ADX) e Impulso (RSI) en 4H
    closes_4h = [c["close"] for c in k_4h]
    ema20_4h = calculate_ema(closes_4h, 20)
    ema50_4h = calculate_ema(closes_4h, 50)
    adx_14 = calculate_adx(k_4h, 14)
    rsi_14 = calculate_rsi(closes_4h, 14)
    atr_14 = calculate_atr(k_4h, 14)

    if not ema20_4h or not ema50_4h or adx_14 is None or rsi_14 is None or not atr_14:
        return None

    # Exigir tendencia real con fuerza (evita rangos laterales)
    if adx_14 < bot_cfg["adx_min"]:
        return None

    # 3. Ruptura de Canal Donchian(20) sobre las 20 velas previas de 4H
    donchian_n = int(bot_cfg["donchian_period"])
    lookback = k_4h[-(donchian_n + 1):-1]
    donchian_high = max(c["high"] for c in lookback)
    donchian_low = min(c["low"] for c in lookback)

    last_candle = k_4h[-1]
    entry = last_candle["close"]

    is_long = (
        macro_bull
        and ema20_4h[-1] > ema50_4h[-1]
        and entry > donchian_high
        and 52.0 <= rsi_14 <= 72.0
    )
    is_short = (
        macro_bear
        and ema20_4h[-1] < ema50_4h[-1]
        and entry < donchian_low
        and 28.0 <= rsi_14 <= 48.0
    )

    if not (is_long or is_short):
        return None

    # 4. Stop Loss y Take Profit dinámicos por ATR(14) -> R:R 1:2.5
    risk_dist = atr_14 * bot_cfg["atr_sl_mult"]
    rr_target = bot_cfg["min_rr"]
    reward_dist = risk_dist * rr_target

    if is_long:
        direction = "COMPRA (LONG)"
        stop_loss = entry - risk_dist
        take_profit = entry + reward_dist
    else:
        direction = "VENTA (SHORT)"
        stop_loss = entry + risk_dist
        take_profit = entry - reward_dist

    sl_distance_pct = (risk_dist / entry) * 100
    atr_pct = (atr_14 / entry) * 100
    if sl_distance_pct <= 0.25:
        return None

    capital_necesario = (config.RIESGO_POR_TRADE_USD / sl_distance_pct) * 100

    return {
        "symbol": symbol,
        "strategy": "SWING 4H",
        "timeframes": "1D → 4H",
        "direction": direction,
        "adx_14": adx_14,
        "atr_pct": round(atr_pct, 2),
        "rsi_14": rsi_14,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "sl_pct": round(sl_distance_pct, 2),
        "capital_usd": round(capital_necesario, 2),
        "rr": round(rr_target, 2),
    }


def diagnose_loss_reason(sig: dict, candles_4h: List[dict], duration_min: float) -> str:
    """Diagnóstico técnico en marco 4H."""
    reasons = []
    adx_val = float(sig.get("fibo_pct") or 0)
    last_candle = candles_4h[-1]
    is_long = "COMPRA" in sig["direction"]

    if is_long and last_candle["close"] > float(sig["stop_loss"]):
        reasons.append("Barrido de mecha extrema en 4H (cierre por encima de 2×ATR)")
    elif not is_long and last_candle["close"] < float(sig["stop_loss"]):
        reasons.append("Barrido de mecha extrema en 4H (cierre por debajo de 2×ATR)")

    if adx_val and adx_val < 25.0:
        reasons.append(f"Falsa ruptura con ADX moderado ({adx_val})")

    hours = duration_min / 60.0
    reasons.append(f"Agotamiento de impulso tras {hours:.1f}h")
    return " | ".join(reasons)


def check_open_signals(market_candles_4h: Dict[str, List[dict]], open_signals: List[dict]) -> None:
    """Evalúa cierres contra las últimas 2 velas de 4H para evitar ruido intravela."""
    now_utc = datetime.now(timezone.utc)

    for sig in open_signals:
        sym = sig["symbol"]
        candles = market_candles_4h.get(sym)
        if not candles:
            continue

        recent_high = max(c["high"] for c in candles[-2:])
        recent_low = min(c["low"] for c in candles[-2:])
        tp = float(sig["take_profit"])
        sl = float(sig["stop_loss"])
        rr = float(sig.get("rr") or 2.5)
        is_long = "COMPRA" in sig["direction"]

        created_dt = datetime.fromisoformat(sig["created_at"].replace("Z", "+00:00"))
        duration_min = max((now_utc - created_dt).total_seconds() / 60.0, 1.0)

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
            hours = duration_min / 60.0
            reason_line = f"\n🔍 <b>Motivo técnico:</b> {html.escape(loss_reason)}" if loss_reason else ""
            send_telegram_message(
                f"🏁 <b>SEÑAL CERRADA: {sym}</b>\n"
                f"• <b>Estrategia:</b> {sig['strategy']} ({sig['direction']})\n"
                f"• <b>Resultado:</b> <b>{badge}</b> ({r_txt} en {hours:.1f}h)\n"
                f"• <b>Efectividad del Bot:</b> <b>{win_rate}%</b> ({won}/{total} ganadas)"
                f"{reason_line}"
            )


def run_monthly_ai_optimization(bot_cfg: dict, force_test: bool = False) -> Tuple[bool, str]:
    """Ejecuta la auditoría mensual con Gemini AI."""
    now_arg = datetime.now(ARG_TZ)
    last_day = calendar.monthrange(now_arg.year, now_arg.month)[1]
    month_tag = now_arg.strftime("%Y-%m")

    if not force_test:
        if now_arg.day != last_day or now_arg.hour != 23 or now_arg.minute < 50:
            return False, "No es horario de cierre."
        if bot_cfg.get("last_monthly_report") == month_tag:
            return False, "Informe mensual ya enviado."

    logging.info("📊 Generando informe mensual Swing 4H con Gemini AI (test=%s)...", force_test)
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
            "adx_14": r.get("fibo_pct"),
            "sl_pct": r.get("sl_pct"),
            "rr": r.get("rr"),
            "duration_min": r.get("duration_min"),
            "loss_reason": r.get("loss_reason") or "Reversión contra tendencia",
        }
        for r in lost_rows[:30]
    ]

    ai_analysis = "Sin datos suficientes aún."
    applied_changes_txt = "Parámetros Swing 4H activos (Donchian 20 | ADX >= 22 | SL 2×ATR | R:R 1:2.5)."

    if GEMINI_API_KEY and total > 0:
        prompt = (
            f"Sos un ingeniero cuantitativo de trading algorítmico. Analizá los resultados del mes {month_tag} de este bot Swing 4H (1D -> 4H, Donchian 20 + ADX + ATR):\n"
            f"- Entradas cerradas: {total} | Ganadas: {won} | Perdidas: {lost} | Efectividad: {win_rate}% | Resultado neto: {net_r}R\n"
            f"- Parámetros actuales: {json.dumps(bot_cfg)}\n"
            f"- Detalle técnico de las pérdidas: {json.dumps(loss_details, ensure_ascii=False)}\n\n"
            "Respondé EXCLUSIVAMENTE en formato JSON válido con esta estructura exacta:\n"
            "{\n"
            '  "diagnostico_tecnico": "Explicación concisa en español (máx 4 líneas) de por qué se perdieron las operaciones.",\n'
            '  "recomendacion_ajuste": "Sugerencia concreta en 2 líneas para mejorar la rentabilidad el próximo mes."\n'
            "}"
        )
        try:
            parsed = None
            last_err = None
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
                    break
                last_err = f"{model_name} -> HTTP {g_resp.status_code}: {g_resp.text[:160]}"

            if not parsed:
                return False, f"Error llamando a Gemini API: {last_err}"

            ai_analysis = html.escape(str(parsed.get("diagnostico_tecnico", ai_analysis)))
            rec_txt = html.escape(str(parsed.get("recomendacion_ajuste", "")))
            if rec_txt:
                applied_changes_txt = f"• {rec_txt}"
            if not force_test:
                sb_update_bot_config({"last_monthly_report": month_tag})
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
        f"⚙️ <b>Recomendación Próximo Mes:</b>\n{applied_changes_txt}"
    )
    ok = send_telegram_message(report_msg)
    return ok, "Informe enviado a Telegram correctamente." if ok else "Falló el envío a Telegram."


def format_alert_message(sig: dict, win_rate: float, total_closed: int) -> str:
    emoji = "🟢" if "COMPRA" in sig["direction"] else "🔴"
    eff_line = f"\n📈 <b>Efectividad Histórica del Bot:</b> <b>{win_rate}%</b> ({total_closed} cerradas)" if total_closed > 0 else ""
    return (
        f"{emoji} <b>SEÑAL SWING 4H: {sig['symbol']}</b>\n"
        f"📊 <b>Temporalidades:</b> {sig['timeframes']} (Trend-Following ATR)\n"
        f"🎯 <b>Acción:</b> {sig['direction']} | <b>Fuerza ADX(14):</b> {sig['adx_14']}\n\n"
        f"📐 <b>Confirmaciones Técnicas:</b>\n"
        f"• Tendencia Diaria (1D): Alineada con EMA 50\n"
        f"• Estructura 4H: EMA 20/50 + Ruptura Donchian(20)\n"
        f"• Impulso y Volatilidad: RSI <b>{sig['rsi_14']}</b> | ATR <b>{sig['atr_pct']}%</b>\n\n"
        f"💰 <b>Plan de Ejecución (Asimetría 1:{sig['rr']}):</b>\n"
        f"• <b>Entrada:</b> <code>{sig['entry']:.4f}</code>\n"
        f"• <b>Stop Loss (2×ATR):</b> <code>{sig['stop_loss']:.4f}</code> (-{sig['sl_pct']}%)\n"
        f"• <b>Take Profit (5×ATR):</b> <code>{sig['take_profit']:.4f}</code> (R:R 1:{sig['rr']})\n"
        f"• <b>Posición (Riesgo ${config.RIESGO_POR_TRADE_USD}):</b> <b>${sig['capital_usd']} USD</b>"
        f"{eff_line}"
    )


def scanner_worker():
    logging.info("🚀 Motor Swing 4H iniciado (1D -> 4H | Donchian 20 + ADX 22 + SL 2×ATR | R:R 1:2.5).")
    send_telegram_message(
        "🛡️ <b>Nueva Estrategia Activa: SWING 4H (1D → 4H)</b>\n"
        "• <b>Cero ruido 1M/5M:</b> Solo cierres estructurados de 4 horas\n"
        "• <b>Entrada:</b> Tendencia 1D + EMA 20/50 + Ruptura Donchian(20) + ADX ≥ 22\n"
        "• <b>Protección anti-mechas:</b> Stop Loss dinámico <b>2.0 × ATR(14)</b>\n"
        "• <b>Objetivo:</b> <b>R:R 1:2.5</b> (rentable desde 35% de acierto)"
    )

    all_intervals = {"1d", "4h"}

    while True:
        try:
            now = datetime.now(timezone.utc)
            bot_cfg = sb_get_bot_config()
            open_signals = sb_get_open_signals()
            open_symbols = {s["symbol"] for s in open_signals}
            candles_4h_map: Dict[str, List[dict]] = {}

            for raw_symbol in config.SYMBOLS:
                symbol = sanitize_symbol(raw_symbol)
                data_cache = {}
                for tf in all_intervals:
                    klines = fetch_klines(symbol, tf, limit=120)
                    if klines:
                        data_cache[tf] = klines

                if "4h" in data_cache:
                    candles_4h_map[symbol] = data_cache["4h"]

                if symbol in open_symbols:
                    continue

                signal = evaluate_swing_4h_strategy(symbol, data_cache, bot_cfg)
                if not signal:
                    continue

                cache_key = f"{symbol}_SWING4H_{signal['direction']}"
                last_sent = sent_alerts_cache.get(cache_key)

                if not last_sent or (now - last_sent) >= timedelta(minutes=bot_cfg["cooldown_minutes"]):
                    sb_insert_signal(signal)
                    open_symbols.add(symbol)
                    _, total_c, win_r = sb_get_win_rate_summary()
                    if send_telegram_message(format_alert_message(signal, win_r, total_c)):
                        sent_alerts_cache[cache_key] = now
                        stats["alerts_sent"] += 1

            check_open_signals(candles_4h_map, open_signals)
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

        body = f"OK | Swing 4H | Ciclos: {stats['cycles']} | Alertas: {stats['alerts_sent']} | Ultimo escaneo: {stats['last_scan']}"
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
