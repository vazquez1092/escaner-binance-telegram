"""
Escáner Cuantitativo 24/7 Multi-Estrategia (Binance + Telegram + Supabase + Gemini AI):
- Soporta múltiples estrategias activas en paralelo (Donchian, Pullback EMA, Bollinger, Cruce EMA+MACD, Fibo+EMA)
- Generador interactivo de nuevas estrategias con Gemini AI desde la app (borrador -> editar -> activar/desactivar)
- Diagnóstico técnico de pérdidas y auto-auditoría mensual con Gemini AI
- Protección opcional con PIN de administrador (ADMIN_PIN)
"""
import os
import re
import hmac
import html
import json
import time
import calendar
import threading
import logging
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Dict, List, Optional, Tuple
import requests

import config
from strategy_engine import (
    ALLOWED_ENTRY_TYPES,
    ALLOWED_TIMEFRAMES,
    DEFAULT_SWING_4H_STRATEGY,
    ENTRY_TYPE_LABELS,
    evaluate_strategy,
    validate_strategy,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip().rstrip("/")
SUPABASE_KEY = os.getenv("SUPABASE_ANON_KEY", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
ADMIN_PIN = os.getenv("ADMIN_PIN", "").strip()
ARG_TZ = timezone(timedelta(hours=-3))

LOCAL_STRATEGIES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "strategies_store.json")

DEFAULT_BOT_CONFIG = {
    "donchian_period": 20,
    "adx_min": 22.0,
    "atr_sl_mult": 2.0,
    "min_rr": 2.5,
    "cooldown_minutes": 240,
    "last_monthly_report": "",
}

SQL_HINT = "ALTER TABLE bot_config ADD COLUMN IF NOT EXISTS strategies_json jsonb;"

strategies_lock = threading.Lock()
strategies_cache: List[dict] = []
storage_status = {"mode": "local_fallback", "warning": ""}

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


def _read_local_strategies() -> Optional[List[dict]]:
    if not os.path.exists(LOCAL_STRATEGIES_FILE):
        return None
    try:
        with open(LOCAL_STRATEGIES_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list) and data:
            return [validate_strategy(item) for item in data if isinstance(item, dict)]
    except (OSError, json.JSONDecodeError) as exc:
        logging.warning("No se pudo leer %s: %s", LOCAL_STRATEGIES_FILE, exc)
    return None


def _write_local_strategies(items: List[dict]) -> None:
    try:
        with open(LOCAL_STRATEGIES_FILE, "w", encoding="utf-8") as f:
            json.dump(items, f, ensure_ascii=False, indent=2)
    except OSError as exc:
        logging.warning("No se pudo guardar archivo local de estrategias: %s", exc)


def _ensure_default_present(items: List[dict]) -> List[dict]:
    if not items:
        return [validate_strategy(DEFAULT_SWING_4H_STRATEGY)]
    seen = set()
    cleaned = []
    for item in items:
        v = validate_strategy(item)
        if v["id"] not in seen:
            seen.add(v["id"])
            cleaned.append(v)
    return cleaned


def sb_get_bot_config() -> dict:
    """Lee parámetros generales desde Supabase (como last_monthly_report)."""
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
            if row.get("min_rr") is not None and float(row["min_rr"]) >= 1.1:
                cfg["min_rr"] = float(row["min_rr"])
            if row.get("cooldown_minutes") is not None and int(row["cooldown_minutes"]) >= 10:
                cfg["cooldown_minutes"] = int(row["cooldown_minutes"])
    except Exception as exc:
        logging.warning("Usando configuración base por defecto: %s", exc)
    return cfg


def sb_update_bot_config(updates: dict) -> Tuple[bool, str]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return False, "Supabase no configurado en variables de entorno."
    try:
        payload = dict(updates)
        payload["updated_at"] = datetime.now(timezone.utc).isoformat()
        r = requests.patch(
            f"{SUPABASE_URL}/rest/v1/bot_config",
            headers=sb_headers(),
            params={"id": "eq.1"},
            json=payload,
            timeout=8,
        )
        if r.status_code in (200, 204):
            return True, ""
        return False, f"HTTP {r.status_code}: {r.text[:200]}"
    except Exception as exc:
        logging.error("Error actualizando bot_config: %s", exc)
        return False, str(exc)


def load_strategies(force_refresh: bool = False) -> List[dict]:
    """Carga estrategias desde Supabase (bot_config.strategies_json) con fallback local seguro."""
    global strategies_cache
    with strategies_lock:
        if strategies_cache and not force_refresh:
            return [dict(s) for s in strategies_cache]

        loaded: Optional[List[dict]] = None
        if SUPABASE_URL and SUPABASE_KEY:
            try:
                r = requests.get(
                    f"{SUPABASE_URL}/rest/v1/bot_config",
                    headers=sb_headers(),
                    params={"id": "eq.1", "select": "strategies_json"},
                    timeout=6,
                )
                if r.status_code == 200:
                    rows = r.json()
                    storage_status["mode"] = "supabase"
                    storage_status["warning"] = ""
                    if isinstance(rows, list) and rows:
                        raw_strats = rows[0].get("strategies_json")
                        if isinstance(raw_strats, str):
                            raw_strats = json.loads(raw_strats)
                        if isinstance(raw_strats, list) and raw_strats:
                            loaded = _ensure_default_present(raw_strats)
                else:
                    storage_status["mode"] = "local_fallback"
                    storage_status["warning"] = (
                        f"Falta la columna strategies_json en Supabase. Ejecutá en SQL Editor: {SQL_HINT}"
                    )
            except Exception as exc:
                logging.warning("Error leyendo strategies_json de Supabase: %s", exc)

        if loaded is None:
            local = _read_local_strategies()
            loaded = _ensure_default_present(local or [DEFAULT_SWING_4H_STRATEGY])

        strategies_cache = loaded
        return [dict(s) for s in strategies_cache]


def persist_strategies(items: List[dict]) -> Tuple[List[dict], str, str]:
    """Guarda estrategias en memoria, archivo local y Supabase."""
    global strategies_cache
    cleaned = _ensure_default_present(items)
    with strategies_lock:
        strategies_cache = cleaned
        _write_local_strategies(cleaned)

        ok, err = sb_update_bot_config({"strategies_json": cleaned})
        if ok:
            storage_status["mode"] = "supabase"
            storage_status["warning"] = ""
        else:
            storage_status["mode"] = "local_fallback"
            if "strategies_json" in err or "PGRST204" in err or "400" in err:
                storage_status["warning"] = (
                    f"Guardado en memoria/disco de Render. Para persistir entre reinicios, ejecutá en Supabase SQL Editor: {SQL_HINT}"
                )
            else:
                storage_status["warning"] = f"Guardado localmente (Supabase devolvió: {err})"

        return [dict(s) for s in strategies_cache], storage_status["mode"], storage_status["warning"]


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


def sb_get_recent_closed_signals(limit: int = 60) -> List[dict]:
    if not SUPABASE_URL or not SUPABASE_KEY:
        return []
    try:
        r = requests.get(
            f"{SUPABASE_URL}/rest/v1/senales_bot",
            headers=sb_headers(),
            params={
                "status": "in.(GANADA,PERDIDA)",
                "select": "*",
                "order": "created_at.desc",
                "limit": str(limit),
            },
            timeout=8,
        )
        r.raise_for_status()
        data = r.json()
        return data if isinstance(data, list) else []
    except Exception as exc:
        logging.warning("No se pudo leer historial cerrado de Supabase: %s", exc)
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


def fetch_klines(symbol: str, interval: str, limit: int = 220) -> Optional[List[dict]]:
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


def _parse_json_response(raw_text: str) -> dict:
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return json.loads(cleaned)


def call_gemini_json(prompt: str, timeout: int = 35) -> Tuple[Optional[dict], str, Optional[str]]:
    """Llama a la API de Gemini esperando JSON válido, con auto-descubrimiento de modelos flash activos."""
    if not GEMINI_API_KEY:
        return None, "", "GEMINI_API_KEY no está configurada en Render."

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

    last_err = "Sin respuesta de Gemini."
    for model_name in dict.fromkeys(candidate_models):
        g_url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent"
        try:
            g_resp = requests.post(
                g_url,
                params={"key": GEMINI_API_KEY},
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {"responseMimeType": "application/json"},
                },
                timeout=timeout,
            )
            if g_resp.status_code == 200:
                raw_text = g_resp.json()["candidates"][0]["content"]["parts"][0]["text"]
                parsed = _parse_json_response(raw_text)
                if isinstance(parsed, dict):
                    return parsed, model_name, None
                last_err = f"{model_name} devolvió JSON que no es un objeto."
            else:
                last_err = f"{model_name} -> HTTP {g_resp.status_code}: {g_resp.text[:180]}"
        except Exception as exc:
            last_err = f"{model_name} -> {exc}"

    return None, "", f"Error llamando a Gemini API: {last_err}"


def generate_strategy_with_gemini(
    user_prompt: str = "",
    style: str = "auto",
    risk_profile: str = "balanceado",
    include_history: bool = True,
    existing_strategies: Optional[List[dict]] = None,
) -> Tuple[Optional[dict], str, int, Optional[str]]:
    """Pide a Gemini AI que diseñe una estrategia cuantitativa nueva y ejecutable (borrador sin activar)."""
    existing = existing_strategies or []
    existing_summary = [
        {
            "name": s["name"],
            "entry_type": s["entry_type"],
            "high_tf": s["high_tf"],
            "exec_tf": s["exec_tf"],
            "adx_min": s["adx_min"],
            "atr_sl_mult": s["atr_sl_mult"],
            "min_rr": s["min_rr"],
            "enabled": s["enabled"],
        }
        for s in existing
    ]

    history_block = "No se incluyó historial previo."
    history_count = 0
    if include_history:
        closed_rows = sb_get_recent_closed_signals(limit=60)
        history_count = len(closed_rows)
        if closed_rows:
            won = sum(1 for r in closed_rows if r.get("status") == "GANADA")
            lost_rows = [r for r in closed_rows if r.get("status") == "PERDIDA"]
            wr = round((won / history_count) * 100, 1)
            net_r = round(sum(float(r.get("resultado_r") or 0) for r in closed_rows), 2)
            loss_sample = [
                {
                    "symbol": r.get("symbol"),
                    "strategy": r.get("strategy"),
                    "sl_pct": r.get("sl_pct"),
                    "rr": r.get("rr"),
                    "loss_reason": r.get("loss_reason") or "Stop Loss alcanzado",
                }
                for r in lost_rows[:18]
            ]
            history_block = (
                f"Últimas {history_count} operaciones cerradas: {won} ganadas, {len(lost_rows)} perdidas "
                f"(Win Rate: {wr}%, Balance: {net_r:+.2f}R). "
                f"Muestra de pérdidas recientes: {json.dumps(loss_sample, ensure_ascii=False)}"
            )
        else:
            history_block = "Aún no hay operaciones cerradas en la bitácora de Supabase."

    style_guidance = {
        "auto": "Elegí el estilo más complementario a las estrategias existentes.",
        "scalping": "Enfocada en temporalidades rápidas (ej. high_tf 1h o 30m, exec_tf 5m o 15m), cooldown corto (15-45m).",
        "intraday": "Enfocada en Day Trading / Intradía (ej. high_tf 4h, exec_tf 15m o 1h), cooldown medio (60-120m).",
        "swing": "Enfocada en Swing Trading (ej. high_tf 1d o 1w, exec_tf 4h o 1d), SL amplio por ATR y R:R >= 2.2.",
        "reversion": "Enfocada en reversión a la media usando entry_type='bollinger_reversion' con RSI en extremos y ADX controlado.",
    }.get(style, "Elegí el estilo más conveniente.")

    risk_guidance = {
        "conservador": "Perfil conservador: temporalidades limpias, ADX exigente, SL holgado (2.0-2.8×ATR) y R:R sólido (2.0-3.0).",
        "balanceado": "Perfil balanceado: equilibrio entre frecuencia de señales y calidad, SL 1.5-2.2×ATR, R:R 1.8-2.6.",
        "agresivo": "Perfil agresivo: más oportunidades y menor cooldown, SL 1.2-1.8×ATR, R:R 1.5-2.2.",
    }.get(risk_profile, "Perfil balanceado.")

    user_req_txt = user_prompt.strip() or "Diseñá una estrategia nueva, complementaria y robusta para pares cripto/oro en Binance Spot (BTC, ETH, SOL, PAXG, EUR, BNB)."

    prompt = (
        "Sos un ingeniero cuantitativo senior de trading algorítmico en Binance Spot.\n"
        "Tu tarea es diseñar UNA NUEVA estrategia ejecutable y coherente en formato JSON estricto.\n\n"
        f"Pedido del usuario: {user_req_txt}\n"
        f"Estilo solicitado: {style_guidance}\n"
        f"Perfil de riesgo: {risk_guidance}\n"
        f"Estrategias ya existentes (NO dupliques una igual, proponé algo distinto/complementario): {json.dumps(existing_summary, ensure_ascii=False)}\n"
        f"Contexto del historial del bot: {history_block}\n\n"
        "Tipos de gatillo válidos para 'entry_type' (elegí exactamente uno):\n"
        "- 'donchian_breakout': Ruptura del canal Donchian(N) a favor de EMA rápida/lenta + ADX + RSI.\n"
        "- 'ema_pullback': Tendencia confirmada (EMA rápida > EMA lenta) + retroceso/toque a EMA rápida + vela de rechazo + ADX + RSI.\n"
        "- 'bollinger_reversion': Precio toca/perfora banda inferior/superior de Bollinger(bb_period, bb_std) y cierra de vuelta adentro + RSI (ej. rsi_long_min=15..rsi_long_max=42, rsi_short_min=58..rsi_short_max=85; podés usar adx_min=0 y adx_max=32 y use_macro_filter=false o true).\n"
        "- 'ema_cross_momentum': Cruce fresco de EMA rápida sobre EMA lenta + histograma MACD a favor + ADX + RSI.\n"
        "- 'fibo_ema': Retroceso Fibonacci entre fibo_min% y fibo_max% + precio alineado con EMA lenta + ADX + RSI.\n\n"
        f"Temporalidades válidas para high_tf y exec_tf: {json.dumps(ALLOWED_TIMEFRAMES)} (high_tf debe ser mayor o igual a exec_tf).\n\n"
        "Respondé EXCLUSIVAMENTE con un objeto JSON válido con estas claves exactas:\n"
        "{\n"
        '  "name": "NOMBRE CORTO UNICO (ej. PULLBACK EMA 1H)",\n'
        '  "description": "Resumen técnico en 1-2 líneas en español",\n'
        '  "entry_type": "donchian_breakout | ema_pullback | bollinger_reversion | ema_cross_momentum | fibo_ema",\n'
        '  "high_tf": "4h",\n'
        '  "exec_tf": "1h",\n'
        '  "use_macro_filter": true,\n'
        '  "macro_ema": 50,\n'
        '  "ema_fast": 20,\n'
        '  "ema_slow": 50,\n'
        '  "donchian_period": 20,\n'
        '  "bb_period": 20,\n'
        '  "bb_std": 2.0,\n'
        '  "fibo_min": 38.2,\n'
        '  "fibo_max": 61.8,\n'
        '  "pullback_tolerance_pct": 0.6,\n'
        '  "adx_min": 20.0,\n'
        '  "adx_max": 100.0,\n'
        '  "rsi_period": 14,\n'
        '  "rsi_long_min": 48.0,\n'
        '  "rsi_long_max": 70.0,\n'
        '  "rsi_short_min": 30.0,\n'
        '  "rsi_short_max": 52.0,\n'
        '  "atr_period": 14,\n'
        '  "atr_sl_mult": 1.8,\n'
        '  "min_rr": 2.2,\n'
        '  "min_sl_pct": 0.25,\n'
        '  "cooldown_minutes": 90,\n'
        '  "risk_usd": 10.0,\n'
        '  "ai_rationale": "Explicación clara en español (2-4 líneas) de por qué proponés esta estrategia y cómo complementa o mejora el bot.",\n'
        '  "pros": ["Ventaja 1", "Ventaja 2"],\n'
        '  "cons": ["Riesgo o limitación 1", "Riesgo o limitación 2"],\n'
        '  "ideal_market": "Tipo de mercado ideal en 1 frase"\n'
        "}"
    )

    parsed, model_used, err = call_gemini_json(prompt, timeout=40)
    if err or not parsed:
        return None, model_used, history_count, err or "No se pudo generar estrategia con Gemini."

    parsed["enabled"] = False
    parsed["is_default"] = False
    parsed["origin"] = "gemini"
    parsed.pop("id", None)
    draft = validate_strategy(parsed)
    return draft, model_used, history_count, None


def diagnose_loss_reason(sig: dict, candles: List[dict], duration_min: float, exec_tf: str = "4h") -> str:
    """Diagnóstico técnico de pérdida en el timeframe de ejecución."""
    reasons = []
    adx_val = float(sig.get("fibo_pct") or 0)
    last_candle = candles[-1]
    is_long = "COMPRA" in sig["direction"]

    if is_long and last_candle["close"] > float(sig["stop_loss"]):
        reasons.append(f"Barrido de mecha extrema en {exec_tf.upper()} (cierre recuperado sobre SL)")
    elif not is_long and last_candle["close"] < float(sig["stop_loss"]):
        reasons.append(f"Barrido de mecha extrema en {exec_tf.upper()} (cierre recuperado bajo SL)")

    if adx_val and adx_val < 22.0:
        reasons.append(f"Fuerza tendencial moderada (ADX {adx_val})")

    hours = duration_min / 60.0
    reasons.append(f"Agotamiento de impulso tras {hours:.1f}h")
    return " | ".join(reasons)


def check_open_signals(
    market_candles: Dict[str, Dict[str, List[dict]]],
    open_signals: List[dict],
    strategies_by_name: Dict[str, dict],
) -> None:
    """Evalúa cierres de señales abiertas usando las últimas 2 velas del timeframe de cada estrategia."""
    now_utc = datetime.now(timezone.utc)

    for sig in open_signals:
        sym = sig["symbol"]
        strat_cfg = strategies_by_name.get(sig.get("strategy", ""), {})
        exec_tf = strat_cfg.get("exec_tf", "4h")
        sym_cache = market_candles.get(sym, {})
        candles = sym_cache.get(exec_tf) or sym_cache.get("4h") or sym_cache.get("1h")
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
                loss_reason = diagnose_loss_reason(sig, candles, duration_min, exec_tf)
            elif recent_high >= tp:
                outcome, res_r = "GANADA", rr
        else:
            if recent_high >= sl:
                outcome, res_r = "PERDIDA", -1.0
                loss_reason = diagnose_loss_reason(sig, candles, duration_min, exec_tf)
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
                f"• <b>Estrategia:</b> {html.escape(str(sig['strategy']))} ({sig['direction']})\n"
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
            "adx_14": r.get("fibo_pct"),
            "sl_pct": r.get("sl_pct"),
            "rr": r.get("rr"),
            "duration_min": r.get("duration_min"),
            "loss_reason": r.get("loss_reason") or "Reversión contra tendencia",
        }
        for r in lost_rows[:30]
    ]

    active_strats = [s["name"] for s in load_strategies() if s.get("enabled")]
    ai_analysis = "Sin datos suficientes aún."
    applied_changes_txt = f"Estrategias activas: {', '.join(active_strats) or 'Ninguna'}."

    if GEMINI_API_KEY and total > 0:
        prompt = (
            f"Sos un ingeniero cuantitativo de trading algorítmico. Analizá los resultados del mes {month_tag} de este bot multi-estrategia:\n"
            f"- Estrategias activas: {json.dumps(active_strats, ensure_ascii=False)}\n"
            f"- Entradas cerradas: {total} | Ganadas: {won} | Perdidas: {lost} | Efectividad: {win_rate}% | Resultado neto: {net_r}R\n"
            f"- Detalle técnico de las pérdidas: {json.dumps(loss_details, ensure_ascii=False)}\n\n"
            "Respondé EXCLUSIVAMENTE en formato JSON válido con esta estructura exacta:\n"
            "{\n"
            '  "diagnostico_tecnico": "Explicación concisa en español (máx 4 líneas) de por qué se perdieron las operaciones.",\n'
            '  "recomendacion_ajuste": "Sugerencia concreta en 2 líneas para mejorar la rentabilidad el próximo mes."\n'
            "}"
        )
        parsed, _model, err = call_gemini_json(prompt, timeout=30)
        if err or not parsed:
            return False, err or "Error llamando a Gemini API"

        ai_analysis = html.escape(str(parsed.get("diagnostico_tecnico", ai_analysis)))
        rec_txt = html.escape(str(parsed.get("recomendacion_ajuste", "")))
        if rec_txt:
            applied_changes_txt = f"• {rec_txt}"
        if not force_test:
            sb_update_bot_config({"last_monthly_report": month_tag})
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
    macro_line = (
        f"• Filtro Macro: Alineado con EMA {sig['macro_ema']}"
        if sig.get("use_macro_filter")
        else "• Filtro Macro: Libre (estrategia de rango/reversión)"
    )
    return (
        f"{emoji} <b>SEÑAL {html.escape(sig['strategy'])}: {sig['symbol']}</b>\n"
        f"📊 <b>Temporalidades:</b> {sig['timeframes']} ({html.escape(ENTRY_TYPE_LABELS.get(sig['entry_type'], sig['entry_type']))})\n"
        f"🎯 <b>Acción:</b> {sig['direction']} | <b>Fuerza ADX(14):</b> {sig['adx_14']}\n\n"
        f"📐 <b>Confirmaciones Técnicas:</b>\n"
        f"{macro_line}\n"
        f"• Gatillo ({sig['exec_tf'].upper()}): {html.escape(sig['trigger_desc'])}\n"
        f"• Impulso y Volatilidad: RSI <b>{sig['rsi_14']}</b> | ATR <b>{sig['atr_pct']}%</b>\n\n"
        f"💰 <b>Plan de Ejecución (Asimetría 1:{sig['rr']}):</b>\n"
        f"• <b>Entrada:</b> <code>{sig['entry']:.4f}</code>\n"
        f"• <b>Stop Loss ({sig['atr_sl_mult']}×ATR):</b> <code>{sig['stop_loss']:.4f}</code> (-{sig['sl_pct']}%)\n"
        f"• <b>Take Profit:</b> <code>{sig['take_profit']:.4f}</code> (R:R 1:{sig['rr']})\n"
        f"• <b>Posición (Riesgo ${sig['risk_usd']}):</b> <b>${sig['capital_usd']} USD</b>"
        f"{eff_line}"
    )


def scanner_worker():
    initial_strats = load_strategies(force_refresh=True)
    active_names = [f"{s['name']} ({s['high_tf'].upper()}→{s['exec_tf'].upper()})" for s in initial_strats if s.get("enabled")]
    logging.info("🚀 Motor Multi-Estrategia iniciado. Activas: %s", active_names)
    send_telegram_message(
        "🛡️ <b>Motor Multi-Estrategia IA Iniciado</b>\n"
        f"• <b>Estrategias activas ({len(active_names)}):</b> {html.escape(', '.join(active_names) or 'Ninguna')}\n"
        "• Podés generar, editar y activar/desactivar estrategias con Gemini desde tu App."
    )

    cycle_counter = 0
    while True:
        try:
            now = datetime.now(timezone.utc)
            bot_cfg = sb_get_bot_config()
            # Refresca estrategias desde Supabase cada 3 ciclos para captar cambios externos sin sobrecargar
            strategies = load_strategies(force_refresh=(cycle_counter % 3 == 0))
            cycle_counter += 1

            enabled_strategies = [s for s in strategies if s.get("enabled")]
            strategies_by_name = {s["name"]: s for s in strategies}

            open_signals = sb_get_open_signals()
            open_keys = {(s["symbol"], s["strategy"]) for s in open_signals}

            needed_intervals = {"4h"}
            for s in enabled_strategies:
                needed_intervals.add(s["high_tf"])
                needed_intervals.add(s["exec_tf"])
            for sig in open_signals:
                st = strategies_by_name.get(sig.get("strategy", ""))
                if st:
                    needed_intervals.add(st["exec_tf"])

            market_candles: Dict[str, Dict[str, List[dict]]] = {}

            for raw_symbol in config.SYMBOLS:
                symbol = sanitize_symbol(raw_symbol)
                data_cache: Dict[str, List[dict]] = {}
                for tf in needed_intervals:
                    klines = fetch_klines(symbol, tf, limit=220)
                    if klines:
                        data_cache[tf] = klines

                market_candles[symbol] = data_cache

                for strat in enabled_strategies:
                    if (symbol, strat["name"]) in open_keys:
                        continue

                    signal = evaluate_strategy(
                        symbol,
                        strat,
                        data_cache,
                        default_risk_usd=config.RIESGO_POR_TRADE_USD,
                    )
                    if not signal:
                        continue

                    cache_key = f"{symbol}_{strat['id']}_{signal['direction']}"
                    last_sent = sent_alerts_cache.get(cache_key)
                    cooldown_min = int(strat.get("cooldown_minutes") or 120)

                    if not last_sent or (now - last_sent) >= timedelta(minutes=cooldown_min):
                        sb_insert_signal(signal)
                        open_keys.add((symbol, strat["name"]))
                        _, total_c, win_r = sb_get_win_rate_summary()
                        if send_telegram_message(format_alert_message(signal, win_r, total_c)):
                            sent_alerts_cache[cache_key] = now
                            stats["alerts_sent"] += 1

            check_open_signals(market_candles, open_signals, strategies_by_name)
            run_monthly_ai_optimization(bot_cfg, force_test=False)

            stats["cycles"] += 1
            stats["last_scan"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        except Exception as exc:
            logging.exception("Error controlado en ciclo continuo: %s", exc)

        time.sleep(config.SCAN_INTERVAL_SECONDS)


class HealthHandler(BaseHTTPRequestHandler):
    def _send_cors_headers(self):
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-Admin-Pin")

    def _send_text(self, text: str, status: int = 200):
        data = text.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self._send_cors_headers()
        self.end_headers()
        self.wfile.write(data)

    def _send_json(self, obj: dict, status: int = 200):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self._send_cors_headers()
        self.end_headers()
        self.wfile.write(data)

    def _read_json_body(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 100_000:
                return {}
            raw = self.rfile.read(length).decode("utf-8")
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except Exception:
            return {}

    def _verify_pin_header(self) -> bool:
        if not ADMIN_PIN:
            return True
        provided = (self.headers.get("X-Admin-Pin") or "").strip()
        return hmac.compare_digest(provided, ADMIN_PIN)

    def _require_pin(self) -> bool:
        if self._verify_pin_header():
            return True
        self._send_json(
            {
                "ok": False,
                "error": "PIN de administrador requerido o incorrecto.",
                "pin_required": True,
            },
            status=401,
        )
        return False

    def do_OPTIONS(self):
        self.send_response(204)
        self._send_cors_headers()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        path = self.path.split("?", 1)[0]

        if path == "/test-informe":
            def _bg_test():
                cfg = sb_get_bot_config()
                ok, msg = run_monthly_ai_optimization(cfg, force_test=True)
                logging.info("Resultado prueba informe IA: %s - %s", ok, msg)

            threading.Thread(target=_bg_test, daemon=True).start()
            self._send_text("OK: Procesando informe con Gemini AI. Revisá tu Telegram en 5 segundos.")
            return

        if path == "/api/strategies":
            strats = load_strategies(force_refresh=False)
            self._send_json(
                {
                    "ok": True,
                    "strategies": strats,
                    "pin_required": bool(ADMIN_PIN),
                    "gemini_configured": bool(GEMINI_API_KEY),
                    "storage_mode": storage_status["mode"],
                    "storage_warning": storage_status["warning"],
                    "allowed_timeframes": ALLOWED_TIMEFRAMES,
                    "entry_types": ENTRY_TYPE_LABELS,
                    "stats": stats,
                }
            )
            return

        strats = load_strategies(force_refresh=False)
        active_cnt = sum(1 for s in strats if s.get("enabled"))
        body = (
            f"OK | Multi-Estrategia ({active_cnt}/{len(strats)} activas) | "
            f"Ciclos: {stats['cycles']} | Alertas: {stats['alerts_sent']} | Ultimo escaneo: {stats['last_scan']}"
        )
        self._send_text(body)

    def do_POST(self):
        path = self.path.split("?", 1)[0]
        body = self._read_json_body()

        if path == "/api/verify-pin":
            provided = str(body.get("pin") or self.headers.get("X-Admin-Pin") or "").strip()
            valid = (not ADMIN_PIN) or hmac.compare_digest(provided, ADMIN_PIN)
            self._send_json({"ok": True, "valid": valid, "pin_required": bool(ADMIN_PIN)})
            return

        if not self._require_pin():
            return

        if path == "/api/strategies/generate":
            user_prompt = str(body.get("user_prompt") or "")
            style = str(body.get("style") or "auto").strip().lower()
            risk_profile = str(body.get("risk_profile") or "balanceado").strip().lower()
            include_history = bool(body.get("include_history", True))

            existing = load_strategies(force_refresh=False)
            draft, model_used, hist_count, err = generate_strategy_with_gemini(
                user_prompt=user_prompt,
                style=style,
                risk_profile=risk_profile,
                include_history=include_history,
                existing_strategies=existing,
            )
            if err or not draft:
                self._send_json({"ok": False, "error": err or "No se pudo generar estrategia."}, status=502)
                return

            self._send_json(
                {
                    "ok": True,
                    "draft": draft,
                    "model_used": model_used,
                    "history_trades_analyzed": hist_count,
                }
            )
            return

        if path == "/api/strategies/save":
            raw_strat = body.get("strategy")
            if not isinstance(raw_strat, dict):
                self._send_json({"ok": False, "error": "Falta el objeto 'strategy'."}, status=400)
                return

            activate = body.get("activate")
            if activate is not None:
                raw_strat = dict(raw_strat)
                raw_strat["enabled"] = bool(activate)

            current = load_strategies(force_refresh=False)
            existing_ids = {s["id"] for s in current}
            is_update = bool(raw_strat.get("id") and raw_strat["id"] in existing_ids)

            if is_update:
                prev = next(s for s in current if s["id"] == raw_strat["id"])
                merged = dict(prev)
                merged.update(raw_strat)
                merged["is_default"] = prev.get("is_default", False)
                saved = validate_strategy(merged, preserve_id=prev["id"])
                updated_list = [saved if s["id"] == saved["id"] else s for s in current]
            else:
                saved = validate_strategy(raw_strat)
                updated_list = current + [saved]

            final_list, mode, warning = persist_strategies(updated_list)

            status_txt = "ACTIVA ✅" if saved["enabled"] else "GUARDADA (INACTIVA) ⏸️"
            action_txt = "Estrategia Actualizada" if is_update else "Nueva Estrategia Configurada"
            send_telegram_message(
                f"⚙️ <b>{action_txt}: {html.escape(saved['name'])}</b>\n"
                f"• <b>Estado:</b> {status_txt}\n"
                f"• <b>Tipo:</b> {html.escape(ENTRY_TYPE_LABELS.get(saved['entry_type'], saved['entry_type']))}\n"
                f"• <b>Temporalidades:</b> {saved['high_tf'].upper()} → {saved['exec_tf'].upper()}\n"
                f"• <b>Gestión:</b> SL {saved['atr_sl_mult']}×ATR | R:R 1:{saved['min_rr']} | ADX ≥ {saved['adx_min']}"
            )

            self._send_json(
                {
                    "ok": True,
                    "strategy": saved,
                    "strategies": final_list,
                    "storage_mode": mode,
                    "storage_warning": warning,
                }
            )
            return

        if path == "/api/strategies/toggle":
            strat_id = str(body.get("id") or "").strip()
            enabled = bool(body.get("enabled", False))
            current = load_strategies(force_refresh=False)
            target = next((s for s in current if s["id"] == strat_id), None)
            if not target:
                self._send_json({"ok": False, "error": "Estrategia no encontrada."}, status=404)
                return

            updated_list = [
                (dict(s, enabled=enabled) if s["id"] == strat_id else s)
                for s in current
            ]
            final_list, mode, warning = persist_strategies(updated_list)
            toggled = next(s for s in final_list if s["id"] == strat_id)

            send_telegram_message(
                f"{'🟢' if enabled else '⏸️'} <b>Estrategia {'Activada' if enabled else 'Pausada'}: {html.escape(toggled['name'])}</b>\n"
                f"• <b>Temporalidades:</b> {toggled['high_tf'].upper()} → {toggled['exec_tf'].upper()}"
            )

            self._send_json(
                {
                    "ok": True,
                    "strategy": toggled,
                    "strategies": final_list,
                    "storage_mode": mode,
                    "storage_warning": warning,
                }
            )
            return

        if path == "/api/strategies/delete":
            strat_id = str(body.get("id") or "").strip()
            current = load_strategies(force_refresh=False)
            target = next((s for s in current if s["id"] == strat_id), None)
            if not target:
                self._send_json({"ok": False, "error": "Estrategia no encontrada."}, status=404)
                return
            if target.get("is_default"):
                self._send_json(
                    {"ok": False, "error": "La estrategia base SWING 4H no se elimina; podés desactivarla con el switch."},
                    status=400,
                )
                return

            updated_list = [s for s in current if s["id"] != strat_id]
            final_list, mode, warning = persist_strategies(updated_list)

            send_telegram_message(f"🗑️ <b>Estrategia Eliminada:</b> {html.escape(target['name'])}")

            self._send_json(
                {
                    "ok": True,
                    "strategies": final_list,
                    "storage_mode": mode,
                    "storage_warning": warning,
                }
            )
            return

        if path == "/api/strategies/reset-default":
            current = load_strategies(force_refresh=False)
            restored = validate_strategy(DEFAULT_SWING_4H_STRATEGY, preserve_id="swing_4h_default")
            has_def = any(s["id"] == "swing_4h_default" for s in current)
            updated_list = (
                [restored if s["id"] == "swing_4h_default" else s for s in current]
                if has_def
                else [restored] + current
            )
            final_list, mode, warning = persist_strategies(updated_list)
            self._send_json(
                {
                    "ok": True,
                    "strategy": restored,
                    "strategies": final_list,
                    "storage_mode": mode,
                    "storage_warning": warning,
                }
            )
            return

        self._send_json({"ok": False, "error": "Endpoint no encontrado."}, status=404)

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    worker = threading.Thread(target=scanner_worker, daemon=True)
    worker.start()

    port = int(os.getenv("PORT", "10000"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    logging.info("🌐 Servidor Multi-Estrategia escuchando en puerto %d", port)
    server.serve_forever()
