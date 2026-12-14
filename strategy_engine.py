"""
Motor Cuantitativo Multi-Estrategia Parametrizable.
Soporta estrategias generadas por Gemini AI o configuradas manualmente en formato JSON validado:
- donchian_breakout: Ruptura de Canal Donchian + Tendencia EMA + ADX + RSI
- ema_pullback: Retroceso y rechazo sobre EMA rápida en tendencia + ADX + RSI
- bollinger_reversion: Reversión a la media en Bandas de Bollinger + RSI
- ema_cross_momentum: Cruce fresco de EMAs + confirmación MACD + ADX + RSI
- fibo_ema: Retroceso Fibonacci en tendencia + confirmación EMA + RSI
"""
import math
import re
import uuid
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

ALLOWED_TIMEFRAMES = [
    "1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d", "1w"
]
TF_RANK = {tf: idx for idx, tf in enumerate(ALLOWED_TIMEFRAMES)}

ALLOWED_ENTRY_TYPES = {
    "donchian_breakout",
    "ema_pullback",
    "bollinger_reversion",
    "ema_cross_momentum",
    "fibo_ema",
}

ENTRY_TYPE_LABELS = {
    "donchian_breakout": "Ruptura Donchian",
    "ema_pullback": "Pullback en EMA",
    "bollinger_reversion": "Reversión Bollinger",
    "ema_cross_momentum": "Cruce EMA + MACD",
    "fibo_ema": "Retroceso Fibo + EMA",
}

DEFAULT_SWING_4H_STRATEGY: dict = {
    "id": "swing_4h_default",
    "name": "SWING 4H",
    "description": "Trend-Following 1D -> 4H con ruptura Donchian(20), EMA 20/50, fuerza ADX >= 22 y SL dinámico 2×ATR.",
    "enabled": True,
    "is_default": True,
    "origin": "system",
    "entry_type": "donchian_breakout",
    "high_tf": "1d",
    "exec_tf": "4h",
    "use_macro_filter": True,
    "macro_ema": 50,
    "ema_fast": 20,
    "ema_slow": 50,
    "donchian_period": 20,
    "bb_period": 20,
    "bb_std": 2.0,
    "fibo_min": 38.2,
    "fibo_max": 61.8,
    "pullback_tolerance_pct": 0.6,
    "adx_min": 22.0,
    "adx_max": 100.0,
    "rsi_period": 14,
    "rsi_long_min": 52.0,
    "rsi_long_max": 72.0,
    "rsi_short_min": 28.0,
    "rsi_short_max": 48.0,
    "atr_period": 14,
    "atr_sl_mult": 2.0,
    "min_rr": 2.5,
    "min_sl_pct": 0.25,
    "cooldown_minutes": 240,
    "risk_usd": 10.0,
    "ai_rationale": "Estrategia base de alta fiabilidad en temporalidades mayores sin ruido intradía.",
    "pros": ["Filtra ruido de temporalidades bajas", "Asimetría favorable R:R 1:2.5"],
    "cons": ["Menor frecuencia de señales en mercados laterales"],
    "ideal_market": "Mercados con tendencia clara y rupturas sostenidas",
    "created_at": "2026-12-09T00:00:00Z",
}


def _clamp_int(val, default: int, lo: int, hi: int) -> int:
    try:
        n = int(round(float(val)))
        return max(lo, min(hi, n))
    except (TypeError, ValueError):
        return default


def _clamp_float(val, default: float, lo: float, hi: float, decimals: int = 2) -> float:
    try:
        n = float(val)
        if math.isnan(n) or math.isinf(n):
            return default
        return round(max(lo, min(hi, n)), decimals)
    except (TypeError, ValueError):
        return default


def _clean_str(val, default: str, max_len: int = 280) -> str:
    if val is None:
        return default
    text = re.sub(r"\s+", " ", str(val)).strip()
    return text[:max_len] if text else default


def _clean_str_list(val, max_items: int = 4, max_len: int = 140) -> List[str]:
    if not isinstance(val, list):
        return []
    out = []
    for item in val[:max_items]:
        txt = _clean_str(item, "", max_len)
        if txt:
            out.append(txt)
    return out


def _slugify_id(name: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:24] or "estrategia"
    return f"{base}_{uuid.uuid4().hex[:6]}"


def validate_strategy(raw: dict, preserve_id: Optional[str] = None) -> dict:
    """Normaliza y valida cualquier estrategia (manual o generada por Gemini AI)."""
    src = raw if isinstance(raw, dict) else {}

    name = _clean_str(src.get("name"), "ESTRATEGIA IA", max_len=40).upper()
    strat_id = preserve_id or _clean_str(src.get("id"), "", max_len=48)
    strat_id = re.sub(r"[^a-zA-Z0-9_-]", "", strat_id)
    if not strat_id:
        strat_id = _slugify_id(name)

    entry_type = str(src.get("entry_type", "donchian_breakout")).strip().lower()
    if entry_type not in ALLOWED_ENTRY_TYPES:
        entry_type = "donchian_breakout"

    high_tf = str(src.get("high_tf", "1d")).strip().lower()
    exec_tf = str(src.get("exec_tf", "4h")).strip().lower()
    if high_tf not in TF_RANK:
        high_tf = "1d"
    if exec_tf not in TF_RANK:
        exec_tf = "4h"
    if TF_RANK[high_tf] < TF_RANK[exec_tf]:
        high_tf, exec_tf = exec_tf, high_tf

    use_macro_filter = bool(src.get("use_macro_filter", True))
    macro_ema = _clamp_int(src.get("macro_ema"), 50, 10, 200)
    ema_fast = _clamp_int(src.get("ema_fast"), 20, 5, 80)
    ema_slow = _clamp_int(src.get("ema_slow"), 50, 10, 200)
    if ema_fast >= ema_slow:
        ema_slow = min(200, max(ema_fast + 5, 20))
        if ema_fast >= ema_slow:
            ema_fast = max(5, ema_slow - 5)

    donchian_period = _clamp_int(src.get("donchian_period"), 20, 5, 60)
    bb_period = _clamp_int(src.get("bb_period"), 20, 10, 50)
    bb_std = _clamp_float(src.get("bb_std"), 2.0, 1.2, 3.5, 2)

    fibo_min = _clamp_float(src.get("fibo_min"), 38.2, 20.0, 55.0, 1)
    fibo_max = _clamp_float(src.get("fibo_max"), 61.8, 45.0, 78.6, 1)
    if fibo_min >= fibo_max:
        fibo_min, fibo_max = 38.2, 61.8

    pullback_tolerance_pct = _clamp_float(src.get("pullback_tolerance_pct"), 0.6, 0.1, 3.0, 2)

    adx_min = _clamp_float(src.get("adx_min"), 20.0, 0.0, 45.0, 1)
    adx_max = _clamp_float(src.get("adx_max"), 100.0, 15.0, 100.0, 1)
    if adx_min > adx_max:
        adx_min, adx_max = 0.0, max(adx_max, 35.0)

    rsi_period = _clamp_int(src.get("rsi_period"), 14, 7, 28)

    if entry_type == "bollinger_reversion":
        def_l_min, def_l_max = 15.0, 42.0
        def_s_min, def_s_max = 58.0, 85.0
    else:
        def_l_min, def_l_max = 50.0, 72.0
        def_s_min, def_s_max = 28.0, 50.0

    rsi_long_min = _clamp_float(src.get("rsi_long_min"), def_l_min, 5.0, 75.0, 1)
    rsi_long_max = _clamp_float(src.get("rsi_long_max"), def_l_max, 25.0, 90.0, 1)
    if rsi_long_min >= rsi_long_max:
        rsi_long_min, rsi_long_max = def_l_min, def_l_max

    rsi_short_min = _clamp_float(src.get("rsi_short_min"), def_s_min, 10.0, 75.0, 1)
    rsi_short_max = _clamp_float(src.get("rsi_short_max"), def_s_max, 25.0, 95.0, 1)
    if rsi_short_min >= rsi_short_max:
        rsi_short_min, rsi_short_max = def_s_min, def_s_max

    atr_period = _clamp_int(src.get("atr_period"), 14, 7, 28)
    atr_sl_mult = _clamp_float(src.get("atr_sl_mult"), 2.0, 0.8, 4.5, 2)
    min_rr = _clamp_float(src.get("min_rr"), 2.2, 1.1, 5.0, 2)
    min_sl_pct = _clamp_float(src.get("min_sl_pct"), 0.25, 0.10, 2.5, 2)
    cooldown_minutes = _clamp_int(src.get("cooldown_minutes"), 120, 10, 1440)
    risk_usd = _clamp_float(src.get("risk_usd"), 10.0, 1.0, 1000.0, 2)

    is_default = bool(src.get("is_default", strat_id == "swing_4h_default"))
    origin = _clean_str(src.get("origin"), "system" if is_default else "gemini", max_len=24).lower()
    if origin not in {"system", "gemini", "manual"}:
        origin = "gemini"

    created_at = _clean_str(src.get("created_at"), datetime.now(timezone.utc).isoformat(), max_len=40)

    return {
        "id": strat_id,
        "name": name,
        "description": _clean_str(
            src.get("description"),
            f"{ENTRY_TYPE_LABELS[entry_type]} ({high_tf.upper()} -> {exec_tf.upper()})",
            max_len=300,
        ),
        "enabled": bool(src.get("enabled", False)),
        "is_default": is_default,
        "origin": origin,
        "entry_type": entry_type,
        "high_tf": high_tf,
        "exec_tf": exec_tf,
        "use_macro_filter": use_macro_filter,
        "macro_ema": macro_ema,
        "ema_fast": ema_fast,
        "ema_slow": ema_slow,
        "donchian_period": donchian_period,
        "bb_period": bb_period,
        "bb_std": bb_std,
        "fibo_min": fibo_min,
        "fibo_max": fibo_max,
        "pullback_tolerance_pct": pullback_tolerance_pct,
        "adx_min": adx_min,
        "adx_max": adx_max,
        "rsi_period": rsi_period,
        "rsi_long_min": rsi_long_min,
        "rsi_long_max": rsi_long_max,
        "rsi_short_min": rsi_short_min,
        "rsi_short_max": rsi_short_max,
        "atr_period": atr_period,
        "atr_sl_mult": atr_sl_mult,
        "min_rr": min_rr,
        "min_sl_pct": min_sl_pct,
        "cooldown_minutes": cooldown_minutes,
        "risk_usd": risk_usd,
        "ai_rationale": _clean_str(src.get("ai_rationale"), "", max_len=500),
        "pros": _clean_str_list(src.get("pros")),
        "cons": _clean_str_list(src.get("cons")),
        "ideal_market": _clean_str(src.get("ideal_market"), "", max_len=160),
        "created_at": created_at,
    }


def calculate_ema(closes: List[float], period: int) -> List[float]:
    if len(closes) < period or period <= 0:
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
    """Calcula el ADX(14) de Wilder para medir fuerza de tendencia."""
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


def calculate_bollinger(closes: List[float], period: int = 20, std_mult: float = 2.0) -> Optional[Tuple[float, float, float]]:
    if len(closes) < period:
        return None
    window = closes[-period:]
    mid = sum(window) / period
    variance = sum((x - mid) ** 2 for x in window) / period
    std = math.sqrt(variance)
    return (mid + std_mult * std, mid, mid - std_mult * std)


def calculate_macd(closes: List[float], fast: int = 12, slow: int = 26, signal: int = 9) -> Optional[Tuple[float, float, float]]:
    if len(closes) < slow + signal:
        return None
    ema_fast = calculate_ema(closes, fast)
    ema_slow = calculate_ema(closes, slow)
    if not ema_fast or not ema_slow:
        return None
    offset = len(ema_fast) - len(ema_slow)
    macd_series = [ema_fast[i + offset] - ema_slow[i] for i in range(len(ema_slow))]
    if len(macd_series) < signal:
        return None
    sig_series = calculate_ema(macd_series, signal)
    if not sig_series:
        return None
    macd_val = macd_series[-1]
    sig_val = sig_series[-1]
    return (macd_val, sig_val, macd_val - sig_val)


def evaluate_strategy(
    symbol: str,
    strategy: dict,
    data_cache: Dict[str, List[dict]],
    default_risk_usd: float = 10.0,
) -> Optional[dict]:
    """
    Evalúa una estrategia validada sobre los datos cacheados de Binance.
    Retorna un dict con la señal lista para guardar/enviar o None si no hay gatillo.
    """
    high_tf = strategy["high_tf"]
    exec_tf = strategy["exec_tf"]
    k_high = data_cache.get(high_tf)
    k_exec = data_cache.get(exec_tf)

    if not k_exec or len(k_exec) < 55:
        return None

    use_macro = bool(strategy.get("use_macro_filter", True))
    macro_ema_p = int(strategy.get("macro_ema", 50))
    if use_macro:
        if not k_high or len(k_high) < macro_ema_p + 2:
            return None
        closes_high = [c["close"] for c in k_high]
        ema_macro = calculate_ema(closes_high, macro_ema_p)
        if not ema_macro:
            return None
        price_high = closes_high[-1]
        macro_bull = price_high > ema_macro[-1]
        macro_bear = price_high < ema_macro[-1]
    else:
        macro_bull = True
        macro_bear = True

    closes_exec = [c["close"] for c in k_exec]
    ema_fast_p = int(strategy.get("ema_fast", 20))
    ema_slow_p = int(strategy.get("ema_slow", 50))
    rsi_p = int(strategy.get("rsi_period", 14))
    atr_p = int(strategy.get("atr_period", 14))

    ema_fast = calculate_ema(closes_exec, ema_fast_p)
    ema_slow = calculate_ema(closes_exec, ema_slow_p)
    adx_14 = calculate_adx(k_exec, 14)
    rsi_val = calculate_rsi(closes_exec, rsi_p)
    atr_val = calculate_atr(k_exec, atr_p)

    if not ema_fast or not ema_slow or adx_14 is None or rsi_val is None or not atr_val:
        return None

    # Filtro de fuerza tendencial ADX
    adx_min = float(strategy.get("adx_min", 20.0))
    adx_max = float(strategy.get("adx_max", 100.0))
    if adx_14 < adx_min or adx_14 > adx_max:
        return None

    last_candle = k_exec[-1]
    prev_candle = k_exec[-2]
    entry = last_candle["close"]
    entry_type = strategy["entry_type"]

    rsi_l_min = float(strategy["rsi_long_min"])
    rsi_l_max = float(strategy["rsi_long_max"])
    rsi_s_min = float(strategy["rsi_short_min"])
    rsi_s_max = float(strategy["rsi_short_max"])

    is_long = False
    is_short = False
    trigger_desc = ENTRY_TYPE_LABELS.get(entry_type, entry_type)

    if entry_type == "donchian_breakout":
        donchian_n = int(strategy.get("donchian_period", 20))
        if len(k_exec) < donchian_n + 2:
            return None
        lookback = k_exec[-(donchian_n + 1):-1]
        donchian_high = max(c["high"] for c in lookback)
        donchian_low = min(c["low"] for c in lookback)
        is_long = (
            macro_bull
            and ema_fast[-1] > ema_slow[-1]
            and entry > donchian_high
            and rsi_l_min <= rsi_val <= rsi_l_max
        )
        is_short = (
            macro_bear
            and ema_fast[-1] < ema_slow[-1]
            and entry < donchian_low
            and rsi_s_min <= rsi_val <= rsi_s_max
        )
        trigger_desc = f"EMA {ema_fast_p}/{ema_slow_p} + Ruptura Donchian({donchian_n})"

    elif entry_type == "ema_pullback":
        tol = float(strategy.get("pullback_tolerance_pct", 0.6)) / 100.0
        touched_ema_long = min(prev_candle["low"], last_candle["low"]) <= ema_fast[-1] * (1.0 + tol)
        touched_ema_short = max(prev_candle["high"], last_candle["high"]) >= ema_fast[-1] * (1.0 - tol)
        bull_reject = last_candle["close"] > last_candle["open"] and entry > ema_fast[-1]
        bear_reject = last_candle["close"] < last_candle["open"] and entry < ema_fast[-1]
        is_long = (
            macro_bull
            and ema_fast[-1] > ema_slow[-1]
            and touched_ema_long
            and bull_reject
            and rsi_l_min <= rsi_val <= rsi_l_max
        )
        is_short = (
            macro_bear
            and ema_fast[-1] < ema_slow[-1]
            and touched_ema_short
            and bear_reject
            and rsi_s_min <= rsi_val <= rsi_s_max
        )
        trigger_desc = f"Pullback EMA {ema_fast_p} (tendencia EMA {ema_slow_p})"

    elif entry_type == "bollinger_reversion":
        bb_p = int(strategy.get("bb_period", 20))
        bb_std = float(strategy.get("bb_std", 2.0))
        bb = calculate_bollinger(closes_exec, bb_p, bb_std)
        if not bb:
            return None
        bb_upper, _bb_mid, bb_lower = bb
        pierced_lower = min(prev_candle["low"], last_candle["low"]) <= bb_lower
        pierced_upper = max(prev_candle["high"], last_candle["high"]) >= bb_upper
        is_long = (
            macro_bull
            and pierced_lower
            and entry > bb_lower
            and last_candle["close"] > last_candle["open"]
            and rsi_l_min <= rsi_val <= rsi_l_max
        )
        is_short = (
            macro_bear
            and pierced_upper
            and entry < bb_upper
            and last_candle["close"] < last_candle["open"]
            and rsi_s_min <= rsi_val <= rsi_s_max
        )
        trigger_desc = f"Reversión Bandas Bollinger({bb_p}, {bb_std}σ)"

    elif entry_type == "ema_cross_momentum":
        if len(ema_fast) < 3 or len(ema_slow) < 3:
            return None
        macd = calculate_macd(closes_exec)
        if not macd:
            return None
        _m_line, _s_line, macd_hist = macd
        bull_cross = ema_fast[-1] > ema_slow[-1] and (
            ema_fast[-2] <= ema_slow[-2] or ema_fast[-3] <= ema_slow[-3]
        )
        bear_cross = ema_fast[-1] < ema_slow[-1] and (
            ema_fast[-2] >= ema_slow[-2] or ema_fast[-3] >= ema_slow[-3]
        )
        is_long = (
            macro_bull
            and bull_cross
            and macd_hist > 0
            and rsi_l_min <= rsi_val <= rsi_l_max
        )
        is_short = (
            macro_bear
            and bear_cross
            and macd_hist < 0
            and rsi_s_min <= rsi_val <= rsi_s_max
        )
        trigger_desc = f"Cruce EMA {ema_fast_p}/{ema_slow_p} + MACD"

    elif entry_type == "fibo_ema":
        window = k_exec[-40:]
        sw_high = max(c["high"] for c in window)
        sw_low = min(c["low"] for c in window)
        imp = sw_high - sw_low
        if imp <= 0:
            return None
        fibo_min = float(strategy.get("fibo_min", 38.2))
        fibo_max = float(strategy.get("fibo_max", 61.8))
        retrace_long = ((sw_high - entry) / imp) * 100.0
        retrace_short = ((entry - sw_low) / imp) * 100.0
        is_long = (
            macro_bull
            and entry > ema_slow[-1]
            and fibo_min <= retrace_long <= fibo_max
            and rsi_l_min <= rsi_val <= rsi_l_max
        )
        is_short = (
            macro_bear
            and entry < ema_slow[-1]
            and fibo_min <= retrace_short <= fibo_max
            and rsi_s_min <= rsi_val <= rsi_s_max
        )
        trigger_desc = f"Retroceso Fibo ({fibo_min}-{fibo_max}%) + EMA {ema_slow_p}"

    if not (is_long or is_short):
        return None

    atr_mult = float(strategy.get("atr_sl_mult", 2.0))
    rr_target = float(strategy.get("min_rr", 2.5))
    min_sl_pct = float(strategy.get("min_sl_pct", 0.25))
    risk_usd = float(strategy.get("risk_usd") or default_risk_usd)

    risk_dist = atr_val * atr_mult
    reward_dist = risk_dist * rr_target

    if is_long:
        direction = "COMPRA (LONG)"
        stop_loss = entry - risk_dist
        take_profit = entry + reward_dist
    else:
        direction = "VENTA (SHORT)"
        stop_loss = entry + risk_dist
        take_profit = entry - reward_dist

    sl_distance_pct = (risk_dist / entry) * 100.0
    atr_pct = (atr_val / entry) * 100.0
    if sl_distance_pct < min_sl_pct:
        return None

    capital_necesario = (risk_usd / sl_distance_pct) * 100.0

    return {
        "symbol": symbol,
        "strategy_id": strategy["id"],
        "strategy": strategy["name"],
        "entry_type": entry_type,
        "trigger_desc": trigger_desc,
        "timeframes": f"{high_tf.upper()} → {exec_tf.upper()}",
        "exec_tf": exec_tf,
        "use_macro_filter": use_macro,
        "macro_ema": macro_ema_p,
        "direction": direction,
        "adx_14": adx_14,
        "atr_pct": round(atr_pct, 2),
        "atr_sl_mult": atr_mult,
        "rsi_14": rsi_val,
        "entry": entry,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "sl_pct": round(sl_distance_pct, 2),
        "risk_usd": risk_usd,
        "capital_usd": round(capital_necesario, 2),
        "rr": round(rr_target, 2),
    }
