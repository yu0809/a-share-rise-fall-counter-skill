#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import math
import os
import random
import sys
import threading
import time
from bisect import bisect_right
from calendar import monthrange
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any


PERIOD_SPECS = (
    ("1y", "近一年"),
    ("3m", "近三个月"),
    ("1m", "近一个月"),
)


@dataclass(frozen=True)
class SymbolSnapshot:
    code: str
    name: str
    current_price: float | None


@dataclass(frozen=True)
class RuntimeConfig:
    adjust: str
    provider: str
    spot_provider: str
    retries: int
    backoff_base: float
    min_request_interval: float
    request_jitter: float
    calendar_buffer_days: int
    max_anchor_gap_days: int
    cache_dir: Path
    history_start: date
    history_end: date
    anchors: dict[str, date]
    include_bj: bool
    workers: int
    spot_cache_ttl_seconds: int
    progress_every: int
    output_format: str
    disable_env_proxy: bool


class RateLimiter:
    def __init__(self, min_interval: float, jitter: float) -> None:
        self.min_interval = max(0.0, min_interval)
        self.jitter = max(0.0, jitter)
        self._lock = threading.Lock()
        self._next_ready = 0.0

    def wait(self) -> None:
        if self.min_interval <= 0.0 and self.jitter <= 0.0:
            return

        with self._lock:
            now = time.monotonic()
            sleep_for = max(0.0, self._next_ready - now)
            jitter = random.uniform(0.0, self.jitter) if self.jitter > 0 else 0.0
            self._next_ready = max(now, self._next_ready) + self.min_interval + jitter

        if sleep_for > 0.0:
            time.sleep(sleep_for)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="统计当前时间点相对近一年、近三个月、近一个月 A 股上涨/下跌/平盘家数。",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--adjust",
        default="qfq",
        choices=("qfq", "hfq", "none"),
        help="历史价格复权方式；qfq 为前复权，hfq 为后复权，none 为不复权。",
    )
    parser.add_argument(
        "--provider",
        default="tencent",
        choices=("auto", "eastmoney", "tencent"),
        help="历史数据抓取源；默认 tencent 更适合大规模拉取，auto 会先试 Eastmoney 再回退 Tencent。",
    )
    parser.add_argument(
        "--spot-provider",
        default="auto",
        choices=("auto", "eastmoney", "sina"),
        help="实时快照抓取源；auto 会优先 Eastmoney，失败后回退 Sina。",
    )
    parser.add_argument(
        "--exclude-bj",
        action="store_true",
        help="排除北交所股票，仅统计沪深 A 股。",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="历史数据抓取并发数。不要盲目调高，否则更容易触发限流。",
    )
    parser.add_argument(
        "--min-request-interval",
        type=float,
        default=0.25,
        help="历史数据请求之间的全局最小间隔，单位秒。",
    )
    parser.add_argument(
        "--request-jitter",
        type=float,
        default=0.15,
        help="为历史数据请求增加随机抖动，单位秒。",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=4,
        help="历史数据单只股票的最大重试次数。",
    )
    parser.add_argument(
        "--backoff-base",
        type=float,
        default=1.0,
        help="重试退避基础秒数；每次失败按指数退避。",
    )
    parser.add_argument(
        "--calendar-buffer-days",
        type=int,
        default=15,
        help="向锚点日前额外回看多少自然日，用于覆盖节假日和周末。",
    )
    parser.add_argument(
        "--max-anchor-gap-days",
        type=int,
        default=15,
        help="锚点前最近成交日与锚点的最大允许间隔，超过则排除。",
    )
    parser.add_argument(
        "--spot-cache-ttl-seconds",
        type=int,
        default=300,
        help="实时快照缓存有效期，单位秒。",
    )
    parser.add_argument(
        "--use-env-proxy",
        action="store_true",
        help="默认会禁用 requests 继承环境代理；显式指定后保留环境代理配置。",
    )
    parser.add_argument(
        "--cache-dir",
        default=str(Path(__file__).resolve().parents[1] / ".cache"),
        help="本地缓存目录。",
    )
    parser.add_argument(
        "--max-symbols",
        type=int,
        default=None,
        help="只处理前 N 只股票，用于冒烟测试。",
    )
    parser.add_argument(
        "--progress-every",
        type=int,
        default=200,
        help="每处理多少只股票打印一次进度到 stderr。",
    )
    parser.add_argument(
        "--format",
        dest="output_format",
        choices=("markdown", "json", "text"),
        default="markdown",
        help="输出格式。",
    )
    return parser.parse_args()


def load_akshare() -> Any:
    try:
        import akshare as ak  # type: ignore
    except ImportError as exc:  # pragma: no cover - runtime dependency only
        raise SystemExit(
            "缺少依赖 akshare。先执行: "
            "pip install -r /Users/jaysonyu/Desktop/stock_skill/a-share-rise-fall-counter/requirements.txt"
        ) from exc

    return ak


def disable_requests_env_proxy() -> None:
    for key in (
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
    ):
        os.environ.pop(key, None)

    try:
        import requests
    except ImportError:
        return

    if getattr(requests.sessions.Session, "_a_share_counter_proxy_patched", False):
        return

    original_init = requests.sessions.Session.__init__

    def patched_init(self: Any, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        self.trust_env = False
        self.proxies = {}

    requests.sessions.Session.__init__ = patched_init
    requests.sessions.Session._a_share_counter_proxy_patched = True


def subtract_months(value: date, months: int) -> date:
    total_months = value.year * 12 + (value.month - 1) - months
    new_year = total_months // 12
    new_month = total_months % 12 + 1
    new_day = min(value.day, monthrange(new_year, new_month)[1])
    return date(new_year, new_month, new_day)


def subtract_years(value: date, years: int) -> date:
    new_year = value.year - years
    new_day = min(value.day, monthrange(new_year, value.month)[1])
    return date(new_year, value.month, new_day)


def compute_anchors(today: date) -> dict[str, date]:
    return {
        "1y": subtract_years(today, 1),
        "3m": subtract_months(today, 3),
        "1m": subtract_months(today, 1),
    }


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def write_json(path: Path, payload: Any) -> None:
    ensure_dir(path.parent)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(path)


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def safe_float(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        if math.isnan(value) or math.isinf(value):
            return None
        return float(value)

    text = str(value).strip().replace(",", "")
    if not text or text in {"-", "--", "nan", "None", "null"}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def normalize_symbol_code(raw_value: Any) -> str:
    text = str(raw_value).strip().lower()
    if not text:
        return ""
    if text.startswith(("sh", "sz", "bj")):
        text = text[2:]
    return text


def normalize_date_text(raw_value: Any) -> str | None:
    if raw_value is None:
        return None
    if isinstance(raw_value, datetime):
        return raw_value.date().isoformat()
    if isinstance(raw_value, date):
        return raw_value.isoformat()

    text = str(raw_value).strip()
    if not text:
        return None

    text = text.replace("/", "-")
    if " " in text:
        text = text.split(" ", 1)[0]

    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"

    try:
        return datetime.fromisoformat(text).date().isoformat()
    except ValueError:
        return text


def is_bj_code(code: str) -> bool:
    return code.startswith(("4", "8")) or code.startswith("92")


def market_prefix_for_tencent(code: str) -> str:
    if is_bj_code(code):
        return "bj"
    if code.startswith(("5", "6", "9")):
        return "sh"
    return "sz"


def normalize_adjust(adjust: str) -> str:
    return "" if adjust == "none" else adjust


def history_cache_path(cache_dir: Path, provider: str, adjust: str, start_date: date, end_date: date, symbol: str) -> Path:
    adjust_key = adjust or "raw"
    scope_key = f"{start_date.isoformat()}_{end_date.isoformat()}"
    return cache_dir / "history" / provider / adjust_key / scope_key / f"{symbol}.json"


def load_cached_spot_snapshot(cache_dir: Path, ttl_seconds: int) -> list[dict[str, Any]] | None:
    cache_path = cache_dir / "spot_snapshot.json"
    if not cache_path.exists():
        return None

    try:
        payload = read_json(cache_path)
    except Exception:
        return None

    fetched_at = safe_float(payload.get("fetched_at_epoch"))
    if fetched_at is None:
        return None

    if time.time() - fetched_at > ttl_seconds:
        return None

    records = payload.get("records")
    if not isinstance(records, list):
        return None

    return records


def cache_spot_snapshot(cache_dir: Path, records: list[dict[str, Any]]) -> None:
    write_json(
        cache_dir / "spot_snapshot.json",
        {
            "fetched_at_epoch": time.time(),
            "records": records,
        },
    )


def normalize_spot_frame(frame: Any) -> list[dict[str, Any]]:
    required_columns = ("代码", "名称", "最新价")
    missing = [column for column in required_columns if column not in frame.columns]
    if missing:
        raise RuntimeError(f"实时快照字段缺失: {', '.join(missing)}")

    records: list[dict[str, Any]] = []
    for code, name, price in zip(frame["代码"], frame["名称"], frame["最新价"]):
        normalized_code = normalize_symbol_code(code)
        if not normalized_code:
            continue
        records.append(
            {
                "代码": normalized_code,
                "名称": str(name).strip(),
                "最新价": safe_float(price),
            }
        )
    return records


def fetch_spot_from_eastmoney(ak: Any) -> list[dict[str, Any]]:
    frame = ak.stock_zh_a_spot_em()
    return normalize_spot_frame(frame)


def fetch_spot_from_sina(ak: Any) -> list[dict[str, Any]]:
    frame = ak.stock_zh_a_spot()
    return normalize_spot_frame(frame)


def load_spot_snapshot(
    ak: Any,
    cache_dir: Path,
    ttl_seconds: int,
    retries: int,
    backoff_base: float,
    spot_provider: str,
) -> list[dict[str, Any]]:
    cached = load_cached_spot_snapshot(cache_dir, ttl_seconds)
    if cached is not None:
        return cached

    providers = ["eastmoney", "sina"] if spot_provider == "auto" else [spot_provider]
    last_error: Exception | None = None

    for provider in providers:
        for attempt in range(1, retries + 1):
            try:
                if provider == "eastmoney":
                    records = fetch_spot_from_eastmoney(ak)
                elif provider == "sina":
                    records = fetch_spot_from_sina(ak)
                else:
                    raise RuntimeError(f"不支持的实时快照源: {provider}")

                cache_spot_snapshot(cache_dir, records)
                return records
            except Exception as exc:  # pragma: no cover - runtime network behavior
                last_error = exc
                if attempt >= retries:
                    break
                retry_sleep(backoff_base, attempt)

    if last_error is None:
        raise RuntimeError("实时快照抓取失败")
    raise RuntimeError(f"实时快照抓取失败: {last_error}")


def build_universe(records: list[dict[str, Any]], include_bj: bool, max_symbols: int | None) -> list[SymbolSnapshot]:
    universe: list[SymbolSnapshot] = []

    for item in records:
        code = str(item.get("代码", "")).strip()
        if not code:
            continue
        if not include_bj and is_bj_code(code):
            continue
        universe.append(
            SymbolSnapshot(
                code=code,
                name=str(item.get("名称", "")).strip(),
                current_price=safe_float(item.get("最新价")),
            )
        )

    universe.sort(key=lambda item: item.code)
    if max_symbols is not None:
        return universe[: max(0, max_symbols)]
    return universe


def normalize_history_frame(frame: Any) -> list[list[Any]]:
    if frame is None or getattr(frame, "empty", True):
        return []

    date_column = next((column for column in ("日期", "date", "trade_date") if column in frame.columns), None)
    close_column = next((column for column in ("收盘", "close", "Close") if column in frame.columns), None)
    if date_column is None or close_column is None:
        raise RuntimeError(f"历史数据字段缺失，现有字段: {list(frame.columns)}")

    records: list[list[Any]] = []
    for raw_date, raw_close in zip(frame[date_column], frame[close_column]):
        date_text = normalize_date_text(raw_date)
        close_value = safe_float(raw_close)
        if date_text is None or close_value is None:
            continue
        records.append([date_text, close_value])

    records.sort(key=lambda item: item[0])
    return records


def fetch_history_from_eastmoney(
    ak: Any,
    symbol: str,
    start_date: date,
    end_date: date,
    adjust: str,
) -> list[list[Any]]:
    frame = ak.stock_zh_a_hist(
        symbol=symbol,
        period="daily",
        start_date=start_date.strftime("%Y%m%d"),
        end_date=end_date.strftime("%Y%m%d"),
        adjust=adjust,
    )
    return normalize_history_frame(frame)


def fetch_history_from_tencent(
    ak: Any,
    symbol: str,
    start_date: date,
    end_date: date,
    adjust: str,
) -> list[list[Any]]:
    history_func = getattr(ak, "stock_zh_a_hist_tx", None)
    if history_func is None:
        raise RuntimeError("当前 akshare 版本不包含 stock_zh_a_hist_tx")

    frame = history_func(
        symbol=f"{market_prefix_for_tencent(symbol)}{symbol}",
        start_date=start_date.strftime("%Y%m%d"),
        end_date=end_date.strftime("%Y%m%d"),
        adjust=adjust,
        timeout=10,
    )
    return normalize_history_frame(frame)


def retry_sleep(backoff_base: float, attempt: int) -> None:
    wait_seconds = backoff_base * (2 ** max(0, attempt - 1)) + random.uniform(0.0, 0.75)
    time.sleep(wait_seconds)


def fetch_history_records(
    ak: Any,
    symbol: str,
    config: RuntimeConfig,
    limiter: RateLimiter,
) -> tuple[list[list[Any]], str]:
    adjust = normalize_adjust(config.adjust)

    providers: list[str]
    if config.provider == "auto":
        providers = ["eastmoney", "tencent"]
    else:
        providers = [config.provider]

    last_error: Exception | None = None

    for provider in providers:
        cache_path = history_cache_path(
            cache_dir=config.cache_dir,
            provider=provider,
            adjust=adjust,
            start_date=config.history_start,
            end_date=config.history_end,
            symbol=symbol,
        )

        if cache_path.exists():
            try:
                payload = read_json(cache_path)
                if isinstance(payload, list):
                    return payload, provider
            except Exception:
                pass

        for attempt in range(1, config.retries + 1):
            try:
                limiter.wait()
                if provider == "eastmoney":
                    records = fetch_history_from_eastmoney(
                        ak=ak,
                        symbol=symbol,
                        start_date=config.history_start,
                        end_date=config.history_end,
                        adjust=adjust,
                    )
                elif provider == "tencent":
                    records = fetch_history_from_tencent(
                        ak=ak,
                        symbol=symbol,
                        start_date=config.history_start,
                        end_date=config.history_end,
                        adjust=adjust,
                    )
                else:
                    raise RuntimeError(f"不支持的数据源: {provider}")

                write_json(cache_path, records)
                return records, provider
            except Exception as exc:  # pragma: no cover - runtime network behavior
                last_error = exc
                if attempt >= config.retries:
                    break
                retry_sleep(config.backoff_base, attempt)

    if last_error is None:
        raise RuntimeError(f"{symbol} 历史数据抓取失败")
    raise RuntimeError(f"{symbol} 历史数据抓取失败: {last_error}")


def find_anchor_record(records: list[list[Any]], anchor: date) -> tuple[str, float] | None:
    if not records:
        return None

    dates = [str(item[0]) for item in records]
    target = anchor.isoformat()
    index = bisect_right(dates, target) - 1
    if index < 0:
        return None

    record = records[index]
    return str(record[0]), float(record[1])


def classify_direction(current_price: float, start_price: float) -> str:
    if math.isclose(current_price, start_price, rel_tol=0.0, abs_tol=1e-9):
        return "flat"
    if current_price > start_price:
        return "up"
    return "down"


def summarize_symbol(
    ak: Any,
    snapshot: SymbolSnapshot,
    config: RuntimeConfig,
    limiter: RateLimiter,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "code": snapshot.code,
        "name": snapshot.name,
        "current_price": snapshot.current_price,
        "periods": {},
    }

    if snapshot.current_price is None or snapshot.current_price <= 0:
        for period_key, _ in PERIOD_SPECS:
            payload["periods"][period_key] = {"excluded_reason": "missing_current_price"}
        return payload

    try:
        records, provider_used = fetch_history_records(ak=ak, symbol=snapshot.code, config=config, limiter=limiter)
        payload["provider_used"] = provider_used
    except Exception as exc:
        payload["history_error"] = str(exc)
        for period_key, _ in PERIOD_SPECS:
            payload["periods"][period_key] = {"excluded_reason": "history_fetch_failed"}
        return payload

    if not records:
        for period_key, _ in PERIOD_SPECS:
            payload["periods"][period_key] = {"excluded_reason": "empty_history"}
        return payload

    first_trade_date = datetime.fromisoformat(str(records[0][0])).date()

    for period_key, _ in PERIOD_SPECS:
        anchor_date = config.anchors[period_key]
        anchor_record = find_anchor_record(records, anchor_date)
        if anchor_record is None:
            payload["periods"][period_key] = {"excluded_reason": "listed_after_anchor"}
            continue

        start_trade_date_text, start_close = anchor_record
        start_trade_date = datetime.fromisoformat(start_trade_date_text).date()
        gap_days = (anchor_date - start_trade_date).days
        if gap_days > config.max_anchor_gap_days:
            payload["periods"][period_key] = {
                "excluded_reason": "anchor_gap_too_large",
                "start_trade_date": start_trade_date_text,
                "anchor_gap_days": gap_days,
            }
            continue

        if first_trade_date > anchor_date:
            payload["periods"][period_key] = {"excluded_reason": "listed_after_anchor"}
            continue

        current_price = float(snapshot.current_price)
        direction = classify_direction(current_price, start_close)
        payload["periods"][period_key] = {
            "direction": direction,
            "start_trade_date": start_trade_date_text,
            "start_close": start_close,
            "end_price": current_price,
            "delta": current_price - start_close,
            "change_ratio": None if start_close == 0 else (current_price / start_close - 1.0),
        }

    return payload


def make_unexpected_failure_payload(snapshot: SymbolSnapshot, error_message: str) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "code": snapshot.code,
        "name": snapshot.name,
        "current_price": snapshot.current_price,
        "history_error": error_message,
        "periods": {},
    }
    for period_key, _ in PERIOD_SPECS:
        payload["periods"][period_key] = {"excluded_reason": "unexpected_error"}
    return payload


def build_summary(
    symbol_results: list[dict[str, Any]],
    config: RuntimeConfig,
    as_of: datetime,
    universe_size: int,
) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "as_of": as_of.isoformat(timespec="seconds"),
        "market_scope": "沪深京A股" if config.include_bj else "沪深A股",
        "adjust": config.adjust,
        "provider": config.provider,
        "universe_size": universe_size,
        "periods": {},
    }

    for period_key, period_label in PERIOD_SPECS:
        counts = {"up": 0, "down": 0, "flat": 0}
        excluded_reasons: dict[str, int] = {}

        for item in symbol_results:
            period_payload = item["periods"][period_key]
            direction = period_payload.get("direction")
            if direction in counts:
                counts[direction] += 1
                continue

            reason = period_payload.get("excluded_reason", "unknown")
            excluded_reasons[reason] = excluded_reasons.get(reason, 0) + 1

        valid = counts["up"] + counts["down"] + counts["flat"]
        excluded = sum(excluded_reasons.values())
        coverage_ratio = 0.0 if universe_size == 0 else valid / universe_size

        summary["periods"][period_key] = {
            "label": period_label,
            "anchor_date": config.anchors[period_key].isoformat(),
            "up": counts["up"],
            "down": counts["down"],
            "flat": counts["flat"],
            "excluded": excluded,
            "valid": valid,
            "coverage_ratio": coverage_ratio,
            "excluded_reasons": excluded_reasons,
        }

    return summary


def render_markdown(summary: dict[str, Any]) -> str:
    lines = [
        f"统计时点: {summary['as_of']}",
        f"市场范围: {summary['market_scope']}",
        f"复权口径: {summary['adjust']}",
        f"历史数据源: {summary['provider']}",
        f"股票样本数: {summary['universe_size']}",
        "",
        "| 区间 | 锚点日期 | 上涨 | 下跌 | 平盘 | 排除 | 覆盖率 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]

    for period_key, _ in PERIOD_SPECS:
        item = summary["periods"][period_key]
        lines.append(
            "| {label} | {anchor_date} | {up} | {down} | {flat} | {excluded} | {coverage:.2%} |".format(
                label=item["label"],
                anchor_date=item["anchor_date"],
                up=item["up"],
                down=item["down"],
                flat=item["flat"],
                excluded=item["excluded"],
                coverage=item["coverage_ratio"],
            )
        )

    lines.extend(["", "排除原因汇总:"])
    for period_key, _ in PERIOD_SPECS:
        item = summary["periods"][period_key]
        reason_text = ", ".join(
            f"{reason}={count}" for reason, count in sorted(item["excluded_reasons"].items())
        ) or "无"
        lines.append(f"- {item['label']}: {reason_text}")

    return "\n".join(lines)


def render_text(summary: dict[str, Any]) -> str:
    lines = [
        f"统计时点: {summary['as_of']}",
        f"市场范围: {summary['market_scope']}",
        f"复权口径: {summary['adjust']}",
        f"历史数据源: {summary['provider']}",
        f"股票样本数: {summary['universe_size']}",
    ]

    for period_key, _ in PERIOD_SPECS:
        item = summary["periods"][period_key]
        lines.append(
            (
                f"{item['label']} ({item['anchor_date']}): "
                f"上涨 {item['up']}，下跌 {item['down']}，平盘 {item['flat']}，"
                f"排除 {item['excluded']}，覆盖率 {item['coverage_ratio']:.2%}"
            )
        )

    return "\n".join(lines)


def emit_output(summary: dict[str, Any], output_format: str) -> None:
    if output_format == "json":
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return
    if output_format == "text":
        print(render_text(summary))
        return
    print(render_markdown(summary))


def log(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def main() -> None:
    args = parse_args()
    if not args.use_env_proxy:
        disable_requests_env_proxy()
    ak = load_akshare()

    today = datetime.now().date()
    anchors = compute_anchors(today)
    history_start = min(anchors.values()) - timedelta(days=max(0, args.calendar_buffer_days))
    history_end = max(anchors.values())
    cache_dir = Path(args.cache_dir).expanduser().resolve()
    ensure_dir(cache_dir)

    config = RuntimeConfig(
        adjust=args.adjust,
        provider=args.provider,
        spot_provider=args.spot_provider,
        retries=max(1, args.retries),
        backoff_base=max(0.1, args.backoff_base),
        min_request_interval=max(0.0, args.min_request_interval),
        request_jitter=max(0.0, args.request_jitter),
        calendar_buffer_days=max(0, args.calendar_buffer_days),
        max_anchor_gap_days=max(0, args.max_anchor_gap_days),
        cache_dir=cache_dir,
        history_start=history_start,
        history_end=history_end,
        anchors=anchors,
        include_bj=not args.exclude_bj,
        workers=max(1, args.workers),
        spot_cache_ttl_seconds=max(0, args.spot_cache_ttl_seconds),
        progress_every=max(1, args.progress_every),
        output_format=args.output_format,
        disable_env_proxy=not args.use_env_proxy,
    )

    log("加载 A 股实时快照...")
    spot_records = load_spot_snapshot(
        ak=ak,
        cache_dir=config.cache_dir,
        ttl_seconds=config.spot_cache_ttl_seconds,
        retries=config.retries,
        backoff_base=config.backoff_base,
        spot_provider=config.spot_provider,
    )
    universe = build_universe(
        records=spot_records,
        include_bj=config.include_bj,
        max_symbols=args.max_symbols,
    )
    log(f"股票数: {len(universe)}，历史区间: {config.history_start.isoformat()} -> {config.history_end.isoformat()}")

    limiter = RateLimiter(
        min_interval=config.min_request_interval,
        jitter=config.request_jitter,
    )

    symbol_results: list[dict[str, Any]] = []
    processed = 0

    with ThreadPoolExecutor(max_workers=config.workers) as executor:
        futures = {
            executor.submit(summarize_symbol, ak, snapshot, config, limiter): snapshot
            for snapshot in universe
        }

        for future in as_completed(futures):
            snapshot = futures[future]
            try:
                symbol_results.append(future.result())
            except Exception as exc:  # pragma: no cover - unexpected runtime behavior
                symbol_results.append(make_unexpected_failure_payload(snapshot, str(exc)))
            processed += 1
            if processed % config.progress_every == 0 or processed == len(universe):
                log(f"已处理 {processed}/{len(universe)}")

    symbol_results.sort(key=lambda item: item["code"])
    summary = build_summary(
        symbol_results=symbol_results,
        config=config,
        as_of=datetime.now(),
        universe_size=len(universe),
    )
    emit_output(summary=summary, output_format=config.output_format)


if __name__ == "__main__":
    main()
