"""Beginner-friendly dashboard for exploring public crypto market data."""

# Embedded CSS/JavaScript intentionally uses long lines for browser-side rendering.
# ruff: noqa: E501

from __future__ import annotations

import json
import uuid
from datetime import date, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from typing import Any, Iterable
from urllib.parse import urlparse

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
import streamlit.components.v1 as components

from .crypto_data import (
    CryptoQuoteSnapshot,
    CryptoWebSocketManager,
    fetch_common_crypto_symbols,
    fetch_crypto_ohlcv,
    fetch_crypto_trading_fees,
)

COMMON_EXCHANGES = {
    "binance": "Binance",
    "kraken": "Kraken",
    "okx": "OKX",
    "coinbase": "Coinbase",
    "bybit": "Bybit",
    "bitfinex": "Bitfinex",
    "kucoin": "KuCoin",
    "coinex": "CoinEx",
    "mexc": "MEXC",
    "lbank": "LBank",
    "bitmart": "BitMart",
    "xt": "XT.COM",
    "bitget": "Bitget",
    "phemex": "Phemex",
}
DEFAULT_EXCHANGES = ["binance", "kraken", "okx"]
DEFAULT_SYMBOLS = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "XRP/USDT", "DOGE/USDT"]
TIMEFRAME_LABELS = {
    "1m": "1 minute",
    "5m": "5 minutes",
    "15m": "15 minutes",
    "30m": "30 minutes",
    "1h": "1 hour",
    "4h": "4 hours",
    "1d": "1 day",
    "1w": "1 week",
}
BAR_CHART_WIDTH = 1000
BAR_CHART_HEIGHT = 420

_CHART_MANAGERS: dict[str, CryptoWebSocketManager] = {}
_CHART_CONFIGS: dict[str, dict[str, Any]] = {}
_CHART_SERVER: ThreadingHTTPServer | None = None
_CHART_SERVER_LOCK = Lock()


class _ChartDataHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        parts = urlparse(self.path).path.strip("/").split("/")
        manager = _CHART_MANAGERS.get(parts[1]) if len(parts) == 2 and parts[0] == "data" else None
        if manager is None:
            self.send_error(404)
            return
        snapshots, errors = manager.snapshot()
        token = parts[1]
        config = _CHART_CONFIGS.get(token, {})
        payload = {
            "snapshots": [
                {
                    "exchange": item.exchange_id,
                    "symbol": item.symbol,
                    "bid": item.bid,
                    "ask": item.ask,
                    "midpoint": (item.bid + item.ask) / 2,
                    "timestamp": str(item.timestamp),
                }
                for item in snapshots
            ],
            "errors": errors,
        }
        if config.get("mode") == "relative":
            payload["relative_bars"] = _relative_chart_bars(
                snapshots,
                config.get("fee_rates", {}),
            )
        body = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args: object) -> None:
        return


def _chart_data_url(
    manager: CryptoWebSocketManager,
    state_prefix: str,
    mode: str,
    reference_exchange: str,
    fee_rates: dict[str, float] | None = None,
) -> str:
    global _CHART_SERVER
    with _CHART_SERVER_LOCK:
        if _CHART_SERVER is None:
            _CHART_SERVER = ThreadingHTTPServer(("127.0.0.1", 0), _ChartDataHandler)
            Thread(target=_CHART_SERVER.serve_forever, daemon=True).start()
        token_key = f"{state_prefix}_chart_token"
        token = st.session_state.get(token_key)
        if token is None:
            token = uuid.uuid4().hex
            st.session_state[token_key] = token
        _CHART_MANAGERS[token] = manager
        _CHART_CONFIGS[token] = {
            "mode": mode,
            "fee_rates": fee_rates or {},
            "reference_exchange": reference_exchange,
        }
        port = _CHART_SERVER.server_address[1]
    return f"http://127.0.0.1:{port}/data/{token}"


def _render_live_bar_chart(
    manager: CryptoWebSocketManager,
    state_prefix: str,
    mode: str,
    reference_exchange: str = "",
    fee_rates: dict[str, float] | None = None,
) -> None:
    data_url = _chart_data_url(manager, state_prefix, mode, reference_exchange, fee_rates)
    mode_json = json.dumps(mode)
    reference_json = json.dumps(reference_exchange)
    html = f"""
    <style>
      :root {{ color-scheme: light; font-family: -apple-system, BlinkMacSystemFont, sans-serif; }}
      body {{ margin: 0; background: transparent; color: #172033; }}
      .shell {{ box-sizing: border-box; width: {BAR_CHART_WIDTH}px; max-width: 100%; height: {BAR_CHART_HEIGHT}px; overflow: auto;
                border: 1px solid #d9dee8; border-radius: 10px; background: #fff; padding: 14px; }}
      .title {{ font-size: 15px; font-weight: 650; margin-bottom: 8px; }}
      .status {{ color: #667085; font-size: 12px; min-height: 18px; margin-bottom: 8px; }}
      .group {{ margin: 0 0 16px; }}
      .pair {{ font-size: 13px; font-weight: 650; margin-bottom: 6px; }}
      .row {{ display: grid; grid-template-columns: 118px 1fr 90px; gap: 8px; align-items: center;
              min-height: 24px; font-size: 12px; }}
      .pair-row {{ display: grid; grid-template-columns: 118px minmax(90px, 1fr) 64px minmax(90px, 1fr) 74px;
                   gap: 8px; align-items: center; min-height: 24px; font-size: 12px; }}
      .header-row {{ color: #667085; font-size: 11px; min-height: 18px; }}
      .column-label {{ text-align: center; white-space: nowrap; }}
      .market {{ overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: #475467; }}
      .direction {{ display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: #98a2b3; font-size: 10px; }}
      .track {{ height: 14px; background: #eef1f6; border-radius: 4px; position: relative; overflow: hidden; }}
      .bar {{ position: absolute; top: 0; height: 100%; border-radius: 4px; z-index: 0;
              transition: width .18s ease, left .18s ease; }}
      .positive {{ background: #1f9d72; }}
      .negative {{ background: #d95c5c; }}
      .neutral {{ background: #5574c9; }}
      .gross {{ background: #5574c9; }}
      .gross.positive {{ background: #1f9d72; }}
      .gross.negative {{ background: #d95c5c; }}
      .net {{ background: #1f9d72; }}
      .net.negative {{ background: #d95c5c; }}
      .value {{ text-align: right; font-variant-numeric: tabular-nums; }}
      .center {{ position: absolute; left: 50%; top: 0; bottom: 0; width: 1px; background: #98a2b3; z-index: 1; }}
      .empty {{ color: #667085; padding: 160px 8px; text-align: center; }}
    </style>
    <div class="shell">
      <div class="title" id="title"></div>
      <div class="status" id="status">Connecting to live data...</div>
      <div id="chart"></div>
    </div>
    <script>
      const endpoint = {json.dumps(data_url)};
      const chartMode = {mode_json};
      const referenceExchange = {reference_json};
      const chart = document.getElementById('chart');
      const status = document.getElementById('status');
      const title = document.getElementById('title');
      title.textContent = chartMode === 'relative'
        ? 'Potential trade edge vs best sell market'
        : 'Live prices by market';

      function escapeHtml(value) {{
        return String(value).replace(/[&<>'\"]/g, character => ({{'&':'&amp;','<':'&lt;','>':'&gt;',\"'\":'&#39;',\"\\\"\":'&quot;'}}[character]));
      }}

      function render(payload) {{
        const snapshots = payload.snapshots || [];
        const relativeBars = payload.relative_bars || [];
        if (chartMode === 'relative') {{
          if (!relativeBars.length) {{
            chart.innerHTML = '<div class="empty">Waiting for the first live cross-market prices...</div>';
            status.textContent = (payload.errors || []).length + ' stream issue(s); waiting for data';
            return;
          }}
          const grouped = {{}};
          relativeBars.forEach(item => (grouped[item.symbol] ||= []).push(item));
          let output = '';
          Object.keys(grouped).sort().forEach(symbol => {{
            const rows = grouped[symbol];
            const values = rows.flatMap(item => [item.gross, item.net ?? 0]);
            const scale = Math.max(1, ...values.map(value => Math.abs(value)));
            output += '<div class="group"><div class="pair">' + escapeHtml(symbol) + '</div>';
            output += '<div class="pair-row header-row"><div class="market">Market</div><div class="column-label">Before costs</div><div></div><div class="column-label">After fees</div><div></div></div>';
            rows.forEach(item => {{
              const gross = Number(item.gross);
              const net = item.net === null ? null : Number(item.net);
              const grossWidth = Math.min(100, Math.abs(gross) / scale * 45);
              const netWidth = net === null ? 0 : Math.min(100, Math.abs(net) / scale * 45);
              const grossLeft = gross >= 0 ? 50 : 50 - grossWidth;
              const netLeft = net === null ? 50 : (net >= 0 ? 50 : 50 - netWidth);
              const grossLabel = (gross >= 0 ? '+' : '') + gross.toFixed(3) + '%';
              const netLabel = net === null ? 'Fee unavailable' : (net >= 0 ? '+' : '') + net.toFixed(3) + '%';
              const grossClass = gross >= 0 ? 'gross positive' : 'gross negative';
              const netClass = net === null ? 'net' : (net >= 0 ? 'net positive' : 'net negative');
              output += '<div class="pair-row"><div class="market" title="' + escapeHtml(item.direction) + '">' + escapeHtml(item.exchange) + '<span class="direction">' + escapeHtml(item.direction) + '</span></div>';
              output += '<div class="track"><div class="center"></div><div class="bar ' + grossClass + '" style="width:' + grossWidth + '%;left:' + grossLeft + '%"></div></div>';
              output += '<div class="value">' + grossLabel + '</div>';
              output += '<div class="track"><div class="center"></div><div class="bar ' + netClass + '" style="width:' + netWidth + '%;left:' + netLeft + '%"></div></div>';
              output += '<div class="value">' + netLabel + '</div></div>';
            }});
            output += '</div>';
          }});
          chart.innerHTML = output;
          const issueCount = (payload.errors || []).length;
          status.textContent = 'WebSocket connected · updated ' + new Date().toLocaleTimeString() + (issueCount ? ' · ' + issueCount + ' issue(s)' : '');
          return;
        }}
        if (!snapshots.length) {{
          chart.innerHTML = '<div class="empty">Waiting for the WebSocket to provide prices...</div>';
          status.textContent = (payload.errors || []).length + ' stream issue(s); waiting for data';
          return;
        }}
        const grouped = {{}};
        snapshots.forEach(item => (grouped[item.symbol] ||= []).push(item));
        let output = '';
        Object.keys(grouped).sort().forEach(symbol => {{
          const rows = grouped[symbol];
          const values = rows.map(item => item.midpoint);
          const scale = Math.max(...values, 1);
          output += '<div class="group"><div class="pair">' + escapeHtml(symbol) + '</div>';
          rows.sort((a, b) => a.exchange.localeCompare(b.exchange)).forEach(item => {{
            const value = item.midpoint;
            const width = Math.min(100, Math.abs(value) / scale * 100);
            const left = 0;
            const barClass = 'neutral';
            const label = value.toLocaleString(undefined, {{ maximumSignificantDigits: 8 }});
            output += '<div class="row"><div class="market">' + escapeHtml(item.exchange) + '</div>';
            output += '<div class="track"><div class="bar ' + barClass + '" style="width:' + width + '%;left:' + left + '%"></div></div>';
            output += '<div class="value">' + label + '</div></div>';
          }});
          output += '</div>';
        }});
        chart.innerHTML = output;
        const issueCount = (payload.errors || []).length;
        status.textContent = 'WebSocket connected · updated ' + new Date().toLocaleTimeString() + (issueCount ? ' · ' + issueCount + ' issue(s)' : '');
      }}

      async function update() {{
        try {{
          const response = await fetch(endpoint, {{ cache: 'no-store' }});
          render(await response.json());
        }} catch (error) {{
          status.textContent = 'Chart data connection unavailable';
        }}
      }}
      update();
      setInterval(update, 250);
    </script>
    """
    components.html(html, height=BAR_CHART_HEIGHT + 40, scrolling=False)


def _selected_exchanges(selected: Iterable[str], additional: str) -> list[str]:
    exchanges = list(selected)
    for item in additional.split(","):
        exchange_id = item.strip().lower()
        if exchange_id and exchange_id not in exchanges:
            exchanges.append(exchange_id)
    return exchanges


def _exchange_label(exchange_id: str) -> str:
    return COMMON_EXCHANGES.get(exchange_id, exchange_id)


def _money(value: float) -> str:
    return f"{value:,.8g}"


def _net_cross_market_difference(
    buy_ask: float,
    sell_bid: float,
    buy_fee_rate: float,
    sell_fee_rate: float | None = None,
) -> float:
    """Estimate the edge after applying each market's fee to its side."""
    if sell_fee_rate is None:
        sell_fee_rate = buy_fee_rate
    return (sell_bid * (1.0 - sell_fee_rate)) / (buy_ask * (1.0 + buy_fee_rate)) - 1.0


@st.cache_data(ttl=3600, show_spinner=False)
def _available_crypto_symbols(exchanges: tuple[str, ...]) -> tuple[list[str], list[dict[str, str]]]:
    """Cache exchange market metadata while allowing prices to refresh independently."""
    return fetch_common_crypto_symbols(exchanges)


@st.cache_data(ttl=3600, show_spinner=False)
def _crypto_trading_fees(
    exchanges: tuple[str, ...],
) -> tuple[dict[str, float], list[dict[str, str]]]:
    """Cache public exchange fee schedules separately from rapidly changing quotes."""
    return fetch_crypto_trading_fees(exchanges)


def _default_available_symbols(options: list[str]) -> list[str]:
    defaults = [symbol for symbol in DEFAULT_SYMBOLS if symbol in options]
    return defaults if defaults else options[: min(5, len(options))]


def _websocket_manager(state_prefix: str) -> CryptoWebSocketManager:
    key = f"{state_prefix}_websocket_manager"
    if key not in st.session_state:
        st.session_state[key] = CryptoWebSocketManager()
    return st.session_state[key]


def _stop_inactive_streams(active_prefix: str) -> None:
    for prefix in ("crypto_current", "crypto_relative", "crypto_all_relative"):
        if prefix == active_prefix:
            continue
        manager = st.session_state.get(f"{prefix}_websocket_manager")
        if manager is not None:
            manager.stop()
            st.session_state.pop(f"{prefix}_stream_key", None)


def _quote_frame(snapshots: list[CryptoQuoteSnapshot]) -> pd.DataFrame:
    rows = []
    for snapshot in snapshots:
        midpoint = (snapshot.bid + snapshot.ask) / 2
        spread = snapshot.ask - snapshot.bid
        rows.append(
            {
                "Exchange": _exchange_label(snapshot.exchange_id),
                "Exchange ID": snapshot.exchange_id,
                "Pair": snapshot.symbol,
                "Bid": snapshot.bid,
                "Ask": snapshot.ask,
                "Midpoint": midpoint,
                "Spread": spread,
                "Spread %": spread / midpoint if midpoint else 0.0,
                "Bid size": snapshot.bid_size,
                "Ask size": snapshot.ask_size,
                "Observed (UTC)": snapshot.timestamp,
            }
        )
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows).sort_values(["Pair", "Exchange ID"]).reset_index(drop=True)


def _relative_chart_bars(
    snapshots: list[CryptoQuoteSnapshot],
    fee_rates: dict[str, float],
) -> list[dict[str, float | str | None]]:
    """Build directional executable-edge bars against each pair's best sell market."""
    grouped: dict[str, list[CryptoQuoteSnapshot]] = {}
    for snapshot in snapshots:
        grouped.setdefault(snapshot.symbol, []).append(snapshot)

    rows: list[dict[str, float | str | None]] = []
    for symbol, quotes in grouped.items():
        quotes_with_known_fees = [
            quote for quote in quotes if fee_rates.get(quote.exchange_id) is not None
        ]
        best_sell_candidates = quotes_with_known_fees or quotes
        best_sell = max(
            best_sell_candidates,
            key=lambda quote: quote.bid * (1.0 - fee_rates.get(quote.exchange_id, 0.0)),
        )
        best_sell_fee = fee_rates.get(best_sell.exchange_id)
        for quote in sorted(quotes, key=lambda item: item.exchange_id):
            if quote.exchange_id == best_sell.exchange_id:
                gross = 0.0
                net = 0.0
                direction = "Best sell market"
            else:
                gross = best_sell.bid / quote.ask - 1.0
                direction = (
                    f"Buy {_exchange_label(quote.exchange_id)} → "
                    f"sell {_exchange_label(best_sell.exchange_id)}"
                )
                net = (
                    _net_cross_market_difference(
                        quote.ask,
                        best_sell.bid,
                        fee_rates[quote.exchange_id],
                        best_sell_fee,
                    )
                    if fee_rates.get(quote.exchange_id) is not None and best_sell_fee is not None
                    else None
                )
            rows.append(
                {
                    "symbol": symbol,
                    "exchange": _exchange_label(quote.exchange_id),
                    "direction": direction,
                    "gross": gross * 100.0,
                    "net": net * 100.0 if net is not None else None,
                }
            )
    return sorted(rows, key=lambda item: str(item["symbol"]))


def _show_quote_errors(errors: list[dict[str, str]]) -> None:
    if errors:
        with st.expander(f"{len(errors)} price lookup(s) could not be loaded"):
            st.dataframe(
                pd.DataFrame(errors), hide_index=True, use_container_width=True, height=180
            )


def _show_fee_errors(errors: list[dict[str, str]]) -> None:
    if errors:
        with st.expander(f"{len(errors)} market fee schedule(s) could not be loaded"):
            st.dataframe(
                pd.DataFrame(errors), hide_index=True, use_container_width=True, height=180
            )


def _show_current_prices(frame: pd.DataFrame) -> None:
    if frame.empty:
        st.info("No current prices have been loaded yet.")
        return

    st.subheader("Current prices")
    st.caption(
        "Bid is the highest current buy offer. Ask is the lowest current sell offer. "
        "Midpoint is halfway between them; it is not a guaranteed trading price."
    )
    metrics = st.columns(3)
    metrics[0].metric("Pairs loaded", f"{frame['Pair'].nunique():,}")
    metrics[1].metric("Markets loaded", f"{frame['Exchange ID'].nunique():,}")
    metrics[2].metric("Price rows", f"{len(frame):,}")

    display = frame[
        [
            "Exchange",
            "Pair",
            "Bid",
            "Ask",
            "Midpoint",
            "Spread %",
            "Bid size",
            "Ask size",
            "Observed (UTC)",
        ]
    ].copy()
    display["Spread %"] = display["Spread %"].map(lambda value: f"{value:.3%}")
    for column in ["Bid", "Ask", "Midpoint", "Bid size", "Ask size"]:
        display[column] = display[column].map(_money)
    st.dataframe(display, hide_index=True, use_container_width=True, height=360)

    lowest = (
        frame.sort_values("Midpoint")
        .groupby("Pair", as_index=False)
        .first()[["Pair", "Exchange", "Midpoint"]]
        .rename(columns={"Exchange": "Lowest midpoint market", "Midpoint": "Lowest midpoint"})
    )
    highest = (
        frame.sort_values("Midpoint", ascending=False)
        .groupby("Pair", as_index=False)
        .first()[["Pair", "Exchange", "Midpoint"]]
        .rename(columns={"Exchange": "Highest midpoint market", "Midpoint": "Highest midpoint"})
    )
    comparison = lowest.merge(highest, on="Pair")
    comparison["Lowest midpoint"] = comparison["Lowest midpoint"].map(_money)
    comparison["Highest midpoint"] = comparison["Highest midpoint"].map(_money)
    st.subheader("Lowest and highest observed midpoint")
    st.dataframe(
        comparison[
            [
                "Pair",
                "Lowest midpoint market",
                "Lowest midpoint",
                "Highest midpoint market",
                "Highest midpoint",
            ]
        ],
        hide_index=True,
        use_container_width=True,
        height=180,
    )


def _show_historical_prices(
    history: pd.DataFrame,
    chart_view: str,
    reference_exchange: str,
) -> None:
    if history.empty:
        st.info("No historical prices have been loaded yet.")
        return

    prices = history.pivot_table(
        index="timestamp", columns="exchange_id", values="close", aggfunc="last"
    ).sort_index()
    comparison_view = chart_view == "Percentage difference"
    if comparison_view and reference_exchange not in prices:
        st.warning(
            f"The reference market ({_exchange_label(reference_exchange)}) returned no data. "
            "Showing price levels instead."
        )
        comparison_view = False

    st.subheader("Historical price comparison" if comparison_view else "Historical price over time")
    if comparison_view:
        st.caption(
            f"Each line shows the percentage difference from {_exchange_label(reference_exchange)} "
            "at the same timestamp: (market close ÷ reference close − 1) × 100."
        )
    else:
        st.caption(
            "This uses exchange-reported OHLCV candles. It shows the closing price at each "
            "interval, not historical bid/ask quotes or guaranteed executable arbitrage."
        )
    chart = go.Figure()
    if comparison_view:
        reference = prices[reference_exchange]
        for exchange_id in prices.columns:
            if exchange_id == reference_exchange:
                continue
            percentage_difference = (prices[exchange_id].div(reference) - 1.0) * 100
            chart.add_trace(
                go.Scatter(
                    x=percentage_difference.index,
                    y=percentage_difference,
                    mode="lines",
                    name=f"{_exchange_label(exchange_id)} vs {_exchange_label(reference_exchange)}",
                )
            )
        chart.add_hline(y=0, line_dash="dot", line_color="gray")
    else:
        for exchange_id in prices.columns:
            chart.add_trace(
                go.Scatter(
                    x=prices.index,
                    y=prices[exchange_id],
                    mode="lines",
                    name=_exchange_label(exchange_id),
                )
            )
    chart.update_layout(
        height=480,
        margin=dict(l=10, r=10, t=30, b=10),
        yaxis_title="Difference from reference (%)" if comparison_view else "Closing price",
        hovermode="x unified",
    )
    st.plotly_chart(chart, use_container_width=True)

    metric_columns = st.columns(4)
    metric_columns[0].metric("Markets", f"{history['exchange_id'].nunique():,}")
    metric_columns[1].metric("Candles", f"{len(history):,}")
    metric_columns[2].metric("First candle", str(history["timestamp"].min()))
    metric_columns[3].metric("Last candle", str(history["timestamp"].max()))

    coverage = (
        history.groupby("exchange_id", as_index=False)
        .agg(
            Candles=("timestamp", "count"),
            **{
                "First candle": ("timestamp", "min"),
                "Last candle": ("timestamp", "max"),
            },
        )
        .assign(Market=lambda frame: frame["exchange_id"].map(_exchange_label))
    )
    st.subheader("Data coverage by market")
    st.caption(
        "A market with fewer candles or a shorter date span has less history available "
        "at that duration. This is data coverage, not trade execution."
    )
    st.dataframe(
        coverage[["Market", "Candles", "First candle", "Last candle"]],
        hide_index=True,
        use_container_width=True,
        height=180,
    )
    if coverage["Candles"].nunique() > 1 or coverage["First candle"].nunique() > 1:
        st.warning(
            "The selected markets did not return identical historical coverage. "
            "Compare the coverage table before drawing conclusions from the chart."
        )
    with st.expander("View historical price rows"):
        st.dataframe(history, hide_index=True, use_container_width=True, height=320)


def _load_historical_by_market(
    exchanges: list[str],
    symbol: str,
    start: date,
    end: date,
    timeframe: str,
) -> tuple[pd.DataFrame, list[dict[str, str]]]:
    """Load markets independently so one exchange outage does not hide other prices."""
    frames = []
    errors = []
    for exchange_id in exchanges:
        try:
            frames.append(
                fetch_crypto_ohlcv(
                    [exchange_id],
                    symbol,
                    start,
                    end + timedelta(days=1),
                    timeframe=timeframe,
                )
            )
        except Exception as exc:
            errors.append(
                {
                    "market": _exchange_label(exchange_id),
                    "exchange_id": exchange_id,
                    "error": str(exc),
                }
            )
    if not frames:
        return pd.DataFrame(), errors
    return pd.concat(frames, ignore_index=True), errors


def _render_current_prices() -> None:
    with st.sidebar:
        st.header("Current prices")
        st.caption("Public live prices from exchange WebSockets. No account or API key is needed.")
        selected = st.multiselect(
            "Markets",
            list(COMMON_EXCHANGES),
            default=DEFAULT_EXCHANGES,
            key="current_markets",
            format_func=_exchange_label,
        )
        additional = st.text_input(
            "Other markets (optional)",
            key="current_additional_markets",
            help="Enter CCXT exchange IDs separated by commas if a market is not listed above.",
        )
        exchanges = _selected_exchanges(selected, additional)
        available_symbols, discovery_errors = _available_crypto_symbols(tuple(exchanges))
        symbols = st.multiselect(
            "Coins",
            available_symbols,
            default=_default_available_symbols(available_symbols),
            key="current_symbols",
            help="These are active spot pairs available across all selected markets.",
        )
        st.button("Refresh tables", key="current_refresh_tables")
        connect = st.button("Connect to live prices", type="primary", use_container_width=True)

    if not exchanges:
        st.info("Choose at least one market to populate the coin selector.")
        return
    if not available_symbols:
        st.error("No common active spot pairs were found for the selected markets.")
        if discovery_errors:
            _show_quote_errors(discovery_errors)
        return
    if not symbols:
        st.info("Choose at least one coin.")
        return

    manager = _websocket_manager("crypto_current")
    if connect:
        try:
            manager.configure(exchanges, symbols)
            st.session_state.crypto_current_stream_key = (tuple(exchanges), tuple(symbols))
        except Exception as exc:
            st.error(f"The live price stream could not start: {exc}")

    def show_current_static() -> None:
        snapshots, errors = manager.snapshot()
        frame = _quote_frame(snapshots)
        if not frame.empty:
            _show_current_prices(frame)
        _show_quote_errors(errors)

    configured_key = st.session_state.get("crypto_current_stream_key")
    if configured_key and configured_key != (tuple(exchanges), tuple(symbols)):
        st.info("The selections changed. Click Connect to live prices to start the new stream.")
    elif configured_key == (tuple(exchanges), tuple(symbols)):
        _render_live_bar_chart(manager, "crypto_current", "current")
    else:
        if not configured_key:
            st.info("Choose coins, then connect to start the live stream.")
    if configured_key == (tuple(exchanges), tuple(symbols)):
        st.caption(
            "The chart updates directly in the browser. Tables update when you refresh them."
        )
    show_current_static()
    if discovery_errors:
        with st.expander(f"{len(discovery_errors)} market listing(s) could not be checked"):
            st.dataframe(
                pd.DataFrame(discovery_errors),
                hide_index=True,
                use_container_width=True,
                height=180,
            )


def _relative_comparison_frame(frame: pd.DataFrame, reference_exchange: str) -> pd.DataFrame:
    reference = frame[frame["Exchange ID"] == reference_exchange][["Pair", "Midpoint"]].rename(
        columns={"Midpoint": "Reference midpoint"}
    )
    relative = frame.merge(reference, on="Pair", how="inner")
    relative["Difference %"] = (
        relative["Midpoint"].div(relative["Reference midpoint"]) - 1.0
    ) * 100
    return relative[relative["Exchange ID"] != reference_exchange].copy()


def _effective_reference_exchange(frame: pd.DataFrame, reference_exchange: str) -> str:
    available_exchanges = frame["Exchange ID"].drop_duplicates().tolist()
    return (
        reference_exchange if reference_exchange in available_exchanges else available_exchanges[0]
    )


def _show_relative_values(
    frame: pd.DataFrame,
    reference_exchange: str,
    fee_rates: dict[str, float],
) -> None:
    if frame.empty:
        st.info("No relative prices have been loaded yet.")
        return

    effective_reference = _effective_reference_exchange(frame, reference_exchange)
    if effective_reference != reference_exchange:
        reference_exchange = effective_reference
        st.warning(
            "The selected reference market did not return data. "
            f"Using {_exchange_label(reference_exchange)} instead."
        )

    st.subheader("Relative market values")
    st.caption(
        f"The reference market is {_exchange_label(reference_exchange)}. "
        "Percentages compare midpoint prices at approximately the same time."
    )

    relative = _relative_comparison_frame(frame, reference_exchange)

    if relative.empty:
        st.info("No other selected market has a matching pair for comparison.")
    else:
        display = relative[
            ["Pair", "Exchange", "Midpoint", "Reference midpoint", "Difference %"]
        ].copy()
        display["Midpoint"] = display["Midpoint"].map(_money)
        display["Reference midpoint"] = display["Reference midpoint"].map(_money)
        display["Difference %"] = display["Difference %"].map(lambda value: f"{value:+.3f}%")
        st.dataframe(display, hide_index=True, use_container_width=True, height=280)

    trade_rows = []
    for pair, group in frame.groupby("Pair", sort=True):
        candidates = []
        for _, buy_row in group.iterrows():
            sell_rows = group[group["Exchange ID"] != buy_row["Exchange ID"]]
            for _, sell_row in sell_rows.iterrows():
                gross_difference = sell_row["Bid"] / buy_row["Ask"] - 1.0
                buy_fee = fee_rates.get(buy_row["Exchange ID"])
                sell_fee = fee_rates.get(sell_row["Exchange ID"])
                net_difference = (
                    _net_cross_market_difference(buy_row["Ask"], sell_row["Bid"], buy_fee, sell_fee)
                    if buy_fee is not None and sell_fee is not None
                    else None
                )
                score = net_difference if net_difference is not None else gross_difference
                candidates.append((score, gross_difference, net_difference, buy_row, sell_row))
        if not candidates:
            continue
        _, gross_difference, net_difference, lowest_ask, highest_bid = max(
            candidates, key=lambda item: item[0]
        )
        trade_rows.append(
            {
                "Pair": pair,
                "Buy market": lowest_ask["Exchange"],
                "Buy ask": lowest_ask["Ask"],
                "Buy fee %": fee_rates.get(lowest_ask["Exchange ID"]),
                "Sell market": highest_bid["Exchange"],
                "Sell bid": highest_bid["Bid"],
                "Sell fee %": fee_rates.get(highest_bid["Exchange ID"]),
                "Gross difference %": gross_difference,
                "After fees %": net_difference,
            }
        )
    trade_view = pd.DataFrame(trade_rows)
    if not trade_view.empty:
        trade_view["Buy ask"] = trade_view["Buy ask"].map(_money)
        trade_view["Sell bid"] = trade_view["Sell bid"].map(_money)
        for column in ["Buy fee %", "Sell fee %"]:
            trade_view[column] = trade_view[column].map(
                lambda value: "—" if pd.isna(value) else f"{value:.3%}"
            )
        trade_view["Gross difference %"] = trade_view["Gross difference %"].map(
            lambda value: f"{value:+.3f}%"
        )
        trade_view["After fees %"] = trade_view["After fees %"].map(
            lambda value: "—" if pd.isna(value) else f"{value:+.3f}%"
        )
        st.subheader("Best observed buy/sell gap")
        st.caption(
            "This chooses the best buy-ask/sell-bid pair across two different markets. "
            "Fees are each market's public default spot taker fee; account tiers, "
            "discounts, slippage, transfer delays, and execution risk are not included."
        )
        st.dataframe(trade_view, hide_index=True, use_container_width=True, height=220)


def _render_relative_values() -> None:
    with st.sidebar:
        st.header("Relative values")
        st.caption("Compare the same coins across live exchange WebSocket feeds.")
        selected = st.multiselect(
            "Markets",
            list(COMMON_EXCHANGES),
            default=DEFAULT_EXCHANGES,
            key="relative_markets",
            format_func=_exchange_label,
        )
        additional = st.text_input(
            "Other markets (optional)",
            key="relative_additional_markets",
            help="Enter CCXT exchange IDs separated by commas if a market is not listed above.",
        )
        exchanges = _selected_exchanges(selected, additional)
        available_symbols, discovery_errors = _available_crypto_symbols(tuple(exchanges))
        symbols = st.multiselect(
            "Coins",
            available_symbols,
            default=_default_available_symbols(available_symbols),
            key="relative_symbols",
            help="These are active spot pairs available across all selected markets.",
        )
        reference_exchange = (
            st.selectbox(
                "Reference market",
                exchanges,
                key="relative_reference_market",
                format_func=_exchange_label,
                help="All percentage differences are measured against this market.",
            )
            if exchanges
            else ""
        )
        st.button("Refresh tables", key="relative_refresh_tables")
        connect = st.button(
            "Connect to live values",
            type="primary",
            use_container_width=True,
            key="connect_relative",
        )

    if not exchanges:
        st.info("Choose at least one market to populate the coin selector.")
        return
    if not available_symbols:
        st.error("No common active spot pairs were found for the selected markets.")
        if discovery_errors:
            _show_quote_errors(discovery_errors)
        return
    if not symbols:
        st.info("Choose at least one coin.")
        return
    fee_rates, fee_errors = _crypto_trading_fees(tuple(exchanges))

    manager = _websocket_manager("crypto_relative")
    if connect:
        try:
            manager.configure(exchanges, symbols)
            st.session_state.crypto_relative_stream_key = (tuple(exchanges), tuple(symbols))
        except Exception as exc:
            st.error(f"The live relative-value stream could not start: {exc}")

    def show_relative_static() -> None:
        snapshots, errors = manager.snapshot()
        frame = _quote_frame(snapshots)
        if not frame.empty:
            _show_relative_values(frame, reference_exchange, fee_rates)
        _show_quote_errors(errors)
        _show_fee_errors(fee_errors)

    configured_key = st.session_state.get("crypto_relative_stream_key")
    if configured_key and configured_key != (tuple(exchanges), tuple(symbols)):
        st.info("The selections changed. Click Connect to live values to start the new stream.")
    elif configured_key == (tuple(exchanges), tuple(symbols)):
        _render_live_bar_chart(
            manager,
            "crypto_relative",
            "relative",
            reference_exchange,
        )
    else:
        if not configured_key:
            st.info("Choose coins, then connect to start the live stream.")
    if configured_key == (tuple(exchanges), tuple(symbols)):
        st.caption(
            "The chart updates directly in the browser. Tables update when you refresh them."
        )
    show_relative_static()
    if discovery_errors:
        with st.expander(f"{len(discovery_errors)} market listing(s) could not be checked"):
            st.dataframe(
                pd.DataFrame(discovery_errors),
                hide_index=True,
                use_container_width=True,
                height=180,
            )


def _render_all_relative_values() -> None:
    """Monitor every supported market and every pair common to reachable markets."""
    exchanges = list(COMMON_EXCHANGES)
    reference_exchange = "binance" if "binance" in exchanges else exchanges[0]
    with st.sidebar:
        st.header("Relative values")
        st.caption(
            "Monitoring all supported markets and all active spot pairs common to the "
            "markets that respond."
        )
        st.button("Refresh tables", key="all_relative_refresh_tables")

    available_symbols, discovery_errors = _available_crypto_symbols(tuple(exchanges))
    if not available_symbols:
        st.error("No common active spot pairs were found in the reachable markets.")
        if discovery_errors:
            _show_quote_errors(discovery_errors)
        return
    fee_rates, fee_errors = _crypto_trading_fees(tuple(exchanges))

    st.caption(
        f"Live coverage: {len(exchanges)} markets requested · "
        f"{len(available_symbols)} common coin pairs · "
        f"reference market: {_exchange_label(reference_exchange)}"
    )
    st.info(
        "How to read this chart: each coin uses the market with the best current sell price as its baseline. "
        "The direction is shown under each market. Green plus means a potential edge; "
        "red zero or minus means there is no apparent edge after crossing the spread and paying fees. "
        "Bars extend right for positive values and left for negative values from the center line. "
        "The first bar ignores fees. The second includes the public fees for both trade sides. "
        "This still does not include slippage, transfer costs, latency, or execution risk."
    )
    manager = _websocket_manager("crypto_all_relative")
    stream_key = (tuple(exchanges), tuple(available_symbols))
    if st.session_state.get("crypto_all_relative_stream_key") != stream_key:
        try:
            manager.configure(exchanges, available_symbols)
            st.session_state.crypto_all_relative_stream_key = stream_key
        except Exception as exc:
            st.error(f"The live relative-value stream could not start: {exc}")

    _render_live_bar_chart(
        manager,
        "crypto_all_relative",
        "relative",
        reference_exchange,
        fee_rates,
    )
    st.caption("The chart updates directly in the browser. Tables update when you refresh them.")

    snapshots, errors = manager.snapshot()
    frame = _quote_frame(snapshots)
    if not frame.empty:
        _show_relative_values(frame, reference_exchange, fee_rates)
    _show_quote_errors(errors)
    _show_fee_errors(fee_errors)
    if discovery_errors:
        with st.expander(f"{len(discovery_errors)} market listing(s) could not be checked"):
            st.dataframe(
                pd.DataFrame(discovery_errors),
                hide_index=True,
                use_container_width=True,
                height=180,
            )


def _render_historical_prices() -> None:
    with st.sidebar:
        st.header("Historical prices")
        st.caption("Choose any coin, markets, timeframe, and date range to draw its price history.")
        selected = st.multiselect(
            "Markets",
            list(COMMON_EXCHANGES),
            default=DEFAULT_EXCHANGES,
            key="historical_markets",
            format_func=_exchange_label,
        )
        additional = st.text_input(
            "Other markets (optional)",
            key="historical_additional_markets",
            help="Enter CCXT exchange IDs separated by commas if a market is not listed above.",
        )
        exchanges = _selected_exchanges(selected, additional)
        available_symbols, discovery_errors = _available_crypto_symbols(tuple(exchanges))
        symbol = (
            st.selectbox(
                "Coin",
                available_symbols,
                index=available_symbols.index("BTC/USDT") if "BTC/USDT" in available_symbols else 0,
                key="historical_symbol",
                format_func=lambda value: value,
                help="Only pairs available across all selected markets are shown.",
            )
            if available_symbols
            else ""
        )
        chart_view = st.selectbox(
            "Historical chart",
            ["Price levels", "Percentage difference"],
            help="Percentage difference compares each market with the reference market below.",
        )
        reference_exchange = (
            st.selectbox(
                "Reference market",
                exchanges,
                format_func=_exchange_label,
                help="The comparison chart treats this market as 0%.",
            )
            if exchanges
            else ""
        )
        end = st.date_input("End date", date.today())
        start = st.date_input("Start date", end - timedelta(days=30))
        timeframe = st.selectbox(
            "Candle duration",
            list(TIMEFRAME_LABELS),
            index=list(TIMEFRAME_LABELS).index("1d"),
            format_func=TIMEFRAME_LABELS.get,
            help=(
                "Each candle summarizes this much time. Exchanges do not all support "
                "every duration, and shorter durations usually have less history available."
            ),
        )
        load = st.button("Load historical prices", type="primary", use_container_width=True)

    if load:
        if not exchanges:
            st.error("Choose at least one market.")
        elif not available_symbols:
            st.error("No common active spot pairs were found for the selected markets.")
        elif not symbol:
            st.error("Choose a coin for the historical chart.")
        elif end <= start:
            st.error("End date must be after start date.")
        else:
            try:
                with st.spinner("Loading historical exchange candles..."):
                    history, errors = _load_historical_by_market(
                        exchanges,
                        symbol,
                        start,
                        end,
                        timeframe,
                    )
                st.session_state.crypto_historical_prices = history
                st.session_state.crypto_historical_errors = errors
            except Exception as exc:
                st.error(f"Historical prices could not be loaded: {exc}")

    history = st.session_state.get("crypto_historical_prices", pd.DataFrame())
    errors = st.session_state.get("crypto_historical_errors", [])
    _show_historical_prices(history, chart_view, reference_exchange)
    if errors:
        with st.expander(f"{len(errors)} market(s) could not be loaded"):
            st.dataframe(
                pd.DataFrame(errors), hide_index=True, use_container_width=True, height=180
            )
    if discovery_errors:
        with st.expander(f"{len(discovery_errors)} market listing(s) could not be checked"):
            st.dataframe(
                pd.DataFrame(discovery_errors),
                hide_index=True,
                use_container_width=True,
                height=180,
            )


def render_dashboard() -> None:
    st.set_page_config(page_title="Crypto Market Explorer", page_icon="₿", layout="wide")
    st.title("Crypto Market Explorer")
    st.caption(
        "Explore live relative values and historical public crypto prices across exchanges. "
        "This dashboard only reads market data; it does not trade."
    )

    with st.sidebar:
        view = st.radio(
            "What do you want to see?",
            ["Relative values", "Historical prices"],
        )
        st.caption("AscendEX is not listed because its operations ceased in July 2026.")

    if view == "Relative values":
        _stop_inactive_streams("crypto_all_relative")
        _render_all_relative_values()
    else:
        _stop_inactive_streams("")
        _render_historical_prices()
