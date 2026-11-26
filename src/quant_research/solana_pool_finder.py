"""Discover supported Solana DEX pools from program account notifications."""

from __future__ import annotations

import asyncio
import logging
import os
from threading import Lock

import pandas as pd

from .dex_market_data import (
    ONCHAIN_POOL_FEE_SOURCES,
    SOLANA_DEX_PROGRAMS,
    SOLANA_RPC_WEBSOCKET,
    DexMarketSnapshot,
    DexMonitorStats,
    SolanaDexCatalog,
    SolanaProgramWatcher,
    _decode_onchain_pool,
)

logger = logging.getLogger(__name__)


class SolanaPoolFinder:
    """Write newly decoded pool identities to the shared catalog."""

    def __init__(self) -> None:
        self.catalog = SolanaDexCatalog()
        markets, _observations, _checkpoints = self.catalog.load()
        self.known_pools = {market.pool_address for market in markets}
        self._lock = Lock()
        self._pending_activity: dict[str, tuple[int, int]] = {}
        self.stats = DexMonitorStats()
        self.watcher = SolanaProgramWatcher(
            os.getenv("SOLANA_WS_URL", SOLANA_RPC_WEBSOCKET),
            stats_interval_seconds=float(os.getenv("SOLANA_FINDER_LOG_INTERVAL_SECONDS", "60")),
            stats=self.stats,
        )

    def note_pool_notification(self, pool_address: str, received_at_ms: int) -> None:
        with self._lock:
            count, last_update_ms = self._pending_activity.get(pool_address, (0, 0))
            self._pending_activity[pool_address] = (
                count + 1,
                max(last_update_ms, received_at_ms),
            )

    async def _flush_activity(self) -> None:
        with self._lock:
            pending = self._pending_activity
            self._pending_activity = {}
        if not pending:
            return
        try:
            await asyncio.to_thread(self.catalog.record_pool_activity, pending)
        except Exception:
            logger.exception("Could not persist pool activity counts")
            with self._lock:
                for address, (count, last_update_ms) in pending.items():
                    old_count, old_last_update_ms = self._pending_activity.get(address, (0, 0))
                    self._pending_activity[address] = (
                        old_count + count,
                        max(old_last_update_ms, last_update_ms),
                    )

    async def _flush_activity_loop(self, stop_event: asyncio.Event) -> None:
        last_summary = 0.0
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                await self._flush_activity()
                now = asyncio.get_running_loop().time()
                if now - last_summary >= 300.0:
                    scores = await asyncio.to_thread(
                        self.catalog.load_pool_activity_scores, window_hours=24
                    )
                    busiest = sorted(scores.items(), key=lambda item: (-item[1], item[0]))[:5]
                    logger.info(
                        "24h pool activity: %d pools with program-account updates; busiest=%s",
                        len(scores),
                        ", ".join(f"{address[:8]}…:{count}" for address, count in busiest)
                        or "none",
                    )
                    last_summary = now
        await self._flush_activity()

    async def handle_update(
        self,
        dex_id: str,
        pool_address: str,
        slot: int,
        data: bytes,
        received_at_ms: int,
    ) -> None:
        with self._lock:
            if pool_address in self.known_pools:
                return
        state = _decode_onchain_pool(dex_id, data)
        if state is None or not state.mint_a or not state.mint_b:
            return
        observed_at = pd.Timestamp.now(tz="UTC")
        fee_bps = (
            state.curve_fee_rate / 100.0
            if dex_id == "raydium-launchlab" and state.curve_fee_rate is not None
            else state.pool_fee_bps
        )
        market = DexMarketSnapshot(
            market_id=f"solana:{dex_id}:{pool_address}",
            chain_id="solana",
            dex_id=dex_id,
            pool_address=pool_address,
            base_mint=state.mint_a,
            quote_mint=state.mint_b,
            base_symbol=state.mint_a[:8],
            quote_symbol=state.mint_b[:8],
            price_usd=None,
            price_native=None,
            quote_price_usd=None,
            liquidity_usd=None,
            volume_24h_usd=None,
            buys_24h=0,
            sells_24h=0,
            pool_fee_bps=fee_bps,
            pair_created_at=None,
            observed_at=observed_at,
            source="solana-program-finder",
            onchain_last_update_at=observed_at,
            pool_fee_source=(
                state.pool_fee_source or ONCHAIN_POOL_FEE_SOURCES.get(dex_id)
                if fee_bps is not None
                else None
            ),
        )
        with self._lock:
            if pool_address in self.known_pools:
                return
            self.catalog.save_market(market)
            self.known_pools.add(pool_address)

    async def run(self) -> None:
        stop_event = asyncio.Event()
        activity_flush_task: asyncio.Task[None] | None = None
        try:
            logger.info(
                "Starting pool finder for %d DEX programs; known pools=%d; catalog=%s",
                len(SOLANA_DEX_PROGRAMS),
                len(self.known_pools),
                self.catalog.path,
            )
            activity_flush_task = asyncio.create_task(self._flush_activity_loop(stop_event))
            await self.watcher.run(
                SOLANA_DEX_PROGRAMS,
                self.handle_update,
                stop_event,
                on_pool_notification=self.note_pool_notification,
            )
        finally:
            stop_event.set()
            if activity_flush_task is not None:
                await activity_flush_task
            self.catalog.close()


def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(SolanaPoolFinder().run())
    except KeyboardInterrupt:
        logger.info("Pool finder stopped")


if __name__ == "__main__":
    main()
