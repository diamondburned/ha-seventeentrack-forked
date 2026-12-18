"""Optional 17TRACK Tracking API v2.4 enrichment (ETAs, carrier names, sync)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any

import aiohttp
from pyseventeentrack.package import Package
import yaml

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from .const import LOGGER, VALUE_DELIVERED

API_V24_BASE = "https://api.17track.net/track/v2.4"
SECRET_KEY_NAME = "seventeentrack_key"
ERR_NOT_REGISTERED = -18019902
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=15)
BATCH_SIZE = 40
SYNC_MIN_INTERVAL_S = 60.0


@dataclass
class V24TrackMeta:
    """Normalized subset of 17TRACK v2.4 gettrackinfo metadata."""

    tracking_number: str
    carrier_code: int | None = None
    carrier_name: str | None = None
    service_type: str | None = None
    estimated_delivery_from: str | None = None
    estimated_delivery_to: str | None = None
    estimated_delivery_source: str | None = None
    latest_event_description: str | None = None
    latest_event_location: str | None = None
    latest_event_time: str | None = None
    status: str | None = None
    sub_status: str | None = None


def _load_secret_key(config_dir: str) -> str | None:
    """Read seventeentrack_key from HA's secrets.yaml if present."""
    secrets_path = Path(config_dir) / "secrets.yaml"
    if not secrets_path.is_file():
        return None
    try:
        data = yaml.safe_load(secrets_path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        LOGGER.warning("Could not read secrets.yaml for 17TRACK v2.4 key: %s", err)
        return None
    if not isinstance(data, dict):
        return None
    raw = data.get(SECRET_KEY_NAME)
    if isinstance(raw, str) and raw.strip():
        return raw.strip()
    return None


def _parse_accepted_item(item: dict[str, Any]) -> V24TrackMeta | None:
    """Extract V24TrackMeta from a single v2.4 gettrackinfo accepted record."""
    number = item.get("number")
    if not isinstance(number, str) or not number:
        return None

    track_info = item.get("track_info") or {}
    if not isinstance(track_info, dict):
        track_info = {}

    time_metrics = track_info.get("time_metrics") or {}
    edd = time_metrics.get("estimated_delivery_date") or {}
    if not isinstance(edd, dict):
        edd = {}

    latest_status = track_info.get("latest_status") or {}
    latest_event = track_info.get("latest_event") or {}
    desc_trans = latest_event.get("description_translation") or {}
    misc_info = track_info.get("misc_info") or {}

    carrier_name: str | None = None
    provider_service_type: str | None = None
    tracking = track_info.get("tracking") or {}
    providers = tracking.get("providers") or []
    if isinstance(providers, list) and providers:
        first_prov = (providers[0] or {}).get("provider") or {}
        if isinstance(first_prov, dict):
            carrier_name = first_prov.get("name") or first_prov.get("alias") or None
            provider_service_type = first_prov.get("service_type") or None

    return V24TrackMeta(
        tracking_number=number,
        carrier_code=item.get("carrier") if isinstance(item.get("carrier"), int) else None,
        carrier_name=carrier_name,
        service_type=misc_info.get("service_type") or provider_service_type or None,
        estimated_delivery_from=edd.get("from") or None,
        estimated_delivery_to=edd.get("to") or None,
        estimated_delivery_source=edd.get("source") or None,
        latest_event_description=(
            desc_trans.get("description") or latest_event.get("description") or None
        ),
        latest_event_location=latest_event.get("location") or None,
        latest_event_time=latest_event.get("time_iso") or latest_event.get("time_utc") or None,
        status=latest_status.get("status") or None,
        sub_status=latest_status.get("sub_status") or None,
    )


def _pick_best_meta(
    candidates: list[V24TrackMeta], preferred_carrier: int | None
) -> V24TrackMeta:
    """Pick the best v2.4 record when multiple carriers exist for one tracking number."""
    if preferred_carrier:
        for meta in candidates:
            if meta.carrier_code == preferred_carrier:
                return meta
    for meta in candidates:
        if meta.estimated_delivery_from or meta.estimated_delivery_to:
            return meta
    return candidates[0]


class SeventeenTrackV24Client:
    """Lightweight 17TRACK Tracking API v2.4 client for ETA & carrier enrichment."""

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass
        self._api_key: str | None = None
        self._key_loaded = False
        self.cache: dict[str, V24TrackMeta] = {}
        self._register_attempted: set[str] = set()
        self._carrier_change_attempted: set[tuple[str, int]] = set()
        self._last_sync_monotonic: float = 0.0
        self._lock = asyncio.Lock()

    async def _ensure_key(self) -> str | None:
        if not self._key_loaded:
            self._api_key = await self._hass.async_add_executor_job(
                _load_secret_key, self._hass.config.config_dir
            )
            self._key_loaded = True
            if self._api_key:
                LOGGER.info(
                    "17TRACK v2.4 API enrichment enabled via secrets.yaml (%s)",
                    SECRET_KEY_NAME,
                )
            else:
                LOGGER.debug(
                    "17TRACK v2.4 API enrichment disabled (%s not found in secrets.yaml)",
                    SECRET_KEY_NAME,
                )
        return self._api_key

    async def _post(self, path: str, payload: Any) -> dict[str, Any] | None:
        api_key = await self._ensure_key()
        if not api_key:
            return None
        session = async_get_clientsession(self._hass)
        url = f"{API_V24_BASE}/{path}"
        headers = {
            "Content-Type": "application/json",
            "17token": api_key,
        }
        try:
            async with session.post(
                url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT
            ) as resp:
                if resp.status != 200:
                    LOGGER.warning(
                        "17TRACK v2.4 %s returned HTTP %s", path, resp.status
                    )
                    return None
                data = await resp.json(content_type=None)
        except (aiohttp.ClientError, TimeoutError, ValueError) as err:
            LOGGER.warning("17TRACK v2.4 %s request failed: %s", path, err)
            return None

        if not isinstance(data, dict):
            return None
        if data.get("code") != 0:
            LOGGER.warning(
                "17TRACK v2.4 %s returned API code %s", path, data.get("code")
            )
            return None
        return data

    async def async_sync_packages(
        self, packages: list[Package], *, force: bool = False
    ) -> dict[str, V24TrackMeta]:
        """Fetch v2.4 details (0 quota) and auto-register active packages once if needed."""
        if not packages:
            return self.cache
        if not await self._ensure_key():
            return self.cache

        async with self._lock:
            now = time.monotonic()
            if not force and (now - self._last_sync_monotonic) < SYNC_MIN_INTERVAL_S:
                # Still fetch if any package isn't in cache yet
                missing = [p for p in packages if p.tracking_number not in self.cache]
                if not missing:
                    return self.cache

            by_number: dict[str, Package] = {p.tracking_number: p for p in packages}
            to_register: list[dict[str, Any]] = []
            to_change_carrier: list[dict[str, Any]] = []

            numbers = list(by_number.keys())
            for i in range(0, len(numbers), BATCH_SIZE):
                batch = numbers[i : i + BATCH_SIZE]
                resp = await self._post(
                    "gettrackinfo", [{"number": num} for num in batch]
                )
                if not resp:
                    continue
                data = resp.get("data") or {}

                grouped: dict[str, list[V24TrackMeta]] = {}
                for raw in data.get("accepted") or []:
                    if not isinstance(raw, dict):
                        continue
                    meta = _parse_accepted_item(raw)
                    if meta:
                        grouped.setdefault(meta.tracking_number, []).append(meta)

                for num, candidates in grouped.items():
                    pkg = by_number.get(num)
                    preferred = (
                        pkg.first_carrier
                        if pkg and pkg.first_carrier and pkg.first_carrier > 0
                        else None
                    )
                    best = _pick_best_meta(candidates, preferred)
                    self.cache[num] = best

                    if (
                        preferred
                        and best.carrier_code
                        and best.carrier_code != preferred
                        and (num, preferred) not in self._carrier_change_attempted
                    ):
                        self._carrier_change_attempted.add((num, preferred))
                        to_change_carrier.append(
                            {
                                "number": num,
                                "carrier_old": best.carrier_code,
                                "carrier_new": preferred,
                            }
                        )

                for rej in data.get("rejected") or []:
                    if not isinstance(rej, dict):
                        continue
                    num = rej.get("number")
                    err_code = (rej.get("error") or {}).get("code")
                    if not isinstance(num, str) or err_code != ERR_NOT_REGISTERED:
                        continue
                    pkg = by_number.get(num)
                    if not pkg or num in self._register_attempted:
                        continue
                    # Quota guard: skip delivered packages and unidentified Not Found packages
                    if pkg.status == VALUE_DELIVERED:
                        continue
                    has_carrier = bool(pkg.first_carrier and pkg.first_carrier > 0)
                    if not has_carrier and pkg.status == "Not Found":
                        continue

                    self._register_attempted.add(num)
                    entry: dict[str, Any] = {"number": num}
                    if has_carrier:
                        entry["carrier"] = pkg.first_carrier
                    if pkg.friendly_name:
                        entry["tag"] = str(pkg.friendly_name)[:64]
                    to_register.append(entry)

            mutated_numbers: list[str] = []

            for i in range(0, len(to_register), BATCH_SIZE):
                reg_resp = await self._post("register", to_register[i : i + BATCH_SIZE])
                if reg_resp:
                    accepted = (reg_resp.get("data") or {}).get("accepted") or []
                    rejected = (reg_resp.get("data") or {}).get("rejected") or []
                    LOGGER.info(
                        "17TRACK v2.4 register: %d accepted, %d rejected",
                        len(accepted),
                        len(rejected),
                    )
                    mutated_numbers.extend(
                        a["number"]
                        for a in accepted
                        if isinstance(a, dict) and isinstance(a.get("number"), str)
                    )

            for i in range(0, len(to_change_carrier), BATCH_SIZE):
                chg_resp = await self._post(
                    "changecarrier", to_change_carrier[i : i + BATCH_SIZE]
                )
                if chg_resp:
                    accepted = (chg_resp.get("data") or {}).get("accepted") or []
                    mutated_numbers.extend(
                        a["number"]
                        for a in accepted
                        if isinstance(a, dict) and isinstance(a.get("number"), str)
                    )

            if mutated_numbers:
                await asyncio.sleep(3)
                for i in range(0, len(mutated_numbers), BATCH_SIZE):
                    batch = mutated_numbers[i : i + BATCH_SIZE]
                    resp2 = await self._post(
                        "gettrackinfo", [{"number": num} for num in batch]
                    )
                    if not resp2:
                        continue
                    grouped2: dict[str, list[V24TrackMeta]] = {}
                    for raw in (resp2.get("data") or {}).get("accepted") or []:
                        if isinstance(raw, dict):
                            meta = _parse_accepted_item(raw)
                            if meta:
                                grouped2.setdefault(meta.tracking_number, []).append(meta)
                    for num, candidates in grouped2.items():
                        pkg = by_number.get(num)
                        preferred = (
                            pkg.first_carrier
                            if pkg and pkg.first_carrier and pkg.first_carrier > 0
                            else None
                        )
                        self.cache[num] = _pick_best_meta(candidates, preferred)

            self._last_sync_monotonic = time.monotonic()
            return self.cache

    async def async_register_package(
        self,
        tracking_number: str,
        first_carrier: int | None = None,
        friendly_name: str | None = None,
    ) -> None:
        """Explicitly register a newly added package in v2.4."""
        if not await self._ensure_key():
            return
        self._register_attempted.add(tracking_number)
        entry: dict[str, Any] = {"number": tracking_number}
        if first_carrier and first_carrier > 0:
            entry["carrier"] = first_carrier
        if friendly_name:
            entry["tag"] = str(friendly_name)[:64]
        await self._post("register", [entry])
        self._last_sync_monotonic = 0.0

    async def async_update_carrier(
        self, tracking_number: str, first_carrier: int
    ) -> None:
        """Update carrier on v2.4 (or register if not yet registered)."""
        if not await self._ensure_key():
            return
        info = await self._post("gettrackinfo", [{"number": tracking_number}])
        if not info:
            return
        data = info.get("data") or {}
        accepted = data.get("accepted") or []
        if accepted:
            existing = accepted[0]
            old_carrier = existing.get("carrier")
            if old_carrier and old_carrier != first_carrier:
                await self._post(
                    "changecarrier",
                    [
                        {
                            "number": tracking_number,
                            "carrier_old": old_carrier,
                            "carrier_new": first_carrier,
                        }
                    ],
                )
        else:
            self._register_attempted.add(tracking_number)
            await self._post(
                "register",
                [{"number": tracking_number, "carrier": first_carrier}],
            )
        self._last_sync_monotonic = 0.0
