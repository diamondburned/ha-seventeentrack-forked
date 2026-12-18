"""Conservative, persistent 17TRACK Tracking API v2.4 enrichment (ETAs & carrier names)."""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
from pathlib import Path
import time
from typing import Any

import aiohttp
from pyseventeentrack.package import Package
import yaml

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.storage import Store

from .const import LOGGER, VALUE_DELIVERED

API_V24_BASE = "https://api.17track.net/track/v2.4"
SECRET_KEY_NAME = "seventeentrack_key"
ERR_NOT_REGISTERED = -18019902
ERR_ALREADY_REGISTERED = -18019901
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=15)
BATCH_SIZE = 40

STORAGE_VERSION = 1
STORAGE_KEY = "seventeentrack_v24_cache"

# Conservative polling budgets (per package)
FIRST_FOLLOWUP_COOLDOWN_S = 60.0       # 1 follow-up if initial 5s post-register fetch had no ETA
NO_ETA_COOLDOWN_S = 6 * 3600.0         # 6h between retries when carrier hasn't posted an ETA
SCAN_CHANGE_COOLDOWN_S = 3 * 3600.0    # >=3h between re-checks even when buyer scan changes
MAX_NO_ETA_CHECKS = 3                  # max no-ETA checks before waiting for a buyer scan change
MAX_LIFETIME_CHECKS = 12               # hard cap on gettrackinfo checks per tracking number
POST_REGISTER_DELAY_S = 5.0            # single short pause after /register to catch fast carrier ETAs


@dataclass
class V24TrackMeta:
    """Normalized subset of 17TRACK v2.4 gettrackinfo metadata + quota/rate-limit state."""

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
    # Persisted conservative-polling bookkeeping
    registered: bool = False
    register_attempted: bool = False
    carrier_changed_to: int | None = None
    last_pkg_sig: str = ""
    last_checked_ts: float = 0.0
    no_eta_checks: int = 0
    total_checks: int = 0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> V24TrackMeta | None:
        num = raw.get("tracking_number")
        if not isinstance(num, str) or not num:
            return None
        known = {k: v for k, v in raw.items() if k in cls.__dataclass_fields__}
        return cls(**known)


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


def _pkg_signature(pkg: Package) -> str:
    """Stable fingerprint of the package's buyer.17track.net state."""
    ts = pkg.timestamp.isoformat() if pkg.timestamp else ""
    return f"{pkg.first_carrier or 0}|{pkg.status or ''}|{ts}|{pkg.info_text or ''}|{pkg.location or ''}"


def _is_eligible_for_v24(pkg: Package) -> bool:
    """Only spend v2.4 calls on active packages that have a carrier or non-Not-Found status."""
    if pkg.status == VALUE_DELIVERED:
        return False
    has_carrier = bool(pkg.first_carrier and pkg.first_carrier > 0)
    return has_carrier or pkg.status != "Not Found"


def _parse_accepted_item(item: dict[str, Any]) -> V24TrackMeta | None:
    """Extract V24TrackMeta fields from a single v2.4 gettrackinfo accepted record."""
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
        registered=True,
        register_attempted=True,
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


def _merge_parsed(
    existing: V24TrackMeta | None,
    parsed: V24TrackMeta,
    pkg_sig: str,
    now_ts: float,
) -> V24TrackMeta:
    """Merge freshly fetched v2.4 fields into existing bookkeeping."""
    has_eta = bool(parsed.estimated_delivery_from or parsed.estimated_delivery_to)
    parsed.registered = True
    parsed.register_attempted = True
    parsed.carrier_changed_to = existing.carrier_changed_to if existing else None
    parsed.last_pkg_sig = pkg_sig
    parsed.last_checked_ts = now_ts
    parsed.total_checks = (existing.total_checks if existing else 0) + 1
    parsed.no_eta_checks = 0 if has_eta else ((existing.no_eta_checks if existing else 0) + 1)
    # Preserve previously known ETA if a transient response omits it
    if existing and not has_eta and (existing.estimated_delivery_from or existing.estimated_delivery_to):
        parsed.estimated_delivery_from = existing.estimated_delivery_from
        parsed.estimated_delivery_to = existing.estimated_delivery_to
        parsed.estimated_delivery_source = existing.estimated_delivery_source
    return parsed


class SeventeenTrackV24Client:
    """Conservative 17TRACK Tracking API v2.4 client with persistent cache & strict call budgets."""

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass
        self._api_key: str | None = None
        self._key_loaded = False
        self._store: Store[dict[str, Any]] = Store(hass, STORAGE_VERSION, STORAGE_KEY)
        self._store_loaded = False
        self.cache: dict[str, V24TrackMeta] = {}
        self._lock = asyncio.Lock()

    async def _ensure_ready(self) -> str | None:
        if not self._store_loaded:
            stored = await self._store.async_load()
            if isinstance(stored, dict):
                raw_items = stored.get("packages")
                if isinstance(raw_items, dict):
                    for num, raw in raw_items.items():
                        if isinstance(raw, dict):
                            meta = V24TrackMeta.from_dict(raw)
                            if meta:
                                self.cache[num] = meta
            self._store_loaded = True

        if not self._key_loaded:
            self._api_key = await self._hass.async_add_executor_job(
                _load_secret_key, self._hass.config.config_dir
            )
            self._key_loaded = True
            if self._api_key:
                LOGGER.info(
                    "17TRACK v2.4 conservative enrichment enabled via secrets.yaml (%s)",
                    SECRET_KEY_NAME,
                )
            else:
                LOGGER.debug(
                    "17TRACK v2.4 enrichment disabled (%s not found in secrets.yaml)",
                    SECRET_KEY_NAME,
                )
        return self._api_key

    async def _async_save(self) -> None:
        """Persist cache to HA storage (trimmed to 200 most recently checked entries)."""
        items = self.cache
        if len(items) > 200:
            sorted_keys = sorted(
                items.keys(),
                key=lambda k: items[k].last_checked_ts,
                reverse=True,
            )[:200]
            items = {k: items[k] for k in sorted_keys}
            self.cache = items
        await self._store.async_save(
            {"packages": {k: asdict(v) for k, v in items.items()}}
        )

    async def _post(self, path: str, payload: Any) -> dict[str, Any] | None:
        api_key = await self._ensure_ready()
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

    def _should_query(self, pkg: Package, now_ts: float) -> bool:
        """Decide conservatively whether a package needs a v2.4 gettrackinfo call."""
        if not _is_eligible_for_v24(pkg):
            return False

        rec = self.cache.get(pkg.tracking_number)
        if rec is None:
            return True

        # If we tried registering and it failed/rejected permanently, don't keep polling
        if rec.register_attempted and not rec.registered:
            return False

        # Explicit carrier change requested on buyer.17track.net
        preferred = pkg.first_carrier if pkg.first_carrier and pkg.first_carrier > 0 else None
        if (
            preferred
            and rec.carrier_code
            and rec.carrier_code != preferred
            and rec.carrier_changed_to != preferred
        ):
            return True

        # Hard lifetime cap per tracking number
        if rec.total_checks >= MAX_LIFETIME_CHECKS:
            return False

        elapsed = max(0.0, now_ts - rec.last_checked_ts)
        has_eta = bool(rec.estimated_delivery_from or rec.estimated_delivery_to)
        pkg_sig = _pkg_signature(pkg)

        # Freshly registered package without an ETA yet: 1 quick follow-up, then 6h backoff, capped at 3
        if not has_eta and rec.no_eta_checks < MAX_NO_ETA_CHECKS:
            cooldown = FIRST_FOLLOWUP_COOLDOWN_S if rec.no_eta_checks <= 1 else NO_ETA_COOLDOWN_S
            if elapsed >= cooldown:
                return True

        # Event-driven re-check: only when buyer.17track.net reports a new scan/status AND >=3h elapsed
        if pkg_sig != rec.last_pkg_sig and elapsed >= SCAN_CHANGE_COOLDOWN_S:
            return True

        return False

    async def async_sync_packages(self, packages: list[Package]) -> dict[str, V24TrackMeta]:
        """Conservatively enrich only packages that genuinely need a v2.4 check."""
        if not packages:
            return self.cache
        if not await self._ensure_ready():
            return self.cache

        async with self._lock:
            now_ts = time.time()
            due = [p for p in packages if self._should_query(p, now_ts)]
            if not due:
                return self.cache

            by_number: dict[str, Package] = {p.tracking_number: p for p in due}
            to_register: list[dict[str, Any]] = []
            to_change_carrier: list[dict[str, Any]] = []
            dirty = False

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
                    if isinstance(raw, dict):
                        meta = _parse_accepted_item(raw)
                        if meta:
                            grouped.setdefault(meta.tracking_number, []).append(meta)

                for num, candidates in grouped.items():
                    pkg = by_number[num]
                    preferred = (
                        pkg.first_carrier
                        if pkg.first_carrier and pkg.first_carrier > 0
                        else None
                    )
                    best = _pick_best_meta(candidates, preferred)
                    merged = _merge_parsed(
                        self.cache.get(num), best, _pkg_signature(pkg), now_ts
                    )
                    self.cache[num] = merged
                    dirty = True

                    if (
                        preferred
                        and merged.carrier_code
                        and merged.carrier_code != preferred
                        and merged.carrier_changed_to != preferred
                    ):
                        merged.carrier_changed_to = preferred
                        to_change_carrier.append(
                            {
                                "number": num,
                                "carrier_old": merged.carrier_code,
                                "carrier_new": preferred,
                            }
                        )

                for rej in data.get("rejected") or []:
                    if not isinstance(rej, dict):
                        continue
                    num = rej.get("number")
                    err_code = (rej.get("error") or {}).get("code")
                    if not isinstance(num, str) or num not in by_number:
                        continue
                    pkg = by_number[num]
                    existing = self.cache.get(num)
                    if err_code != ERR_NOT_REGISTERED:
                        continue
                    if existing and existing.register_attempted:
                        continue

                    # Mark register_attempted BEFORE calling /register so we never loop
                    stub = existing or V24TrackMeta(tracking_number=num)
                    stub.register_attempted = True
                    stub.last_pkg_sig = _pkg_signature(pkg)
                    stub.last_checked_ts = now_ts
                    self.cache[num] = stub
                    dirty = True

                    entry: dict[str, Any] = {"number": num}
                    if pkg.first_carrier and pkg.first_carrier > 0:
                        entry["carrier"] = pkg.first_carrier
                    if pkg.friendly_name:
                        entry["tag"] = str(pkg.friendly_name)[:64]
                    to_register.append(entry)

            mutated_numbers: list[str] = []

            for i in range(0, len(to_register), BATCH_SIZE):
                reg_resp = await self._post("register", to_register[i : i + BATCH_SIZE])
                if not reg_resp:
                    continue
                data = reg_resp.get("data") or {}
                for acc in data.get("accepted") or []:
                    if isinstance(acc, dict) and isinstance(acc.get("number"), str):
                        num = acc["number"]
                        rec = self.cache.setdefault(num, V24TrackMeta(tracking_number=num))
                        rec.registered = True
                        rec.register_attempted = True
                        if isinstance(acc.get("carrier"), int):
                            rec.carrier_code = acc["carrier"]
                        mutated_numbers.append(num)
                        dirty = True
                for rej in data.get("rejected") or []:
                    if isinstance(rej, dict) and isinstance(rej.get("number"), str):
                        num = rej["number"]
                        err_code = (rej.get("error") or {}).get("code")
                        if err_code == ERR_ALREADY_REGISTERED:
                            rec = self.cache.setdefault(num, V24TrackMeta(tracking_number=num))
                            rec.registered = True
                            rec.register_attempted = True
                            mutated_numbers.append(num)
                            dirty = True
                LOGGER.info(
                    "17TRACK v2.4 register: %d accepted, %d rejected",
                    len(data.get("accepted") or []),
                    len(data.get("rejected") or []),
                )

            for i in range(0, len(to_change_carrier), BATCH_SIZE):
                chg_resp = await self._post(
                    "changecarrier", to_change_carrier[i : i + BATCH_SIZE]
                )
                if not chg_resp:
                    continue
                for acc in (chg_resp.get("data") or {}).get("accepted") or []:
                    if isinstance(acc, dict) and isinstance(acc.get("number"), str):
                        mutated_numbers.append(acc["number"])

            if mutated_numbers:
                await asyncio.sleep(POST_REGISTER_DELAY_S)
                now_ts2 = time.time()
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
                        best = _pick_best_meta(candidates, preferred)
                        self.cache[num] = _merge_parsed(
                            self.cache.get(num),
                            best,
                            _pkg_signature(pkg) if pkg else "",
                            now_ts2,
                        )
                        dirty = True

            if dirty:
                await self._async_save()

            return self.cache

    async def async_register_package(
        self,
        tracking_number: str,
        first_carrier: int | None = None,
        friendly_name: str | None = None,
    ) -> None:
        """Register a newly added package once in v2.4 (never duplicates)."""
        if not await self._ensure_ready():
            return
        async with self._lock:
            existing = self.cache.get(tracking_number)
            if existing and existing.register_attempted:
                return
            rec = existing or V24TrackMeta(tracking_number=tracking_number)
            rec.register_attempted = True
            self.cache[tracking_number] = rec

            entry: dict[str, Any] = {"number": tracking_number}
            if first_carrier and first_carrier > 0:
                entry["carrier"] = first_carrier
            if friendly_name:
                entry["tag"] = str(friendly_name)[:64]

            resp = await self._post("register", [entry])
            if resp:
                data = resp.get("data") or {}
                accepted = data.get("accepted") or []
                rejected = data.get("rejected") or []
                already = any(
                    isinstance(r, dict)
                    and (r.get("error") or {}).get("code") == ERR_ALREADY_REGISTERED
                    for r in rejected
                )
                if accepted or already:
                    rec.registered = True
                    rec.last_checked_ts = 0.0
                    rec.no_eta_checks = 0
                if accepted:
                    await self._async_save()
                    await asyncio.sleep(POST_REGISTER_DELAY_S)
                    return
            await self._async_save()

    async def async_update_carrier(
        self, tracking_number: str, first_carrier: int
    ) -> None:
        """Update carrier on v2.4 (or register once if not yet registered)."""
        if not await self._ensure_ready():
            return
        async with self._lock:
            rec = self.cache.get(tracking_number)
            if rec and rec.carrier_code == first_carrier and rec.registered:
                return

            if rec and rec.registered and rec.carrier_code:
                chg = await self._post(
                    "changecarrier",
                    [
                        {
                            "number": tracking_number,
                            "carrier_old": rec.carrier_code,
                            "carrier_new": first_carrier,
                        }
                    ],
                )
                if chg:
                    rec.carrier_code = first_carrier
                    rec.carrier_changed_to = first_carrier
                    rec.last_checked_ts = 0.0
                    rec.no_eta_checks = 0
                await self._async_save()
                return

            # Not cached yet: check once with gettrackinfo, then changecarrier or register
            info = await self._post("gettrackinfo", [{"number": tracking_number}])
            if not info:
                return
            accepted = (info.get("data") or {}).get("accepted") or []
            rec = rec or V24TrackMeta(tracking_number=tracking_number)
            self.cache[tracking_number] = rec
            if accepted:
                old_carrier = accepted[0].get("carrier")
                rec.registered = True
                rec.register_attempted = True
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
                rec.carrier_code = first_carrier
                rec.carrier_changed_to = first_carrier
                rec.last_checked_ts = 0.0
                rec.no_eta_checks = 0
            elif not rec.register_attempted:
                rec.register_attempted = True
                reg = await self._post(
                    "register",
                    [{"number": tracking_number, "carrier": first_carrier}],
                )
                if reg and (reg.get("data") or {}).get("accepted"):
                    rec.registered = True
                    rec.carrier_code = first_carrier
                    rec.last_checked_ts = 0.0
                    rec.no_eta_checks = 0
            await self._async_save()
