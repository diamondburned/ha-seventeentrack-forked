# ha-seventeentrack-forked

[![AI Slop Inside](https://sladge.net/badge.svg)](https://sladge.net)

Temporary Home Assistant custom component override of Home Assistant Core `2026.12.2`'s `seventeentrack` integration, adding explicit 17TRACK carrier selection support already implemented in `pyseventeentrack==1.2.0`:

- Optional `first_carrier` and `second_carrier` numeric carrier codes on `seventeentrack.add_package` (upstream [home-assistant/core#190420](https://github.com/home-assistant/core/pull/190420)).
- `seventeentrack.set_carrier` service to set/fix the carrier code on an already-added tracking number (upstream [home-assistant/core#183712](https://github.com/home-assistant/core/pull/183712)).
- Optional conservative 17TRACK Tracking API v2.4 enrichment configured via an optional masked `api_key` field in the integration's setup/Configure options flow: persists results in HA storage (`seventeentrack_v24_cache`), registers each active package at most once, makes zero API calls on dashboard `get_packages` reads or after delivery, and re-queries `/gettrackinfo` only when `buyer.17track.net` reports a new scan (≥3 h cooldown, capped at 12 checks lifetime). Exposes `estimated_delivery_from`, `estimated_delivery_to`, `estimated_delivery_source`, `carrier_name`, `service_type`, and `first_carrier` in `seventeentrack.get_packages`.
- Requests a coordinator refresh immediately after `add_package`, `set_carrier`, and `archive_package`.

Uninstall this custom component once upstream PR `#190420` merges into Home Assistant Core.
