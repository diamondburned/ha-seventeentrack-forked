# ha-seventeentrack-forked

[![AI Slop Inside](https://sladge.net/badge.svg)](https://sladge.net)

Temporary Home Assistant custom component override of Home Assistant Core `2026.12.2`'s `seventeentrack` integration, adding explicit 17TRACK carrier selection support already implemented in `pyseventeentrack==1.2.0`:

- Optional `first_carrier` and `second_carrier` numeric carrier codes on `seventeentrack.add_package` (upstream [home-assistant/core#190420](https://github.com/home-assistant/core/pull/190420)).
- `seventeentrack.set_carrier` service to set/fix the carrier code on an already-added tracking number (upstream [home-assistant/core#183712](https://github.com/home-assistant/core/pull/183712)).
- Optional 17TRACK Tracking API v2.4 enrichment when `seventeentrack_key` is present in Home Assistant's `secrets.yaml`: enriches `seventeentrack.get_packages` with `estimated_delivery_from`, `estimated_delivery_to`, `estimated_delivery_source`, `carrier_name`, `service_type`, and `first_carrier` (auto-registering active packages once, polling with 0 quota).
- Requests a coordinator refresh immediately after `add_package`, `set_carrier`, and `archive_package`.

Uninstall this custom component once upstream PR `#190420` merges into Home Assistant Core.
