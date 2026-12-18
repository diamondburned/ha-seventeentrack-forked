# ha-seventeentrack-forked

[![AI Slop Inside](https://sladge.net/badge.svg)](https://sladge.net)

Temporary Home Assistant custom component override of Home Assistant Core `2026.12.2`'s `seventeentrack` integration, adding explicit 17TRACK carrier selection support already implemented in `pyseventeentrack==1.2.0`:

- Optional `first_carrier` and `second_carrier` numeric carrier codes on `seventeentrack.add_package` (upstream [home-assistant/core#190420](https://github.com/home-assistant/core/pull/190420)).
- `seventeentrack.set_carrier` service to set/fix the carrier code on an already-added tracking number (upstream [home-assistant/core#183712](https://github.com/home-assistant/core/pull/183712)).
- Requests a coordinator refresh immediately after `add_package`, `set_carrier`, and `archive_package`.

Uninstall this custom component once upstream PR `#190420` merges into Home Assistant Core.
