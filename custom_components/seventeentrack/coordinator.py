"""Coordinator for 17Track."""

from dataclasses import dataclass
from typing import Any, override

from pyseventeentrack import Client as SeventeenTrackClient
from pyseventeentrack.errors import SeventeenTrackError
from pyseventeentrack.package import Package

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import slugify

from .const import (
    CONF_API_KEY,
    CONF_SHOW_ARCHIVED,
    CONF_SHOW_DELIVERED,
    DEFAULT_SCAN_INTERVAL,
    DOMAIN,
    LOGGER,
)
from .v24 import SeventeenTrackV24Client, V24TrackMeta

type SeventeenTrackConfigEntry = ConfigEntry[SeventeenTrackCoordinator]


@dataclass
class SeventeenTrackData:
    """Class for handling the data retrieval."""

    summary: dict[str, dict[str, Any]]
    live_packages: dict[str, Package]
    v24_meta: dict[str, V24TrackMeta]


class SeventeenTrackCoordinator(DataUpdateCoordinator[SeventeenTrackData]):
    """Class to manage fetching 17Track data."""

    config_entry: SeventeenTrackConfigEntry

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: SeventeenTrackConfigEntry,
        client: SeventeenTrackClient,
    ) -> None:
        """Initialize."""
        super().__init__(
            hass,
            LOGGER,
            config_entry=config_entry,
            name=DOMAIN,
            update_interval=DEFAULT_SCAN_INTERVAL,
        )
        self.show_delivered = self.config_entry.options[CONF_SHOW_DELIVERED]
        self.account_id = client.profile.account_id

        self.show_archived = self.config_entry.options[CONF_SHOW_ARCHIVED]
        self.client = client
        self.v24 = SeventeenTrackV24Client(
            hass, api_key=self.config_entry.options.get(CONF_API_KEY)
        )

    @override
    async def _async_update_data(self) -> SeventeenTrackData:
        """Fetch data from 17Track API."""

        try:
            summary = await self.client.profile.summary(
                show_archived=self.show_archived
            )

            live_packages = set(
                await self.client.profile.packages(show_archived=self.show_archived)
            )

        except SeventeenTrackError as err:
            raise UpdateFailed(err) from err

        v24_meta = await self.v24.async_sync_packages(list(live_packages))

        summary_dict = {}
        live_packages_dict = {}

        for status, quantity in summary.items():
            summary_dict[slugify(status)] = {
                "quantity": quantity,
                "packages": [],
                "status_name": status,
            }

        for package in live_packages:
            live_packages_dict[package.tracking_number] = package
            summary_value = summary_dict.get(slugify(package.status))
            if summary_value:
                summary_value["packages"].append(package)

        return SeventeenTrackData(
            summary=summary_dict,
            live_packages=live_packages_dict,
            v24_meta=v24_meta,
        )
