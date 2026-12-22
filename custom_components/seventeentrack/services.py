"""Services for the seventeentrack integration."""

from enum import StrEnum
from json import JSONDecodeError
from typing import Any, Final

import probatio
from pyseventeentrack.errors import SeventeenTrackError
from pyseventeentrack.package import PACKAGE_STATUS_MAP, Package

from homeassistant.const import ATTR_LOCATION, CommonServiceArgument
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
    callback,
)
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv, selector, service
from homeassistant.util import slugify

from .const import (
    ATTR_DESTINATION_COUNTRY,
    ATTR_INFO_TEXT,
    ATTR_ORIGIN_COUNTRY,
    ATTR_PACKAGE_TYPE,
    ATTR_STATUS,
    ATTR_TIMESTAMP,
    ATTR_TRACKING_INFO_LANGUAGE,
    ATTR_TRACKING_NUMBER,
    DOMAIN,
    LOGGER,
)
from .coordinator import SeventeenTrackConfigEntry
from .v24 import V24TrackMeta


class SeventeenTrackService(StrEnum):
    """Store keys for 17Track services."""

    GET_PACKAGES = "get_packages"
    ADD_PACKAGE = "add_package"
    ARCHIVE_PACKAGE = "archive_package"
    SET_CARRIER = "set_carrier"
    SET_FRIENDLY_NAME = "set_friendly_name"


class SeventeenTrackServiceArgument(StrEnum):
    """Store keys for 17Track service arguments."""

    PACKAGE_STATE = "package_state"
    PACKAGE_TRACKING_NUMBER = "package_tracking_number"
    PACKAGE_FRIENDLY_NAME = "package_friendly_name"
    FIRST_CARRIER = "first_carrier"
    SECOND_CARRIER = "second_carrier"


_ATTR_FRIENDLY_NAME = "friendly_name"

CARRIER_CODE = probatio.All(
    probatio.Any(
        probatio.Check(lambda value: type(value) is int, "Expected an integer"),
        probatio.Match(r"[0-9]+\Z"),
        msg="Expected a carrier code",
    ),
    probatio.Coerce(int),
    probatio.Range(min=1),
)

SERVICE_GET_PACKAGES_SCHEMA: Final = probatio.Schema(
    {
        probatio.Required(CommonServiceArgument.CONFIG_ENTRY_ID): cv.string,
        probatio.Optional(
            SeventeenTrackServiceArgument.PACKAGE_STATE
        ): selector.SelectSelector(
            selector.SelectSelectorConfig(
                multiple=True,
                options=[
                    value.lower().replace(" ", "_")
                    for value in PACKAGE_STATUS_MAP.values()
                ],
                mode=selector.SelectSelectorMode.DROPDOWN,
                translation_key="package_state",
            )
        ),
    }
)

SERVICE_ADD_PACKAGE_SCHEMA: Final = probatio.All(
    probatio.Schema(
        {
            probatio.Required(CommonServiceArgument.CONFIG_ENTRY_ID): cv.string,
            probatio.Required(
                SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER
            ): cv.string,
            probatio.Required(
                SeventeenTrackServiceArgument.PACKAGE_FRIENDLY_NAME
            ): cv.string,
            probatio.Optional(
                SeventeenTrackServiceArgument.FIRST_CARRIER
            ): CARRIER_CODE,
            probatio.Optional(
                SeventeenTrackServiceArgument.SECOND_CARRIER
            ): CARRIER_CODE,
        }
    ),
    cv.key_dependency(
        SeventeenTrackServiceArgument.SECOND_CARRIER,
        SeventeenTrackServiceArgument.FIRST_CARRIER,
    ),
)

SERVICE_ARCHIVE_PACKAGE_SCHEMA: Final = probatio.Schema(
    {
        probatio.Required(CommonServiceArgument.CONFIG_ENTRY_ID): cv.string,
        probatio.Required(
            SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER
        ): cv.string,
    }
)

SERVICE_SET_CARRIER_SCHEMA: Final = probatio.Schema(
    {
        probatio.Required(CommonServiceArgument.CONFIG_ENTRY_ID): cv.string,
        probatio.Required(
            SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER
        ): cv.string,
        probatio.Required(
            SeventeenTrackServiceArgument.FIRST_CARRIER
        ): CARRIER_CODE,
        probatio.Optional(
            SeventeenTrackServiceArgument.SECOND_CARRIER
        ): CARRIER_CODE,
    }
)

SERVICE_SET_FRIENDLY_NAME_SCHEMA: Final = probatio.Schema(
    {
        probatio.Required(CommonServiceArgument.CONFIG_ENTRY_ID): cv.string,
        probatio.Required(
            SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER
        ): cv.string,
        probatio.Required(
            SeventeenTrackServiceArgument.PACKAGE_FRIENDLY_NAME
        ): cv.string,
    }
)


async def _get_packages(call: ServiceCall) -> ServiceResponse:
    """Get packages from 17Track."""
    package_states = call.data.get(SeventeenTrackServiceArgument.PACKAGE_STATE, [])

    entry: SeventeenTrackConfigEntry = service.async_get_config_entry(
        call.hass, DOMAIN, call.data[CommonServiceArgument.CONFIG_ENTRY_ID]
    )

    seventeen_coordinator = entry.runtime_data
    live_packages = sorted(
        await seventeen_coordinator.client.profile.packages(
            show_archived=seventeen_coordinator.show_archived
        )
    )
    # Read persisted v2.4 cache without making extra API calls on dashboard loads
    v24_meta = seventeen_coordinator.v24.cache

    return {
        "packages": [
            _package_to_dict(package, v24_meta.get(package.tracking_number))
            for package in live_packages
            if slugify(package.status) in package_states or package_states == []
        ]
    }


async def _add_package(call: ServiceCall) -> None:
    """Add a new package to 17Track."""
    tracking_number = call.data[SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER]
    friendly_name = call.data[SeventeenTrackServiceArgument.PACKAGE_FRIENDLY_NAME]
    first_carrier = call.data.get(SeventeenTrackServiceArgument.FIRST_CARRIER)
    second_carrier = call.data.get(SeventeenTrackServiceArgument.SECOND_CARRIER)

    entry: SeventeenTrackConfigEntry = service.async_get_config_entry(
        call.hass, DOMAIN, call.data[CommonServiceArgument.CONFIG_ENTRY_ID]
    )

    seventeen_coordinator = entry.runtime_data

    try:
        await seventeen_coordinator.client.profile.add_package(
            tracking_number,
            friendly_name,
            first_carrier=first_carrier,
            second_carrier=second_carrier,
        )
    except (JSONDecodeError, SeventeenTrackError, TimeoutError, ValueError) as err:
        LOGGER.debug("Failed to add package to 17TRACK", exc_info=True)
        raise HomeAssistantError(f"Failed to add package to 17TRACK: {err}") from err

    await seventeen_coordinator.v24.async_register_package(
        tracking_number,
        first_carrier=first_carrier,
        friendly_name=friendly_name,
    )
    await seventeen_coordinator.async_request_refresh()


async def _archive_package(call: ServiceCall) -> None:
    """Archive a package in 17Track."""
    tracking_number = call.data[SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER]

    entry: SeventeenTrackConfigEntry = service.async_get_config_entry(
        call.hass, DOMAIN, call.data[CommonServiceArgument.CONFIG_ENTRY_ID]
    )

    seventeen_coordinator = entry.runtime_data

    await seventeen_coordinator.client.profile.archive_package(tracking_number)
    await seventeen_coordinator.async_request_refresh()


async def _set_carrier(call: ServiceCall) -> None:
    """Set the carrier of an existing package in 17Track."""
    tracking_number = call.data[SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER]
    first_carrier = call.data[SeventeenTrackServiceArgument.FIRST_CARRIER]

    entry: SeventeenTrackConfigEntry = service.async_get_config_entry(
        call.hass, DOMAIN, call.data[CommonServiceArgument.CONFIG_ENTRY_ID]
    )

    seventeen_coordinator = entry.runtime_data

    try:
        await seventeen_coordinator.client.profile.set_carrier_by_tracking_number(
            tracking_number,
            first_carrier,
            call.data.get(SeventeenTrackServiceArgument.SECOND_CARRIER),
        )
    except (JSONDecodeError, SeventeenTrackError, TimeoutError, ValueError) as err:
        LOGGER.debug("Failed to set carrier in 17TRACK", exc_info=True)
        raise HomeAssistantError(f"Failed to set carrier in 17TRACK: {err}") from err

    await seventeen_coordinator.v24.async_update_carrier(tracking_number, first_carrier)
    await seventeen_coordinator.async_request_refresh()


async def _set_friendly_name(call: ServiceCall) -> None:
    """Set the friendly name (label/remark) of an existing package in 17Track."""
    tracking_number = call.data[SeventeenTrackServiceArgument.PACKAGE_TRACKING_NUMBER]
    friendly_name = call.data[SeventeenTrackServiceArgument.PACKAGE_FRIENDLY_NAME]

    entry: SeventeenTrackConfigEntry = service.async_get_config_entry(
        call.hass, DOMAIN, call.data[CommonServiceArgument.CONFIG_ENTRY_ID]
    )

    seventeen_coordinator = entry.runtime_data
    internal_id: str | None = None
    if seventeen_coordinator.data and seventeen_coordinator.data.live_packages:
        cached = seventeen_coordinator.data.live_packages.get(tracking_number)
        if cached is None:
            tn_upper = tracking_number.upper()
            cached = next(
                (
                    pkg
                    for pkg in seventeen_coordinator.data.live_packages.values()
                    if pkg.tracking_number.upper() == tn_upper
                ),
                None,
            )
        if cached and cached.id:
            internal_id = cached.id

    try:
        if not internal_id:
            tn_upper = tracking_number.upper()
            for show_archived in (False, True):
                packages = await seventeen_coordinator.client.profile.packages(
                    show_archived=show_archived
                )
                match = next(
                    (
                        pkg
                        for pkg in packages
                        if pkg.tracking_number.upper() == tn_upper and pkg.id
                    ),
                    None,
                )
                if match is not None:
                    internal_id = match.id
                    break
        if not internal_id:
            raise HomeAssistantError(
                f"Package not found in 17TRACK: {tracking_number}"
            )
        await seventeen_coordinator.client.profile.set_friendly_name(
            internal_id, friendly_name
        )
    except (JSONDecodeError, SeventeenTrackError, TimeoutError, ValueError) as err:
        LOGGER.debug("Failed to set friendly name in 17TRACK", exc_info=True)
        raise HomeAssistantError(
            f"Failed to set friendly name in 17TRACK: {err}"
        ) from err

    await seventeen_coordinator.async_request_refresh()


def _package_to_dict(
    package: Package, v24_meta: V24TrackMeta | None = None
) -> dict[str, Any]:
    result: dict[str, Any] = {
        ATTR_DESTINATION_COUNTRY: package.destination_country,
        ATTR_ORIGIN_COUNTRY: package.origin_country,
        ATTR_PACKAGE_TYPE: package.package_type,
        ATTR_TRACKING_INFO_LANGUAGE: package.tracking_info_language,
        ATTR_TRACKING_NUMBER: package.tracking_number,
        ATTR_LOCATION: package.location,
        ATTR_STATUS: package.status,
        ATTR_INFO_TEXT: package.info_text,
        _ATTR_FRIENDLY_NAME: package.friendly_name,
    }
    if timestamp := package.timestamp:
        result[ATTR_TIMESTAMP] = timestamp.isoformat()
    if package.first_carrier:
        result["first_carrier"] = package.first_carrier
    if package.second_carrier:
        result["second_carrier"] = package.second_carrier
    if v24_meta:
        if v24_meta.carrier_name:
            result["carrier_name"] = v24_meta.carrier_name
        if v24_meta.service_type:
            result["service_type"] = v24_meta.service_type
        if v24_meta.estimated_delivery_from:
            result["estimated_delivery_from"] = v24_meta.estimated_delivery_from
        if v24_meta.estimated_delivery_to:
            result["estimated_delivery_to"] = v24_meta.estimated_delivery_to
        if v24_meta.estimated_delivery_source:
            result["estimated_delivery_source"] = v24_meta.estimated_delivery_source
        if not result[ATTR_LOCATION] and v24_meta.latest_event_location:
            result[ATTR_LOCATION] = v24_meta.latest_event_location
        if not result[ATTR_INFO_TEXT] and v24_meta.latest_event_description:
            result[ATTR_INFO_TEXT] = v24_meta.latest_event_description
    return result


@callback
def async_setup_services(hass: HomeAssistant) -> None:
    """Set up the services for the seventeentrack integration."""

    hass.services.async_register(
        DOMAIN,
        SeventeenTrackService.GET_PACKAGES,
        _get_packages,
        schema=SERVICE_GET_PACKAGES_SCHEMA,
        supports_response=SupportsResponse.ONLY,
    )

    hass.services.async_register(
        DOMAIN,
        SeventeenTrackService.ADD_PACKAGE,
        _add_package,
        schema=SERVICE_ADD_PACKAGE_SCHEMA,
    )

    hass.services.async_register(
        DOMAIN,
        SeventeenTrackService.ARCHIVE_PACKAGE,
        _archive_package,
        schema=SERVICE_ARCHIVE_PACKAGE_SCHEMA,
    )

    hass.services.async_register(
        DOMAIN,
        SeventeenTrackService.SET_CARRIER,
        _set_carrier,
        schema=SERVICE_SET_CARRIER_SCHEMA,
    )

    hass.services.async_register(
        DOMAIN,
        SeventeenTrackService.SET_FRIENDLY_NAME,
        _set_friendly_name,
        schema=SERVICE_SET_FRIENDLY_NAME_SCHEMA,
    )
