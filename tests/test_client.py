"""Unit tests for the Open-Meteo HTTP client."""

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from open_meteo import client as meteo
from open_meteo.exceptions import ForecastError, OpenMeteoError

pytestmark = pytest.mark.asyncio

CITY = ("London", "GB")
LOCATION = (51.5, -0.12)


def geocoding_payload():
    return {
        "generationtime_ms": 0.1,
        "results": [
            {
                "id": 2643743,
                "name": "London",
                "latitude": 51.5,
                "longitude": -0.12,
                "country_code": "GB",
                "timezone": "Europe/London",
                "elevation": 25,
                "country_id": 2635167,
                "country": "United Kingdom",
            }
        ],
    }


def forecast_payload(latitude=51.5):
    return {
        "latitude": latitude,
        "longitude": -0.12,
        "timezone": "UTC",
        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "precipitation": "mm",
            "weather_code": "wmo code",
            "wind_speed_10m": "m/s",
            "apparent_temperature": "°C",
        },
        "hourly": {
            "time": ["2026-01-01T00:00"],
            "temperature_2m": [10.0],
            "precipitation": [0.0],
            "weather_code": [0],
            "wind_speed_10m": [2.0],
            "apparent_temperature": [9.0],
        },
    }


@pytest.fixture(autouse=True)
def no_retry_wait(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(meteo.asyncio, "sleep", sleep)
    return sleep


async def test_geocoding_success():
    """Given a valid city response.
    When the city is geocoded.
    Then the validated location is returned.
    """

    def handler(request):
        assert request.url.params["name"] == "London"
        assert request.url.params["countryCode"] == "GB"
        return httpx.Response(200, json=geocoding_payload())

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        result = await meteo.fetch_city_location(CITY, client, asyncio.Semaphore(1))
    assert result is not None
    assert result.id == 2643743
    assert result.latitude == 51.5


async def test_geocoding_no_match():
    """Given a response without results.
    When the city is geocoded.
    Then None is returned.
    """
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json={"generationtime_ms": 1}))
    async with httpx.AsyncClient(transport=transport) as client:
        assert await meteo.fetch_city_location(CITY, client, asyncio.Semaphore(1)) is None


async def test_geocoding_invalid_response():
    """Given a malformed location record.
    When the response is validated.
    Then OpenMeteoError is raised.
    """
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, json={"generationtime_ms": 1, "results": [{}]})
    )
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(OpenMeteoError):
            await meteo.fetch_city_location(CITY, client, asyncio.Semaphore(1))


@pytest.mark.parametrize("locations", [[LOCATION], [LOCATION, (52.0, -0.12)]])
async def test_forecast_success(locations):
    """Given valid single-location or multi-location forecasts.
    When a batch is fetched.
    Then all forecasts are returned as validated models.
    """
    payloads = [forecast_payload(lat) for lat, _ in locations]
    payload = payloads[0] if len(locations) == 1 else payloads
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        results = await meteo.fetch_hourly_forecast_batch(locations, client, asyncio.Semaphore(1))
    assert len(results) == len(locations)
    assert results[0].hourly.temperature_2m == [10.0]


async def test_forecast_invalid_units():
    """Given a forecast with unexpected temperature units.
    When the response is validated.
    Then ForecastError is raised.
    """
    payload = forecast_payload()
    payload["hourly_units"]["temperature_2m"] = "°F"
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(ForecastError):
            await meteo.fetch_hourly_forecast_batch([LOCATION], client, asyncio.Semaphore(1))


@pytest.mark.parametrize("status", [429, 503])
async def test_retry_success(status, no_retry_wait):
    """Given a temporary HTTP failure followed by success.
    When the request is retried.
    Then the successful response is returned after one wait.
    """
    statuses = iter([status, 200])
    transport = httpx.MockTransport(
        lambda _: httpx.Response(next(statuses), headers={"Retry-After": "2"})
    )
    async with httpx.AsyncClient(transport=transport) as client:
        response = await meteo.get_with_retry(client, meteo.FORECAST_URL, {})
    assert response.status_code == 200
    no_retry_wait.assert_awaited_once_with(2.0)


@pytest.mark.parametrize("status, attempts", [(400, 1), (503, meteo.MAX_RETRIES + 1)])
async def test_failed_request(status, attempts):
    """Given a permanent HTTP failure or exhausted retries.
    When the request is made.
    Then the final response is returned after the expected attempts.
    """
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(status)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        response = await meteo.get_with_retry(client, meteo.FORECAST_URL, {})
    assert response.status_code == status
    assert len(calls) == attempts


async def test_geocode_deduplicates(monkeypatch):
    """Given duplicate cities.
    When cities are geocoded together.
    Then each unique city is requested only once.
    """
    lookup = AsyncMock(return_value=None)
    monkeypatch.setattr(meteo, "fetch_city_location", lookup)
    result = await meteo.geocode_cities([CITY, CITY])
    assert result == {CITY: None}
    lookup.assert_awaited_once()


async def test_forecast_partial_failure(monkeypatch):
    """Given duplicate locations and one failing batch.
    When forecasts are fetched together.
    Then duplicates are removed and successful batches are retained.
    """
    forecast = meteo.HourlyForecastResponse.model_validate(forecast_payload())
    fetch = AsyncMock(side_effect=[[forecast], ForecastError("Failed batch")])
    monkeypatch.setattr(meteo, "fetch_hourly_forecast_batch", fetch)
    result = await meteo.fetch_hourly_forecast([LOCATION, LOCATION, (52.0, -0.12)], batch_size=1)
    assert result == [forecast]
    assert fetch.await_count == 2
