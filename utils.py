"""
Utility helpers shared by the producer and consumer modules.
"""

from __future__ import annotations

import json
import logging
import random
from datetime import datetime, timezone
from typing import Any, Dict, List

import requests

from config import (
    API_TIMEOUT_SECONDS,
    EONET_EVENTS_API,
    LOG_LEVEL,
    SIMULATED_EVENT_COUNT,
)


def get_logger(name: str) -> logging.Logger:
    """Create or reuse a consistent application logger."""
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    return logging.getLogger(name)


LOGGER = get_logger(__name__)


def fetch_eonet_events() -> List[Dict[str, Any]]:
    """
    Fetch live disaster events from NASA EONET.

    Returns a normalized list of event dictionaries. On failure, the caller can
    switch to simulated events.
    """
    LOGGER.info("Fetching live events from NASA EONET API")
    response = requests.get(EONET_EVENTS_API, timeout=API_TIMEOUT_SECONDS)
    response.raise_for_status()
    payload = response.json()
    return normalize_eonet_payload(payload)


def normalize_eonet_payload(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Convert EONET API response into flat event records."""
    normalized_events: List[Dict[str, Any]] = []

    for event in payload.get("events", []):
        geometry = event.get("geometry", [])
        categories = event.get("categories", [])
        sources = event.get("sources", [])

        latest_geometry = geometry[-1] if geometry else {}
        coordinates = latest_geometry.get("coordinates", [None, None])
        category_title = categories[0].get("title") if categories else "Unknown"

        event_record = {
            "event_id": event.get("id", "unknown"),
            "title": event.get("title", "unknown"),
            "category": category_title,
            "source": sources[0].get("id") if sources else "EONET",
            "status": event.get("closed") or "open",
            "event_time": latest_geometry.get(
                "date",
                datetime.now(timezone.utc).isoformat(),
            ),
            "latitude": extract_latitude(coordinates),
            "longitude": extract_longitude(coordinates),
            "severity": infer_severity(category_title),
            "region": build_region_label(coordinates),
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        }
        normalized_events.append(event_record)

    return normalized_events


def infer_severity(category: str) -> float:
    """
    Assign a simple numeric severity score by disaster category.

    This keeps the project easy to understand while still enabling clustering.
    """
    category = (category or "Unknown").lower()
    severity_map = {
        "wildfires": 9.0,
        "severe storms": 8.0,
        "volcanoes": 8.5,
        "floods": 7.5,
        "landslides": 7.0,
        "drought": 6.0,
        "earthquakes": 9.5,
        "sea and lake ice": 4.0,
        "snow": 5.0,
        "temp extremes": 7.0,
        "water color": 3.5,
    }
    return severity_map.get(category, 5.0)


def build_region_label(coordinates: List[Any]) -> str:
    """Generate a simple hotspot grouping key from latitude and longitude."""
    latitude = extract_latitude(coordinates)
    longitude = extract_longitude(coordinates)

    if latitude is None or longitude is None:
        return "UNKNOWN_REGION"

    return f"{round(latitude, 1)}_{round(longitude, 1)}"


def extract_latitude(coordinates: List[Any]) -> float | None:
    """Safely extract latitude from EONET coordinates."""
    if len(coordinates) >= 2 and coordinates[1] is not None:
        return float(coordinates[1])
    return None


def extract_longitude(coordinates: List[Any]) -> float | None:
    """Safely extract longitude from EONET coordinates."""
    if coordinates and coordinates[0] is not None:
        return float(coordinates[0])
    return None


def generate_simulated_events(count: int = SIMULATED_EVENT_COUNT) -> List[Dict[str, Any]]:
    """Create fallback events when the API is unavailable."""
    LOGGER.warning("Using fallback simulated disaster events")

    categories = ["Wildfires", "Floods", "Severe Storms", "Drought", "Volcanoes"]
    records: List[Dict[str, Any]] = []

    for index in range(count):
        category = random.choice(categories)
        latitude = round(random.uniform(-60, 60), 4)
        longitude = round(random.uniform(-180, 180), 4)
        records.append(
            {
                "event_id": f"SIM-{index + 1}-{int(datetime.now().timestamp())}",
                "title": f"Simulated {category} Event",
                "category": category,
                "source": "SIMULATOR",
                "status": "open",
                "event_time": datetime.now(timezone.utc).isoformat(),
                "latitude": latitude,
                "longitude": longitude,
                "severity": infer_severity(category),
                "region": build_region_label([longitude, latitude]),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            }
        )

    return records


def fetch_or_simulate_events() -> List[Dict[str, Any]]:
    """Fetch live events and gracefully fall back to simulated events."""
    try:
        events = fetch_eonet_events()
        if not events:
            LOGGER.warning("EONET returned no events. Falling back to simulated data.")
            return generate_simulated_events()
        return events
    except requests.RequestException as exc:
        LOGGER.exception("API request failed: %s", exc)
        return generate_simulated_events()
    except (ValueError, KeyError, TypeError) as exc:
        LOGGER.exception("Failed to parse EONET response: %s", exc)
        return generate_simulated_events()


def serialize_event(event: Dict[str, Any]) -> str:
    """Convert an event record into a JSON string for Kafka."""
    return json.dumps(event)
