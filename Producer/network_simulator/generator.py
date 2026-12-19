
"""OrbiNet telecom event generator."""

import json
import random
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent


def load_json(filename):
    with (BASE_DIR / filename).open("r", encoding="utf-8") as file:
        return json.load(file)


def utc_now():
    return datetime.now(timezone.utc)


class NetworkSimulator:
    def __init__(self):
        self.config = load_json("config.json")
        self.devices = load_json("active_devices.json")["devices"]

        if not self.devices:
            raise ValueError("No active devices configured")

        self.device_states = {}

        for device in self.devices:
            subscription_id = device["SubscriptionID"]
            device_id = device["DeviceID"]
            key = (subscription_id, device_id)

            if key in self.device_states:
                raise ValueError(f"Duplicate device mapping: {key}")

            self.device_states[key] = "CONNECTED"

        self.interval = float(self.config["interval_seconds"])
        self.connectivity_probability = float(
            self.config["connectivity_event_probability"]
        )

        self.download_range = self.config["download_mb_range"]
        self.upload_range = self.config["upload_mb_range"]

        self.duplicate_probability = float(
            self.config.get("duplicate_probability", 0.01)
        )
        self.late_event_probability = float(
            self.config.get("late_event_probability", 0.03)
        )
        self.max_lateness_seconds = int(
            self.config.get("max_lateness_seconds", 120)
        )

        if self.interval < 0:
            raise ValueError("interval_seconds must be >= 0")

        for name, probability in (
            ("connectivity_event_probability", self.connectivity_probability),
            ("duplicate_probability", self.duplicate_probability),
            ("late_event_probability", self.late_event_probability),
        ):
            if not 0 <= probability <= 1:
                raise ValueError(f"{name} must be between 0 and 1")

        for values in (self.download_range, self.upload_range):
            if (
                len(values) != 2
                or values[0] < 0
                or values[1] < values[0]
            ):
                raise ValueError("Invalid usage range")

        if self.max_lateness_seconds < 0:
            raise ValueError("max_lateness_seconds must be >= 0")

        # Fixed-size history for intentional duplicate replay.
        self.event_history = deque(maxlen=1000)

        # O(1) membership checks instead of rebuilding a set repeatedly.
        self.history_ids = set()

    def timestamp(self):
        timestamp = utc_now()

        # This backdates event time; it does not delay actual publishing.
        if (
            self.max_lateness_seconds > 0
            and random.random() < self.late_event_probability
        ):
            delay = random.randint(1, self.max_lateness_seconds)
            timestamp -= timedelta(seconds=delay)

        return timestamp.isoformat()

    def remember_event(self, event_type, event):
        event_id = event["EventID"]

        if event_id in self.history_ids:
            return

        # Remove the oldest ID before deque automatically evicts it.
        if len(self.event_history) == self.event_history.maxlen:
            _, oldest_event = self.event_history.popleft()
            self.history_ids.discard(oldest_event["EventID"])

        self.event_history.append((event_type, event.copy()))
        self.history_ids.add(event_id)

    def generate_events(self, device):
        """Return a list of (event_type, event) tuples."""

        subscription_id = device["SubscriptionID"]
        device_id = device["DeviceID"]

        key = (subscription_id, device_id)
        events = []

        # Simulate connectivity state changes.
        if random.random() < self.connectivity_probability:
            current_state = self.device_states[key]

            new_state = (
                "DISCONNECTED"
                if current_state == "CONNECTED"
                else "CONNECTED"
            )

            connectivity_event = {
                "EventID": str(uuid.uuid4()),
                "SubscriptionID": subscription_id,
                "DeviceID": device_id,
                "EventTimestamp": self.timestamp(),
                "ConnectionStatus": new_state,
                "ReasonCode": (
                    "NETWORK_OUTAGE"
                    if new_state == "DISCONNECTED"
                    else "RECOVERED"
                ),
            }

            self.device_states[key] = new_state
            events.append(("connectivity", connectivity_event))

        # Only connected devices generate usage.
        if self.device_states[key] == "CONNECTED":
            usage_event = {
                "EventID": str(uuid.uuid4()),
                "SubscriptionID": subscription_id,
                "DeviceID": device_id,
                "EventTimestamp": self.timestamp(),
                "DownloadMB": round(
                    random.uniform(*self.download_range), 2
                ),
                "UploadMB": round(
                    random.uniform(*self.upload_range), 2
                ),
            }

            events.append(("usage", usage_event))

        # Replay a historical event without changing its EventID.
        if (
            self.event_history
            and random.random() < self.duplicate_probability
        ):
            event_type, original = random.choice(
                list(self.event_history)
            )
            events.append((event_type, original.copy()))

        # Remember newly generated events.
        for event_type, event in events:
            self.remember_event(event_type, event)

        return events

    def run(self):
        """Yield events continuously, with a pause between cycles."""

        while True:
            for device in self.devices:
                for event in self.generate_events(device):
                    yield event

            time.sleep(self.interval)
