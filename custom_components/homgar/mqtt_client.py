"""MQTT client for real-time HomGar/RainPoint valve state updates.

Based on: https://github.com/martinpeniak/tao-irrigation
"""
import asyncio
import hashlib
import hmac
import json
import logging
import threading
import time
from typing import Callable

try:
    import paho.mqtt.client as mqtt
    PAHO_AVAILABLE = True
except ImportError:
    PAHO_AVAILABLE = False

_LOGGER = logging.getLogger(__name__)

# How long a session must stay down before the outage is worth a WARNING. The
# broker drops sessions routinely and the reconnect machinery absorbs almost all
# of it; anything shorter than this is noise, not news.
_DOWN_WARNING_AFTER_SECONDS = 300

TOPICS_TEMPLATE = [
    "/sys/{product_key}/{device_name}/thing/event/property/post",
    "/sys/{product_key}/{device_name}/thing/service/property/set",
    "/sys/{product_key}/{device_name}/thing/status/update",
    "/sys/{product_key}/{device_name}/thing/sub/event/property/post",
    "/sys/{product_key}/{device_name}/thing/sub/status/update",
]


def _extract_device_updates(rest: str) -> dict | None:
    """Extract the JSON device-update object from an MQTT param tail.

    Some observed messages include scalar segments such as hub IDs or counters
    between pipe delimiters before the actual JSON object. We only want the
    object containing Dxx updates.
    """
    start = rest.find("{")
    end = rest.rfind("}")
    if start == -1 or end == -1 or end < start:
        return None

    try:
        parsed = json.loads(rest[start:end + 1])
    except json.JSONDecodeError:
        return None

    return parsed if isinstance(parsed, dict) else None


def _extract_hub_mid_candidates(prefix_full: str) -> tuple[str, list[str]]:
    """Extract possible hub MID values from the MQTT prefix."""
    last6 = prefix_full[-6:]
    raw_mid = last6.lstrip("0") or "0"
    candidates: list[str] = []

    def add(candidate: str) -> None:
        if candidate and candidate not in candidates:
            candidates.append(candidate)

    add(raw_mid)
    if len(raw_mid) == 6 and raw_mid.endswith("0"):
        add(raw_mid[:-1])
    if len(raw_mid) == 6 and raw_mid.startswith("1"):
        add(raw_mid[1:])

    return last6, candidates


def _looks_like_device_payload(raw_val: str) -> bool:
    """Return True when an MQTT device value looks like a real device payload.

    We accept both TLV/hex payloads (e.g. ``10#...``) and the older ASCII
    payloads used by some RainPoint valve timers (e.g. ``1,-71,1;...|...``).
    """
    raw = str(raw_val).strip()
    if not raw:
        return False

    if "#" in raw:
        return True

    return ";" in raw and "," in raw


def _build_aliyun_auth(product_key: str, device_name: str, device_secret: str) -> tuple[str, str, str]:
    """Build Alibaba Cloud IoT MQTT authentication credentials (securemode=2, Observer mode).
    
    Returns: (client_id, username, password)
    """
    timestamp_ms = str(int(time.time() * 1000))
    client_id = f"{device_name}|securemode=2,signmethod=hmacsha1,timestamp={timestamp_ms}|"
    content = f"clientId{device_name}deviceName{device_name}productKey{product_key}timestamp{timestamp_ms}"
    sign = hmac.new(device_secret.encode(), content.encode(), hashlib.sha1).hexdigest()
    username = f"{device_name}&{product_key}"
    
    _LOGGER.debug(
        "HomGar MQTT auth: client_id=<redacted> username=%s",
        username.split("&")[0][:8] + "...",  # device name prefix only, no product key
    )
    
    return client_id, username, sign


class HomGarMQTTClient:
    """MQTT client for HomGar/RainPoint real-time updates."""
    
    def __init__(
        self,
        product_key: str,
        device_name: str,
        device_secret: str,
        mqtt_host: str,
        on_message_callback: Callable[[dict], None],
        mqtt_port: int = 1883,
        entry_title: str = "",
    ):
        """Initialize MQTT client."""
        if not PAHO_AVAILABLE:
            raise RuntimeError("paho-mqtt required: pip install paho-mqtt>=1.6.0")
        
        self._product_key = product_key
        self._device_name = device_name
        self._device_secret = device_secret
        self._mqtt_host = mqtt_host
        self._mqtt_port = mqtt_port
        self._on_message_callback = on_message_callback
        self._entry_title = entry_title
        
        self._client = None
        self._connected = False
        self._client_lock = threading.Lock()
        self._session_lock = threading.Lock()
        # Bumped whenever a session is established or torn down. Reconnect loops
        # capture the value they were started under and stand down as soon as it
        # moves, so a superseded loop cannot dial the broker underneath the
        # session that replaced it.
        self._session_generation = 0
        self._shutdown_requested = False
        self._reconnect_thread = None
        # Outage tracking, so a flapping-but-recovering session stays silent and
        # a genuine outage is reported once.
        self._down_since: float | None = None
        self._down_warned = False
        
        # MQTT diagnostics
        self._messages_received = 0
        self._messages_sent = 0
        self._connection_attempts = 0
        self._renewals = 0
        self._last_connect_time = None
        self._last_message_time = None
        
        # Build authentication
        self._client_id, self._username, self._password = _build_aliyun_auth(
            product_key, device_name, device_secret
        )
        self._topics = [
            t.format(product_key=product_key, device_name=device_name)
            for t in TOPICS_TEMPLATE
        ]
        
        label = f" [{entry_title}]" if entry_title else ""
        _LOGGER.info(
            "HomGar MQTT%s client initialized: host=%s port=%d topics=%d",
            label,
            mqtt_host,
            mqtt_port,
            len(self._topics),
        )
    
    def _label(self) -> str:
        return f" [{self._entry_title}]" if self._entry_title else ""

    def _note_session_down(self, detail: str) -> None:
        """Record that the session is down, warning once if it stays down.

        Every drop used to be logged at WARNING. Against this broker that meant
        thousands of lines a night describing outages that resolved in seconds,
        which buries the ones that did not. An outage is reported once, after it
        has persisted past _DOWN_WARNING_AFTER_SECONDS, and _note_session_restored
        closes it out at the same level so the pair is legible to someone
        filtering at WARNING.
        """
        now = time.time()
        if self._down_since is None:
            self._down_since = now
        down_for = now - self._down_since

        if not self._down_warned and down_for >= _DOWN_WARNING_AFTER_SECONDS:
            self._down_warned = True
            _LOGGER.warning(
                "HomGar MQTT%s has been offline for %.0f minutes (%s); still retrying",
                self._label(),
                down_for / 60,
                detail,
            )
        else:
            _LOGGER.debug(
                "HomGar MQTT%s offline for %.0fs (%s)", self._label(), down_for, detail
            )

    def _note_session_restored(self) -> None:
        """Close out an outage, matching any warning it raised."""
        if self._down_since is None:
            return
        down_for = time.time() - self._down_since
        if self._down_warned:
            _LOGGER.warning(
                "HomGar MQTT%s reconnected after %.0f minutes offline",
                self._label(),
                down_for / 60,
            )
        else:
            _LOGGER.debug(
                "HomGar MQTT%s reconnected after %.0fs offline", self._label(), down_for
            )
        self._down_since = None
        self._down_warned = False

    def _begin_session(self) -> int:
        """Retire every in-flight reconnect loop and return the new generation.

        Reconnect loops sleep for minutes between attempts, so asking them to
        stop is not enough — they have to notice. Comparing the generation a
        loop was started under against the current one lets a renewal or a
        shutdown retire it immediately, instead of having it wake up later and
        connect on top of whatever session replaced it.
        """
        with self._session_lock:
            self._session_generation += 1
            return self._session_generation

    def _session_is_current(self, generation: int) -> bool:
        return generation == self._session_generation and not self._shutdown_requested

    def _stop_client(self) -> None:
        """Tear down the live paho client, if any.

        ``loop_start()`` runs paho's own ``loop_forever``, which reconnects by
        itself after a drop. An attempt we have already given up on must be
        stopped explicitly or that hidden loop keeps dialling the broker in
        parallel with ``_reconnect_loop`` — two engines competing for the single
        connection the broker allows us.
        """
        with self._client_lock:
            client, self._client = self._client, None
        if client is None:
            return
        try:
            client.loop_stop()
        except Exception:
            _LOGGER.debug("HomGar MQTT loop_stop failed", exc_info=True)
        try:
            client.disconnect()
        except Exception:
            _LOGGER.debug("HomGar MQTT disconnect failed", exc_info=True)

    def connect(self, log_timeout: bool = True) -> bool:
        """Connect to MQTT broker."""
        try:
            self._begin_session()
            self._shutdown_requested = False
            self._connection_attempts += 1
            self._connect_client()
            return self._wait_for_connection(log_timeout=log_timeout)
        except Exception as e:
            _LOGGER.error("HomGar MQTT%s connect error: %s", self._label(), e, exc_info=True)
            return False

    def disconnect(self):
        """Disconnect from MQTT broker."""
        _LOGGER.info("HomGar MQTT%s disconnect requested", self._label())
        self._shutdown_requested = True
        self._begin_session()
        self._stop_client()

    def reconfigure(
        self,
        product_key: str,
        device_name: str,
        device_secret: str,
        mqtt_host: str,
        mqtt_port: int = 1883,
    ) -> bool:
        """Re-establish this session under freshly issued credentials.

        Renewal used to build a whole new HomGarMQTTClient every cycle, which is
        what made an overlap possible at all: two objects, each with its own
        reconnect loop, competing for the one connection the broker allows per
        observer identity — and subscribeStatus reissues the same identity.

        Instance churn also reset per-instance state every few minutes. The log
        rate limiter never reached its threshold, so a burst of drops was logged
        in full on every cycle, and the MQTT diagnostics surfaced on the hub
        device (messages_received, connection_attempts, uptime) went back to
        zero each renewal — they measured the last few minutes, not the account.

        Reusing the instance makes the overlap structurally impossible and
        leaves those counters meaningful.
        """
        _LOGGER.info(
            "HomGar MQTT%s re-subscribing with renewed credentials (host=%s:%d)",
            self._label(),
            mqtt_host,
            mqtt_port,
        )
        # Retire the current session before adopting the new identity, never
        # alongside it.
        self._shutdown_requested = True
        self._begin_session()
        self._stop_client()

        self._product_key = product_key
        self._device_name = device_name
        self._device_secret = device_secret
        self._mqtt_host = mqtt_host
        self._mqtt_port = mqtt_port
        self._topics = [
            t.format(product_key=product_key, device_name=device_name)
            for t in TOPICS_TEMPLATE
        ]
        self._renewals += 1
        # The caller reports a failed renewal in the entry's own terms; a second
        # timeout line from here would only duplicate it.
        return self.connect(log_timeout=False)

    def _build_client(self):
        """Build MQTT client instance with fresh timestamp credentials."""
        # Regenerate auth on every connect — securemode=2 timestamp must be fresh
        self._client_id, self._username, self._password = _build_aliyun_auth(
            self._product_key, self._device_name, self._device_secret
        )
        client = mqtt.Client(client_id=self._client_id, protocol=mqtt.MQTTv311)
        client.username_pw_set(self._username, self._password)
        client.on_connect = self._on_connect
        client.on_message = self._on_message
        client.on_disconnect = self._on_disconnect
        return client
    
    def _connect_client(self) -> None:
        """Connect MQTT client to broker."""
        self._connected = False
        self._stop_client()
        with self._client_lock:
            client = self._client = self._build_client()
        # Dial outside the lock: connect() blocks on the network, and holding
        # the lock across it stalls any concurrent teardown for the full timeout.
        _LOGGER.info("HomGar MQTT%s connecting to %s:%d", self._label(), self._mqtt_host, self._mqtt_port)
        client.connect(self._mqtt_host, self._mqtt_port, 60)
        client.loop_start()

    def _wait_for_connection(self, log_timeout: bool = True) -> bool:
        """Wait for MQTT connection to establish."""
        for i in range(20):
            if self._connected:
                _LOGGER.info(
                    "HomGar MQTT%s connection established after %d attempts", self._label(), i + 1)
                return True
            time.sleep(0.5)
        if log_timeout:
            _LOGGER.error("HomGar MQTT%s connection timeout after 10 seconds", self._label())
        return False
    
    def _is_live_client(self, client) -> bool:
        """Whether an event came from the client we currently consider ours.

        A retired paho client keeps its callbacks and can still emit connect,
        disconnect and message events while it winds down. Acting on those
        events let a superseded client flip _connected, start reconnect threads
        and log drops on behalf of a session it no longer belongs to.
        """
        return client is self._client

    def _on_connect(self, client, userdata, flags, rc):
        """Handle MQTT connection event."""
        if not self._is_live_client(client):
            _LOGGER.debug("HomGar MQTT%s ignoring connect from a retired client (rc=%s)", self._label(), rc)
            return
        if rc == 0:
            self._connected = True
            self._last_connect_time = time.time()
            for topic in self._topics:
                client.subscribe(topic, qos=0)
            self._note_session_restored()
            _LOGGER.info("HomGar MQTT%s connected successfully, subscribed to %d topics", self._label(), len(self._topics))
        else:
            _LOGGER.error("HomGar MQTT%s connect failed with rc=%s", self._label(), rc)
    
    def _on_disconnect(self, client, userdata, rc):
        """Handle MQTT disconnection event."""
        if not self._is_live_client(client):
            # Routine: this is how a client we retired signs off. It used to be
            # logged as an unexpected drop, which is where the stray "rc=0 -
            # will attempt reconnect" lines came from.
            _LOGGER.debug("HomGar MQTT%s retired client finished disconnecting (rc=%s)", self._label(), rc)
            return
        self._connected = False
        if self._shutdown_requested:
            _LOGGER.info("HomGar MQTT%s disconnected cleanly (shutdown requested)", self._label())
            return
        
        self._note_session_down(f"rc={rc}")
        if rc != 0:
            self._start_reconnect_thread()
    
    def _start_reconnect_thread(self) -> None:
        """Start background reconnection thread."""
        if self._shutdown_requested:
            return
        if self._reconnect_thread and self._reconnect_thread.is_alive():
            _LOGGER.debug("HomGar MQTT reconnect thread already running")
            return

        _LOGGER.info("HomGar MQTT%s starting reconnect thread", self._label())
        generation = self._session_generation
        self._reconnect_thread = threading.Thread(
            target=self._reconnect_loop, args=(generation,), daemon=True
        )
        self._reconnect_thread.start()

    def _reconnect_loop(self, generation: int):
        """Background reconnection loop for one session generation."""
        for attempt in range(1, 6):
            if not self._session_is_current(generation):
                _LOGGER.debug("HomGar MQTT%s reconnect cancelled (session superseded)", self._label())
                return

            delay = min(30 * (2 ** (attempt - 1)), 300)
            _LOGGER.debug(
                "HomGar MQTT%s reconnect attempt %d in %d seconds",
                self._label(),
                attempt,
                delay,
            )
            time.sleep(delay)

            # Re-check after the sleep. A renewal or an unload during those
            # minutes has already stood up (or torn down) a session, and
            # connecting now would evict it.
            if not self._session_is_current(generation):
                _LOGGER.debug("HomGar MQTT%s reconnect cancelled after backoff (session superseded)", self._label())
                return

            try:
                self._connect_client()
                if self._wait_for_connection(log_timeout=False):
                    _LOGGER.info("HomGar MQTT%s reconnected successfully on attempt %d", self._label(), attempt)
                    return
                # Close the attempt we just gave up on. Left running, its paho
                # loop keeps reconnecting on its own, so the next attempt would
                # be racing a client we thought we had abandoned.
                self._stop_client()
                raise RuntimeError("MQTT reconnect timed out")
            except Exception as e:
                self._stop_client()
                # A failed attempt is not itself news — _note_session_down
                # decides when the outage behind it has lasted long enough to be.
                self._note_session_down(f"reconnect attempt {attempt} failed: {e}")
        _LOGGER.warning(
            "HomGar MQTT%s reconnect exhausted after 5 attempts; "
            "the next credential renewal will re-establish the session",
            self._label(),
        )

    def _on_message(self, client, userdata, msg):
        """Handle incoming MQTT message."""
        if not self._is_live_client(client):
            _LOGGER.debug("HomGar MQTT%s dropping message from a retired client", self._label())
            return
        try:
            self._messages_received += 1
            self._last_message_time = time.time()
            
            _LOGGER.debug(
                "HomGar MQTT message received: topic=%s payload_len=%d total=%d",
                msg.topic,
                len(msg.payload),
                self._messages_received,
            )
            
            payload = json.loads(msg.payload.decode("utf-8", errors="replace"))
            _LOGGER.debug("HomGar MQTT parsed payload: %s", payload)
            
            param_str = payload.get("params", {}).get("param", "")
            if not param_str or not param_str.startswith("#P"):
                _LOGGER.debug("HomGar MQTT message missing #P prefix, ignoring")
                return
            
            # Parse message format: #P{timestamp}{uid}|{hub_mid}|{D01: {...}, D02: {...}}|...
            inner = param_str.strip("#")
            parts = inner.split("|", 1)
            if len(parts) < 2:
                _LOGGER.warning("HomGar MQTT message invalid format: %s", param_str[:100])
                return
            
            prefix_full = parts[0]
            last6, hub_mid_candidates = _extract_hub_mid_candidates(prefix_full)
            hub_mid = hub_mid_candidates[0]
            
            _LOGGER.debug(
                "HomGar MQTT hub MID extraction: prefix_last6=%s candidates=%s selected=%s",
                last6,
                hub_mid_candidates,
                hub_mid,
            )
            rest = parts[1]
            
            d_updates = _extract_device_updates(rest)
            if d_updates is None:
                if "{" not in rest:
                    _LOGGER.debug("HomGar MQTT ignoring non-device update fragment: %s", rest[:100])
                else:
                    _LOGGER.warning("HomGar MQTT failed to parse device updates: %s", rest[:100])
                return
            
            device_count = sum(
                1
                for key, val in d_updates.items()
                if isinstance(key, str)
                and (
                    key.startswith("D")
                    or (
                        key == "state"
                        and _looks_like_device_payload(
                            val.get("value", "") if isinstance(val, dict) else val
                        )
                    )
                )
            )
            _LOGGER.debug(
                "HomGar MQTT update for hub_mid=%s: %d device(s)",
                hub_mid,
                device_count,
            )
            
            # Process each device update (D01, D02, D03, D04, etc.) and WiFi
            # hub-as-device payloads carried in state.
            for key, val in d_updates.items():
                if not key.startswith("D") and key != "state":
                    continue
                
                raw_val = val.get("value", "") if isinstance(val, dict) else val
                if not _looks_like_device_payload(str(raw_val)):
                    continue
                
                _LOGGER.debug(
                    "HomGar MQTT device update: hub_mid=%s key=%s value=%s",
                    hub_mid,
                    key,
                    str(raw_val)[:100],
                )
                
                # Call callback with parsed data
                self._on_message_callback({
                    "hub_mid": hub_mid,
                    "hub_mid_candidates": hub_mid_candidates,
                    "device_key": key,
                    "payload": str(raw_val),
                    "hub_state": d_updates.get("state", {}).get("value") if isinstance(d_updates.get("state"), dict) else d_updates.get("state"),
                })
        
        except Exception as e:
            _LOGGER.error("HomGar MQTT message processing error: %s", e, exc_info=True)

    @property
    def connected(self) -> bool:
        """Live session state, readable without building a diagnostics dict."""
        return self._connected

    def get_diagnostics(self) -> dict:
        """Get MQTT diagnostic information."""
        uptime = time.time() - (self._last_connect_time or time.time())
        last_message_age = time.time() - (self._last_message_time or time.time())
        
        return {
            "connected": self._connected,
            "connection_attempts": self._connection_attempts,
            "renewals": self._renewals,
            "messages_received": self._messages_received,
            "messages_sent": self._messages_sent,
            "last_connect_time": self._last_connect_time,
            "last_message_time": self._last_message_time,
            "uptime_seconds": max(0, uptime),
            "last_message_age_seconds": last_message_age if self._last_message_time else None,
            "mqtt_host": self._mqtt_host,
            "mqtt_port": self._mqtt_port,
            "topics": self._topics,
        }

    def send_message(self, payload: dict) -> bool:
        """Send MQTT message and track diagnostics."""
        if not self._connected or not self._client:
            _LOGGER.warning("HomGar MQTT not connected, cannot send message")
            return False
        
        try:
            message = json.dumps(payload)
            prop_set_topic = next((t for t in self._topics if "property/set" in t), self._topics[0])
            result = self._client.publish(prop_set_topic, message, qos=0)
            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                self._messages_sent += 1
                _LOGGER.debug("HomGar MQTT message sent successfully (total: %d)", self._messages_sent)
                return True
            else:
                _LOGGER.error("HomGar MQTT send failed with rc=%s", result.rc)
                return False
        except Exception as e:
            _LOGGER.error("HomGar MQTT send error: %s", e, exc_info=True)
            return False
