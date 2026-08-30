"""Regression tests: exactly one paho client and one reconnect loop, always.

``loop_start()`` runs paho's own ``loop_forever``, which reconnects by itself
after a drop. The integration also runs ``_reconnect_loop``. Two engines, one
connection slot at the broker — and an attempt the integration had given up on
was simply abandoned, loop still running, still dialling. Retired clients also
kept their callbacks, so they went on flipping ``_connected``, starting
reconnect threads and logging drops for a session they no longer belonged to.

Reconnect loops compound it: they sleep up to five minutes between attempts, so
a loop could wake long after a renewal had stood up a new session and connect
straight over the top of it. Live logs show the result — overlapping
``Thread-N (_reconnect_loop)`` runs, each on its own attempt counter.

These tests pin the replacement contract: a given-up attempt is closed, events
from retired clients are ignored, and a loop stands down as soon as its session
generation is superseded — including mid-backoff.

Runs on the host (paho is stubbed) and in the ha-test container.
"""
from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path


def _find_repo_root() -> Path:
    for start in (Path(__file__).resolve().parent, Path.cwd(), Path("/config")):
        current = start
        while True:
            if (current / "custom_components" / "homgar" / "__init__.py").exists():
                return current
            if current.parent == current:
                break
            current = current.parent
    raise RuntimeError("Could not locate repository root containing custom_components/homgar")


ROOT = _find_repo_root()

PASS = 0
FAIL = 0


def check(name: str, condition: bool, detail: str = "") -> None:
    global PASS, FAIL
    if condition:
        print(f"  ✅ {name}")
        PASS += 1
    else:
        print(f"  ❌ {name}{': ' + detail if detail else ''}")
        FAIL += 1


class _FakePahoClient:
    """Minimal paho stand-in that records whether its network loop is running."""

    created: list["_FakePahoClient"] = []
    overlaps: list[int] = []
    connect_succeeds = False

    def __init__(self, client_id=None, protocol=None):
        self.client_id = client_id
        self.loop_running = False
        self.subscriptions: list[str] = []
        self.disconnect_calls = 0
        self.on_connect = None
        self.on_message = None
        self.on_disconnect = None
        _FakePahoClient.created.append(self)

    @classmethod
    def reset(cls, connect_succeeds: bool = False) -> None:
        cls.created = []
        cls.overlaps = []
        cls.connect_succeeds = connect_succeeds

    def username_pw_set(self, username, password):
        self.username = username

    def connect(self, host, port, keepalive):
        self.host, self.port = host, port
        # Dialling while a sibling loop is still running is the condition the
        # broker punishes: it evicts whichever connection it considers stale.
        siblings = [c for c in _FakePahoClient.created if c is not self and c.loop_running]
        if siblings:
            _FakePahoClient.overlaps.append(len(siblings))
        if _FakePahoClient.connect_succeeds and self.on_connect:
            self.on_connect(self, None, {}, 0)

    def loop_start(self):
        self.loop_running = True

    def loop_stop(self):
        self.loop_running = False

    def disconnect(self):
        self.disconnect_calls += 1

    def subscribe(self, topic, qos=0):
        self.subscriptions.append(topic)

    def publish(self, topic, payload, qos=0):
        return types.SimpleNamespace(rc=0)


_paho = types.ModuleType("paho")
_paho_mqtt = types.ModuleType("paho.mqtt")
_paho_client_mod = types.ModuleType("paho.mqtt.client")
_paho_client_mod.Client = _FakePahoClient
_paho_client_mod.MQTTv311 = 4
_paho_client_mod.MQTT_ERR_SUCCESS = 0
_paho.mqtt = _paho_mqtt
_paho_mqtt.client = _paho_client_mod
sys.modules["paho"] = _paho
sys.modules["paho.mqtt"] = _paho_mqtt
sys.modules["paho.mqtt.client"] = _paho_client_mod


def _load_module(module_name: str, relative_path: str):
    path = ROOT / relative_path
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load module from {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


mqtt_client = _load_module("homgar_mqtt_client_under_test", "custom_components/homgar/mqtt_client.py")


class _Clock:
    """Stands in for the time module so backoff sleeps cost nothing.

    ``on_sleep`` lets a test simulate something happening *during* a backoff
    window, which is exactly when a superseded loop used to wake up and connect
    over the top of its replacement.
    """

    def __init__(self, on_sleep=None):
        self.now = 1_000_000.0
        self.slept: list[float] = []
        self.on_sleep = on_sleep

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds
        if self.on_sleep:
            self.on_sleep(len(self.slept))

    def time(self):
        self.now += 0.01
        return self.now


def _build_client(on_sleep=None, connect_succeeds: bool = False):
    _FakePahoClient.reset(connect_succeeds)
    mqtt_client.time = _Clock(on_sleep=on_sleep)
    return mqtt_client.HomGarMQTTClient(
        product_key="pk",
        device_name="observer-device",
        device_secret="secret",
        mqtt_host="broker.example.com",
        on_message_callback=lambda data: None,
        mqtt_port=1883,
        entry_title="Test Account",
    )


def _test_given_up_attempts_are_closed():
    client = _build_client()
    generation = client._begin_session()

    client._reconnect_loop(generation)

    check(
        "every attempt built a client and none was abandoned mid-loop",
        len(_FakePahoClient.created) == 5,
        f"created={len(_FakePahoClient.created)}",
    )
    still_running = [c for c in _FakePahoClient.created if c.loop_running]
    check(
        "no paho loop is left running after the attempts are given up",
        still_running == [],
        f"{len(still_running)} client(s) still looping",
    )
    check(
        "each abandoned client was also told to disconnect",
        all(c.disconnect_calls >= 1 for c in _FakePahoClient.created),
    )


def _test_superseded_loop_stands_down_before_dialling():
    client = _build_client()
    stale = client._begin_session()
    client._begin_session()  # a renewal established a new session

    client._reconnect_loop(stale)

    check(
        "a loop whose generation was superseded never touches the broker",
        _FakePahoClient.created == [],
        f"created={len(_FakePahoClient.created)}",
    )


def _test_loop_stands_down_when_superseded_mid_backoff():
    """The dangerous window: the loop is asleep when a renewal takes over."""
    holder: dict = {}

    def _supersede_during_first_sleep(sleep_count):
        if sleep_count == 1:
            holder["client"]._begin_session()

    client = _build_client(on_sleep=_supersede_during_first_sleep)
    holder["client"] = client
    stale = client._begin_session()

    client._reconnect_loop(stale)

    check(
        "a loop superseded while sleeping does not connect on wake",
        _FakePahoClient.created == [],
        f"created={len(_FakePahoClient.created)}",
    )
    check(
        "it gives up immediately rather than burning the whole backoff table",
        len(mqtt_client.time.slept) == 1,
        f"slept={mqtt_client.time.slept!r}",
    )


def _test_shutdown_stops_the_loop():
    client = _build_client()
    generation = client._begin_session()
    client._shutdown_requested = True

    client._reconnect_loop(generation)

    check(
        "a shut-down client does not reconnect",
        _FakePahoClient.created == [],
        f"created={len(_FakePahoClient.created)}",
    )


def _test_retired_clients_cannot_speak_for_the_session():
    client = _build_client(connect_succeeds=True)
    client.connect()
    retired = _FakePahoClient.created[-1]
    check("the session is connected to start with", client.connected is True)

    client._stop_client()
    client._connected = True  # pretend a replacement session is live

    client._on_disconnect(retired, None, 7)
    check(
        "a retired client's drop does not take the live session down",
        client._connected is True,
    )
    check(
        "a retired client's drop does not start a reconnect thread",
        client._reconnect_thread is None,
        f"thread={client._reconnect_thread!r}",
    )

    delivered: list = []
    client._on_message_callback = delivered.append
    msg = types.SimpleNamespace(topic="t", payload=b'{"params": {"param": "#P1|1|{}"}}')
    client._on_message(retired, None, msg)
    check("a retired client's messages are dropped", delivered == [], f"got {delivered!r}")

    before = client._messages_received
    check("and are not counted in diagnostics", before == 0, f"got {before}")


def _test_reconnect_retires_the_previous_client():
    client = _build_client()
    client._connect_client()
    first = _FakePahoClient.created[-1]
    client._connect_client()

    check("a second dial builds a second client", len(_FakePahoClient.created) == 2)
    check("the previous client's loop is stopped", first.loop_running is False)
    check("the previous client is disconnected", first.disconnect_calls >= 1)
    check(
        "only the newest client is live",
        client._client is _FakePahoClient.created[-1],
    )


def _test_disconnect_leaves_nothing_running():
    client = _build_client(connect_succeeds=True)
    client.connect()

    client.disconnect()

    check(
        "disconnect stops every paho loop",
        [c for c in _FakePahoClient.created if c.loop_running] == [],
    )
    check("disconnect clears the live client", client._client is None)
    check("disconnect marks the session shut down", client._shutdown_requested is True)
    check(
        "and retires the generation so no loop can revive it",
        not client._session_is_current(client._session_generation),
    )


def _test_reconfigure_swaps_identity_without_overlapping():
    client = _build_client(connect_succeeds=True)
    client.connect()
    client._messages_received = 17
    client._messages_sent = 4

    ok = client.reconfigure("pk2", "observer-2", "secret-2", "broker2.example.com", 8883)
    diagnostics = client.get_diagnostics()

    check("reconfigure re-establishes the session", ok is True)
    check(
        "the previous session is retired before the renewed one dials",
        _FakePahoClient.overlaps == [],
        f"overlaps={_FakePahoClient.overlaps!r}",
    )
    check(
        "exactly one paho loop is live afterwards",
        len([c for c in _FakePahoClient.created if c.loop_running]) == 1,
    )
    check(
        "topics follow the renewed identity",
        all("observer-2" in t and "pk2" in t for t in client._topics),
        f"topics={client._topics!r}",
    )
    check(
        "the renewed broker address is adopted",
        (client._mqtt_host, client._mqtt_port) == ("broker2.example.com", 8883),
        f"got {(client._mqtt_host, client._mqtt_port)!r}",
    )
    check(
        "diagnostics counters survive the renewal",
        (diagnostics["messages_received"], diagnostics["messages_sent"]) == (17, 4),
        f"got {(diagnostics['messages_received'], diagnostics['messages_sent'])!r}",
    )
    check("renewals are counted", diagnostics["renewals"] == 1, f"got {diagnostics['renewals']!r}")


def _test_reconfigure_retires_an_in_flight_reconnect_loop():
    """A reconnect loop running when a renewal lands must not survive it."""
    client = _build_client()
    stale = client._begin_session()

    client.reconfigure("pk2", "observer-2", "secret-2", "broker2.example.com", 1883)

    check(
        "the loop's generation is superseded by the renewal",
        not client._session_is_current(stale),
    )
    created_before = len(_FakePahoClient.created)
    client._reconnect_loop(stale)
    check(
        "so it stands down instead of dialling over the renewed session",
        len(_FakePahoClient.created) == created_before,
        f"created {len(_FakePahoClient.created) - created_before} more",
    )


class _CapturedLogs:
    """Collects records emitted by the module under test, by level."""

    def __init__(self):
        self.records: list[tuple[int, str]] = []

    def __enter__(self):
        import logging

        self._handler = logging.Handler()
        self._handler.emit = lambda record: self.records.append(
            (record.levelno, record.getMessage())
        )
        self._logger = mqtt_client._LOGGER
        self._previous_level = self._logger.level
        self._logger.setLevel(logging.DEBUG)
        self._logger.addHandler(self._handler)
        return self

    def __exit__(self, *exc):
        self._logger.removeHandler(self._handler)
        self._logger.setLevel(self._previous_level)
        return False

    def at_or_above(self, level: int) -> list[str]:
        return [msg for lvl, msg in self.records if lvl >= level]


def _test_a_recovering_flap_stays_out_of_the_log():
    """The common case: drops that the reconnect machinery absorbs in seconds."""
    import logging

    client = _build_client(connect_succeeds=True)
    client.connect()
    live = client._client
    # Drive the logging policy directly; a real background reconnect would race
    # the assertions and reset the outage state under them.
    client._start_reconnect_thread = lambda: None

    with _CapturedLogs() as logs:
        for _ in range(20):
            client._on_disconnect(live, None, 7)
            client._note_session_restored()

        noisy = logs.at_or_above(logging.WARNING)

    check(
        "twenty drop-and-recover cycles produce no warnings",
        noisy == [],
        f"got {noisy[:3]!r}",
    )


def _test_a_persistent_outage_is_reported_once_and_closed_out():
    import logging

    client = _build_client(connect_succeeds=True)
    client.connect()
    live = client._client
    client._start_reconnect_thread = lambda: None

    with _CapturedLogs() as logs:
        client._on_disconnect(live, None, 7)
        check(
            "the first drop is not yet worth a warning",
            logs.at_or_above(logging.WARNING) == [],
            f"got {logs.at_or_above(logging.WARNING)!r}",
        )

        # Push past the threshold and keep dropping.
        client._down_since -= mqtt_client._DOWN_WARNING_AFTER_SECONDS + 1
        for _ in range(10):
            client._on_disconnect(live, None, 7)

        warned = logs.at_or_above(logging.WARNING)
        check(
            "a sustained outage warns exactly once, however many drops follow",
            len(warned) == 1,
            f"got {len(warned)}: {warned!r}",
        )
        check(
            "the warning says how long it has been down",
            warned and "offline for" in warned[0],
            f"got {warned[0] if warned else None!r}",
        )

        client._note_session_restored()
        recovered = logs.at_or_above(logging.WARNING)[1:]
        check(
            "recovery is reported at the same level, so the pair is legible",
            len(recovered) == 1 and "reconnected after" in recovered[0],
            f"got {recovered!r}",
        )

    check("the outage state is cleared on recovery", client._down_since is None)
    check("so a later outage can warn again", client._down_warned is False)


def _test_reconnect_attempts_do_not_each_warn():
    import logging

    client = _build_client()
    generation = client._begin_session()

    with _CapturedLogs() as logs:
        client._reconnect_loop(generation)
        warned = logs.at_or_above(logging.WARNING)

    # The five attempts span ~12 minutes of simulated backoff, so the outage
    # does cross the threshold — but that is one warning, plus the exhaustion
    # notice, not one per attempt.
    check(
        "five failed attempts do not produce five warnings",
        len(warned) == 2,
        f"got {len(warned)}: {warned!r}",
    )
    check(
        "the last word is that a renewal will retry, not a bare error",
        warned and "renewal will re-establish" in warned[-1],
        f"got {warned[-1] if warned else None!r}",
    )


def main() -> int:
    print("\n🧪 MQTT reconnect lifecycle regression tests")
    _test_given_up_attempts_are_closed()
    _test_superseded_loop_stands_down_before_dialling()
    _test_loop_stands_down_when_superseded_mid_backoff()
    _test_shutdown_stops_the_loop()
    _test_retired_clients_cannot_speak_for_the_session()
    _test_reconnect_retires_the_previous_client()
    _test_disconnect_leaves_nothing_running()
    _test_reconfigure_swaps_identity_without_overlapping()
    _test_reconfigure_retires_an_in_flight_reconnect_loop()
    _test_a_recovering_flap_stays_out_of_the_log()
    _test_a_persistent_outage_is_reported_once_and_closed_out()
    _test_reconnect_attempts_do_not_each_warn()
    print(f"\n{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
