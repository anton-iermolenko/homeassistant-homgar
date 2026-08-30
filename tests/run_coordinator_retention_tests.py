"""Regression test: the coordinator retains last-good hub status on a transient
fetch failure instead of blanking it.

Issue #82: when an individual getDeviceStatus call fails (e.g. an exhausted 503
after retries), the coordinator substituted an empty status list, which made
every entity on that hub flip Unavailable for a poll cycle. It should instead
reuse the previous poll's status for that hub so entities hold their last-good
values through a passing cloud blip.

Runs in the ha-test container against the deployed integration at /config.
"""
import sys

sys.path.insert(0, "/config")

from custom_components.homgar.coordinator import (  # noqa: E402
    _hubs_missing_status,
    _status_on_fetch_failure,
    _MAX_STALE_STATUS_POLLS,
)

PASS = 0
FAIL = 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        print(f"  ✅ {name}"); PASS += 1
    else:
        print(f"  ❌ {name}{': ' + detail if detail else ''}"); FAIL += 1


MAX = _MAX_STALE_STATUS_POLLS
prior = {"subDeviceStatus": [{"id": "D5", "value": "1,-55,1;0,124,0,0,0,0"}]}

# A brief blip (first few consecutive misses) retains the prior reading verbatim
# so entities hold last-good values instead of flicking Unavailable.
check(
    "retains prior status on the first miss",
    _status_on_fetch_failure(prior, 1, MAX) == prior,
    f"got {_status_on_fetch_failure(prior, 1, MAX)!r}",
)
check(
    "still retains at the miss threshold",
    _status_on_fetch_failure(prior, MAX, MAX) == prior,
    f"got {_status_on_fetch_failure(prior, MAX, MAX)!r}",
)

# A persistent outage must eventually stop masking the problem: once the misses
# exceed the cap, blank the hub so its entities go Unavailable (a visible signal)
# rather than showing stale "watering" state forever.
check(
    "blanks once misses exceed the cap",
    _status_on_fetch_failure(prior, MAX + 1, MAX) == {"subDeviceStatus": []},
    f"got {_status_on_fetch_failure(prior, MAX + 1, MAX)!r}",
)

# No prior reading (first poll, or never succeeded) -> empty, not a crash.
check(
    "falls back to empty status when there is no prior reading",
    _status_on_fetch_failure(None, 1, MAX) == {"subDeviceStatus": []},
    f"got {_status_on_fetch_failure(None, 1, MAX)!r}",
)

# A prior status that itself was empty must not masquerade as good data.
check(
    "an empty prior status stays empty",
    _status_on_fetch_failure({"subDeviceStatus": []}, 1, MAX) == {"subDeviceStatus": []},
    f"got {_status_on_fetch_failure({'subDeviceStatus': []}, 1, MAX)!r}",
)

check("cap is a sane bounded number of polls (2-30)", 2 <= MAX <= 30, f"MAX={MAX}")

# A multipleDeviceStatus batch is not guaranteed to answer for every requested
# device, and a partial answer is still a success — so the hubs it skipped never
# reached the individual-call fallback above and were blanked for the cycle,
# with none of the retention protection. They must be identified and re-fetched.
HUBS = [{"mid": 1}, {"mid": 2}, {"mid": 3}]

check(
    "a fully answered batch leaves nothing to re-fetch",
    _hubs_missing_status(HUBS, {1: {}, 2: {}, 3: {}}) == [],
    f"got {_hubs_missing_status(HUBS, {1: {}, 2: {}, 3: {}})!r}",
)
check(
    "hubs omitted from the batch are reported",
    _hubs_missing_status(HUBS, {1: {}}) == [{"mid": 2}, {"mid": 3}],
    f"got {_hubs_missing_status(HUBS, {1: {}})!r}",
)
check(
    "an empty batch reports every hub",
    _hubs_missing_status(HUBS, {}) == HUBS,
    f"got {_hubs_missing_status(HUBS, {})!r}",
)
# mid arrives as an int in the request device list but can come back as a str in
# the response; comparing them raw would re-fetch every hub on every poll.
check(
    "a str mid in the response matches an int mid on the hub",
    _hubs_missing_status(HUBS, {"1": {}, "2": {}, "3": {}}) == [],
    f"got {_hubs_missing_status(HUBS, {'1': {}, '2': {}, '3': {}})!r}",
)
check(
    "no hubs means nothing to re-fetch",
    _hubs_missing_status([], {}) == [],
)

print(f"\n{PASS} passed, {FAIL} failed")
sys.exit(1 if FAIL else 0)
