"""Concurrency and lifecycle tests for src/common/subscription_manager.py."""

import threading
from unittest.mock import Mock, patch

import pytest
from redis.exceptions import RedisError

from src.common.subscription_manager import SubscriptionManager


@pytest.fixture(autouse=True)
def reset_subscriptions():
    SubscriptionManager.reset()
    yield
    SubscriptionManager.reset()


class _ObservingLock:
    """Lock wrapper that records an invariant each time the lock is released."""

    def __init__(self, on_release):
        self._lock = threading.Lock()
        self._on_release = on_release

    def __enter__(self):
        self._lock.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            self._on_release()
        finally:
            self._lock.release()
        return False


def test_read_messages_racing_with_unsubscribe_does_not_read_closed_pubsub():
    redis_client = Mock()
    pubsub = Mock()
    redis_client.pubsub.return_value = pubsub

    sub_id = SubscriptionManager.subscribe(redis_client, "events")["subscription_id"]
    subscription = SubscriptionManager._subscriptions[sub_id]

    fetched = threading.Event()
    proceed = threading.Event()
    original_get = SubscriptionManager._get

    def delayed_get(sid: str):
        sub = original_get(sid)
        fetched.set()
        assert proceed.wait(timeout=5)
        return sub

    errors: list[BaseException] = []

    def reader():
        try:
            SubscriptionManager.read_messages(sub_id, timeout_ms=0, max_messages=5)
        except BaseException as exc:
            errors.append(exc)

    with patch.object(SubscriptionManager, "_get", side_effect=delayed_get):
        thread = threading.Thread(target=reader)
        thread.start()
        assert fetched.wait(timeout=5)

        SubscriptionManager.unsubscribe(sub_id)
        proceed.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], KeyError)
    pubsub.get_message.assert_not_called()
    assert subscription.closed is True


def test_read_messages_racing_with_reset_does_not_read_closed_pubsub():
    redis_client = Mock()
    pubsub = Mock()
    redis_client.pubsub.return_value = pubsub

    sub_id = SubscriptionManager.subscribe(redis_client, "events")["subscription_id"]

    fetched = threading.Event()
    proceed = threading.Event()
    original_get = SubscriptionManager._get

    def delayed_get(sid: str):
        sub = original_get(sid)
        fetched.set()
        assert proceed.wait(timeout=5)
        return sub

    errors: list[BaseException] = []

    def reader():
        try:
            SubscriptionManager.read_messages(sub_id, timeout_ms=0, max_messages=5)
        except BaseException as exc:
            errors.append(exc)

    with patch.object(SubscriptionManager, "_get", side_effect=delayed_get):
        thread = threading.Thread(target=reader)
        thread.start()
        assert fetched.wait(timeout=5)

        SubscriptionManager.reset()
        proceed.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], KeyError)
    pubsub.get_message.assert_not_called()


def test_failed_stale_close_does_not_resurrect_subscription_after_reset():
    redis_client = Mock()
    stale_pubsub = Mock()
    fresh_pubsub = Mock()
    redis_client.pubsub.side_effect = [stale_pubsub, fresh_pubsub]

    def close_during_reset():
        SubscriptionManager.reset()
        raise RedisError("close failed")

    stale_pubsub.close.side_effect = close_during_reset

    with patch.object(SubscriptionManager, "STALE_SUBSCRIPTION_TTL_SECONDS", 60):
        stale = SubscriptionManager.subscribe(redis_client, "stale_channel")
        stale_id = stale["subscription_id"]
        SubscriptionManager._subscriptions[stale_id].last_accessed_at = 0

        fresh = SubscriptionManager.subscribe(redis_client, "fresh_channel")
        fresh_id = fresh["subscription_id"]

    assert stale_id not in SubscriptionManager._subscriptions
    assert list(SubscriptionManager._subscriptions.keys()) == [fresh_id]
    assert SubscriptionManager._stale_slots_reserved == 0


def test_failed_stale_close_reinsert_and_slot_release_are_atomic():
    from src.common.subscription_manager import SubscriptionLimitExceededError

    redis_client = Mock()
    stale_pubsub = Mock()
    fresh_pubsub = Mock()
    stale_pubsub.close.side_effect = RedisError("close failed")
    redis_client.pubsub.side_effect = [stale_pubsub, fresh_pubsub]

    stale_id = SubscriptionManager.subscribe(redis_client, "stale_channel")[
        "subscription_id"
    ]
    SubscriptionManager._subscriptions[stale_id].last_accessed_at = 0

    observed_totals: list[int] = []

    def record_total():
        observed_totals.append(
            len(SubscriptionManager._subscriptions)
            + SubscriptionManager._stale_slots_reserved
        )

    with (
        patch.object(SubscriptionManager, "MAX_ACTIVE_SUBSCRIPTIONS", 1),
        patch.object(SubscriptionManager, "STALE_SUBSCRIPTION_TTL_SECONDS", 60),
        patch.object(SubscriptionManager, "_lock", _ObservingLock(record_total)),
    ):
        with pytest.raises(SubscriptionLimitExceededError):
            SubscriptionManager.subscribe(redis_client, "fresh_channel")

    # Every critical section must preserve the active count (1) without a
    # double-counting window where the failed subscription is counted in both
    # _subscriptions and _stale_slots_reserved.
    assert observed_totals
    assert max(observed_totals) == 1
    assert stale_id in SubscriptionManager._subscriptions
    assert SubscriptionManager._stale_slots_reserved == 0
