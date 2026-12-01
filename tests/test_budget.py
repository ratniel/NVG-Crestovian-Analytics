from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4
import os

import pytest

from app.store import Store
from app.worker import BudgetExceeded, Worker


@pytest.fixture
def worker():
    store = Store(os.getenv('TEST_DATABASE_URL', 'postgresql://airflow:airflow@localhost:5432/airflow'), schema='test_budget_' + uuid4().hex)
    store.initialize()
    yield Worker(store)
    store.drop_schema()


def test_concurrent_agents_cannot_reserve_more_than_three_dollars(worker):
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    def reserve(index):
        try:
            return worker.reserve_model_call(str(index), 'incident', 'triage' if index % 2 else 'resolve', Decimal('1.00'), now=now)
        except BudgetExceeded:
            return None
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(reserve, range(8)))
    assert sum(result is not None for result in results) == 3
    assert worker.model_budget(now=now)['available'] == Decimal('0.00')


def test_unknown_usage_keeps_reservation_until_charge_is_known(worker):
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    reservation = worker.reserve_model_call('unknown', 'incident', 'triage', Decimal('2.00'), now=now)
    worker.settle_model_call('unknown', usage={'provider_response': 'lost'})
    assert worker.model_budget(now=now)['available'] == Decimal('1.00')
    restored = Worker(worker.store)
    assert restored.reserve_model_call('unknown', 'incident', 'triage', Decimal('2.00'), now=now)['new_reservation'] is False
    restored.settle_model_call('unknown', Decimal('0.25'), usage={'input_tokens': 10, 'output_tokens': 5})
    assert restored.model_budget(now=now)['available'] == Decimal('2.75')
    restored.settle_model_call('unknown', Decimal('0.25'))
    assert restored.model_budget(now=now)['available'] == Decimal('2.75')


def test_budget_uses_utc_day_and_settlement_keeps_original_day(worker):
    from datetime import timedelta
    near_midnight = datetime(2026, 11, 30, 23, 59, tzinfo=timezone.utc)
    worker.reserve_model_call('old', 'incident', 'resolve', Decimal('3'), now=near_midnight)
    next_day = near_midnight + timedelta(minutes=2)
    assert worker.model_budget(now=next_day)['available'] == Decimal('3')
    worker.reserve_model_call('new', 'incident', 'triage', Decimal('3'), now=next_day)
    worker.settle_model_call('old', Decimal('1'))
    assert worker.model_budget(now=near_midnight)['available'] == Decimal('2')
    assert worker.model_budget(now=next_day)['available'] == Decimal('0')


def test_model_call_records_the_request_time(worker):
    requested_at = datetime(2026, 11, 30, 16, 41, 12, tzinfo=timezone.utc)
    reservation = worker.reserve_model_call('timed', 'incident', 'triage', Decimal('1.00'), now=requested_at)
    stored_call = worker.model_calls('incident')[0]
    assert reservation['requested_at'] == requested_at.isoformat()
    assert stored_call['requested_at'] == requested_at.isoformat()


def test_missing_price_blocks_provider_call(worker):
    with pytest.raises(BudgetExceeded, match='pricing'):
        worker.reserve_model_call('missing', 'incident', 'triage', None)
