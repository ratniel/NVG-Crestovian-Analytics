from datetime import datetime, timedelta, timezone

import pytest

from app.domain.models import ActionTarget, PipelineEvent
from app.integrations.catalog import pipeline_for_dag
from app.integrations.history import history_evidence


def event(target=None):
    return PipelineEvent(
        event_id='event-1',
        pipeline_id='pl_crm_sync',
        pipeline_type='batch_etl',
        timestamp=datetime(2026, 12, 1, 12, tzinfo=timezone.utc),
        status='failed',
        target=target,
    )


def target():
    return ActionTarget(
        airflow_instance='local',
        dag_id='crm_sync',
        run_id='run-current',
        task_id='extract',
        observed_try_number=2,
    )


@pytest.mark.asyncio
async def test_live_history_is_as_of_failure_and_limited_to_seven_completed_runs():
    as_of = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    rows = [
        {
            'dag_run_id': f'run-{index}',
            'state': 'success',
            'end_date': (as_of - timedelta(hours=index + 1)).isoformat(),
        }
        for index in range(9)
    ]
    rows.append({'dag_run_id': 'future', 'state': 'success', 'end_date': (as_of + timedelta(hours=1)).isoformat()})

    class Backend:
        def run_history(self, selected):
            assert selected == target()
            return rows

    result = await history_evidence(event(target()), Backend())

    assert result['available'] is True
    assert len(result['data']) == 7
    assert 'future' not in {run['run_id'] for run in result['data']}
    assert result['data'][0]['run_id'] == 'run-0'


@pytest.mark.asyncio
async def test_unavailable_live_history_stays_distinct_from_empty_history():
    result = await history_evidence(event(target()), None)

    assert result['available'] is False
    assert result['data'] == []
    assert result['source'] == 'airflow:dag_run_history'
    assert result['reason'] == 'Live run history is unavailable'


def test_catalog_keeps_the_exceptional_market_feed_mapping():
    assert pipeline_for_dag('market_feed_legacy') == 'pl_market_feed'
