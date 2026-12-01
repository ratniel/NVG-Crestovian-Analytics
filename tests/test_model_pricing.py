from decimal import Decimal

import pytest

from app.agent_runtime import ModelSettings
from app.llm_client import reported_cost, request_options
from app.model_pricing import prices_for_model
from app.worker import BudgetExceeded


def test_deepseek_v4_1_flash_1017_has_openrouter_reservation_ceiling():
    assert prices_for_model('deepseek/deepseek-v4.1-flash-1017', 'https://openrouter.ai/api/v1') == (
        Decimal('0.60'),
        Decimal('2.40'),
        'https://openrouter.ai/deepseek/deepseek-v4.1-flash-1017',
    )


def test_gemma_has_google_prices():
    assert prices_for_model('gemma-4-31b-it', 'https://generativelanguage.googleapis.com/v1beta/openai') == (
        Decimal('0'),
        Decimal('0'),
        'https://ai.google.dev/gemini-api/docs/pricing',
    )


def test_openrouter_gemma_free_variant_has_zero_cost():
    assert prices_for_model('google/gemma-4-31b-it:free', 'https://openrouter.ai/api/v1') == (
        Decimal('0'),
        Decimal('0'),
        'https://openrouter.ai/collections/free-models',
    )


def test_any_openrouter_model_free_variant_has_zero_cost():
    assert prices_for_model('baidu/ernie-5.5-flash-preview:free', 'https://openrouter.ai/api/v1') == (
        Decimal('0'),
        Decimal('0'),
        'https://openrouter.ai/collections/free-models',
    )


def test_unknown_model_has_no_builtin_token_prices():
    assert prices_for_model('unpriced-model', 'https://openrouter.ai/api/v1') is None


def test_configured_price_overrides_take_precedence_over_the_builtin_map():
    settings = ModelSettings(
        model='deepseek/deepseek-v4.1-flash-1017',
        input_price=Decimal('0.15'),
        output_price=Decimal('0.60'),
        price_source='https://example.com/pricing',
    )

    assert settings.prices() == (
        Decimal('0.15'),
        Decimal('0.60'),
        'https://example.com/pricing',
    )


def test_partial_price_override_does_not_silently_use_builtin_prices():
    settings = ModelSettings(input_price=Decimal('0.15'))

    with pytest.raises(BudgetExceeded, match='require input price'):
        settings.prices()


def test_other_openai_compatible_provider_needs_explicit_prices():
    settings = ModelSettings(
        base_url='https://api.example.com/v1',
        model='custom-model',
    )
    with pytest.raises(BudgetExceeded, match='pricing is missing'):
        settings.prices()


def test_other_openai_compatible_provider_works_with_explicit_prices():
    settings = ModelSettings(
        base_url='https://api.example.com/v1',
        model='custom-model',
        input_price=Decimal('0.10'),
        output_price=Decimal('0.20'),
        price_source='https://api.example.com/pricing',
    )
    assert settings.prices() == (
        Decimal('0.10'),
        Decimal('0.20'),
        'https://api.example.com/pricing',
    )


def test_openrouter_request_uses_a_price_ceiling_and_requires_tool_support():
    assert request_options(ModelSettings()) == {
        'provider': {
            'max_price': {'prompt': 0.60, 'completion': 2.40},
        },
    }


def test_openrouter_free_model_requires_zero_price_routing():
    settings = ModelSettings(model='google/gemma-4-31b-it:free')
    assert request_options(settings) == {
        'provider': {
            'max_price': {'prompt': 0, 'completion': 0},
        },
    }


def test_google_request_uses_its_openai_compatible_endpoint_without_router_options():
    settings = ModelSettings(
        base_url='https://generativelanguage.googleapis.com/v1beta/openai',
        model='gemma-4-31b-it',
    )
    assert request_options(settings) == {}


def test_openrouter_uses_reported_cost_and_rounds_up_to_ledger_precision():
    assert reported_cost(ModelSettings(), {'cost': 0.001946446}) == Decimal('0.00194645')


@pytest.mark.parametrize('usage', [
    {'cost': -0.1},
    {'cost': '0.25'},
    {'cost': float('nan')},
    {},
])
def test_invalid_or_missing_openrouter_cost_uses_token_price_fallback(usage):
    assert reported_cost(ModelSettings(), usage) is None


def test_non_openrouter_provider_cost_is_not_treated_as_openrouter_cost():
    settings = ModelSettings(
        base_url='https://api.example.com/v1',
        model='custom-model',
        input_price=Decimal('0.10'),
        output_price=Decimal('0.20'),
        price_source='https://api.example.com/pricing',
    )
    assert reported_cost(settings, {'cost': 0.25}) is None


def test_free_router_has_zero_price_and_zero_price_routing():
    settings = ModelSettings(model="openrouter/free")
    assert settings.prices()[:2] == (Decimal("0"), Decimal("0"))
    assert request_options(settings)["provider"]["max_price"] == {"prompt": 0, "completion": 0}
