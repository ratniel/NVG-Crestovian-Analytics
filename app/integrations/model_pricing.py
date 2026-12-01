"""Provider prices used to reserve model request costs."""
from decimal import Decimal


OPENROUTER_PRICING_SOURCE = 'https://openrouter.ai/deepseek/deepseek-v4.1-flash-1017'
OPENROUTER_FREE_PRICING_SOURCE = 'https://openrouter.ai/collections/free-models'
GOOGLE_PRICING_SOURCE = 'https://ai.google.dev/gemini-api/docs/pricing'
GOOGLE_ENDPOINT = 'https://generativelanguage.googleapis.com/v1beta/openai'
OPENROUTER_ENDPOINT = 'https://openrouter.ai/api/v1'

MODEL_PRICES_PER_MILLION_TOKENS = {
    (OPENROUTER_ENDPOINT, 'deepseek/deepseek-v4.1-flash-1017'): (Decimal('0.60'), Decimal('2.40'), OPENROUTER_PRICING_SOURCE),
    (GOOGLE_ENDPOINT, 'gemma-4-31b-it'): (Decimal('0'), Decimal('0'), GOOGLE_PRICING_SOURCE),
    (GOOGLE_ENDPOINT, 'gemma-4-26b-a4b-it'): (Decimal('0'), Decimal('0'), GOOGLE_PRICING_SOURCE),
}


def is_free_openrouter_model(model):
    return model == 'openrouter/free' or model.endswith(':free')


def prices_for_model(model, base_url):
    endpoint = base_url.rstrip('/')
    if endpoint == OPENROUTER_ENDPOINT and is_free_openrouter_model(model):
        return Decimal('0'), Decimal('0'), OPENROUTER_FREE_PRICING_SOURCE
    return MODEL_PRICES_PER_MILLION_TOKENS.get((endpoint, model))
