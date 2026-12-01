import os
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_UP

from app.config import (
    MODEL_INPUT_BYTE_LIMIT,
    MODEL_OUTPUT_TOKEN_LIMIT,
    RESOLUTION_READ_LIMIT,
    RESOLUTION_REQUEST_LIMIT,
)
from app.integrations.model_pricing import is_free_openrouter_model, prices_for_model
from app.storage.worker import BudgetExceeded


OPENROUTER_ENDPOINT = 'https://openrouter.ai/api/v1'
GOOGLE_ENDPOINT = 'https://generativelanguage.googleapis.com/v1beta/openai'
OPENROUTER_MAX_PRICE = {'prompt': 0.60, 'completion': 2.40}
OPENROUTER_FREE_MAX_PRICE = {'prompt': 0, 'completion': 0}


@dataclass(frozen=True)
class ModelSettings:
    api_key: str = field(default='', repr=False)
    base_url: str = OPENROUTER_ENDPOINT
    model: str = 'deepseek/deepseek-v4.1-flash-1017'
    max_output_tokens: int = MODEL_OUTPUT_TOKEN_LIMIT
    max_input_bytes: int = MODEL_INPUT_BYTE_LIMIT
    model_limit: int = RESOLUTION_REQUEST_LIMIT
    tool_limit: int = RESOLUTION_READ_LIMIT
    timeout: int = 120
    input_price: Decimal | None = None
    output_price: Decimal | None = None
    price_source: str | None = None
    resolver_url: str | None = None

    def __post_init__(self):
        if not 1 <= self.max_output_tokens <= 2048 or not 1 <= self.max_input_bytes <= 24000:
            raise ValueError('Model input and output limits exceed the approved bounds')
        if not 1 <= self.model_limit <= RESOLUTION_REQUEST_LIMIT or not 1 <= self.tool_limit <= RESOLUTION_READ_LIMIT or not 1 <= self.timeout <= 120:
            raise ValueError('Investigation limits exceed the approved bounds')

    @classmethod
    def from_env(cls):
        input_price = os.getenv('LLM_INPUT_PRICE_PER_MILLION')
        output_price = os.getenv('LLM_OUTPUT_PRICE_PER_MILLION')
        return cls(
            api_key=os.getenv('LLM_API_KEY', ''),
            base_url=os.getenv('LLM_BASE_URL') or cls.base_url,
            model=os.getenv('LLM_MODEL') or cls.model,
            model_limit=RESOLUTION_REQUEST_LIMIT,
            tool_limit=int(os.getenv('RESOLUTION_READ_LIMIT', str(RESOLUTION_READ_LIMIT))),
            timeout=int(os.getenv('INVESTIGATION_TIMEOUT', '120')),
            input_price=Decimal(input_price) if input_price else None,
            output_price=Decimal(output_price) if output_price else None,
            price_source=os.getenv('LLM_PRICE_SOURCE') or None,
            resolver_url=os.getenv('RESOLUTION_SERVICE_URL'),
        )

    def prices(self):
        overrides = (self.input_price, self.output_price, self.price_source)
        if any(value is not None for value in overrides):
            if self.input_price is None or self.output_price is None or not self.price_source:
                raise BudgetExceeded('Model pricing overrides require input price, output price, and price source')
            for amount in (self.input_price, self.output_price):
                if not amount.is_finite() or amount < 0:
                    raise BudgetExceeded('Model pricing is invalid')
            return self.input_price, self.output_price, self.price_source
        prices = prices_for_model(self.model, self.base_url)
        if prices is not None:
            return prices
        raise BudgetExceeded('Model pricing is missing for the configured provider and model')


def request_headers(settings):
    """Build provider headers without exposing the credential in trace data."""
    if not settings.api_key:
        raise BudgetExceeded('The model provider API key is missing')
    return {'Authorization': 'Bearer ' + settings.api_key, 'Content-Type': 'application/json'}


def request_options(settings):
    if settings.base_url.rstrip('/') == OPENROUTER_ENDPOINT:
        max_price = OPENROUTER_FREE_MAX_PRICE if is_free_openrouter_model(settings.model) else OPENROUTER_MAX_PRICE
        return {'provider': {'max_price': max_price}}
    return {}


def function_calling_model(settings, async_http_client):
    """Build the configured LlamaIndex provider with SDK retries disabled."""
    from llama_index.llms.openai_like import OpenAILike

    return OpenAILike(
        model=settings.model,
        api_base=settings.base_url,
        api_key=settings.api_key,
        max_tokens=settings.max_output_tokens,
        temperature=0,
        timeout=settings.timeout,
        max_retries=0,
        is_chat_model=True,
        is_function_calling_model=True,
        strict=False,
        additional_kwargs={},
        async_http_client=async_http_client,
    )


def reported_cost(settings, usage):
    if settings.base_url.rstrip('/') != OPENROUTER_ENDPOINT or not isinstance(usage, dict):
        return None
    value = usage.get('cost')
    if type(value) not in (int, float):
        return None
    try:
        amount = Decimal(str(value))
    except InvalidOperation:
        return None
    if not amount.is_finite() or amount < 0:
        return None
    return amount.quantize(Decimal('0.00000001'), rounding=ROUND_UP)
