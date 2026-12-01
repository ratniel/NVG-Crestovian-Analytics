import json
import os
from contextlib import contextmanager
from urllib.parse import urlsplit

from opentelemetry import trace

from app.observability.redaction import redact


def sanitized(value, secrets=()):
    if isinstance(value, dict):
        cleaned = {}
        for key, item in value.items():
            if key in {'thought_signature', 'reasoning_content', 'thinking'}:
                cleaned[key] = '[REDACTED_PRIVATE]'
            else:
                cleaned[key] = sanitized(item, secrets)
        return redact(cleaned)
    if isinstance(value, (list, tuple)):
        return [sanitized(item, secrets) for item in value]
    if isinstance(value, str):
        for secret in secrets:
            if secret:
                value = value.replace(secret, '[REDACTED]')
        return redact(value)
    return value


def configure_tracing():
    endpoint = os.getenv('PHOENIX_COLLECTOR_ENDPOINT')
    if not endpoint:
        return
    parsed = urlsplit(endpoint)
    if parsed.scheme != 'http' or parsed.port != 6006 or parsed.path != '/v1/traces' or parsed.hostname not in {'localhost', '127.0.0.1', '::1', 'phoenix'} or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError('The Phoenix collector must be local')
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({'service.name': 'pipeline-agents', 'openinference.project.name': 'pipeline-triage'}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint)))
    trace.set_tracer_provider(provider)


@contextmanager
def observation(name, kind, incident_id, agent, inputs, secrets=(), investigation_id=None, call_id=None):
    tracer = trace.get_tracer('pipeline-agents')
    with tracer.start_as_current_span(name, record_exception=False, set_status_on_exception=False) as span:
        span.set_attribute('openinference.span.kind', kind)
        span.set_attribute('session.id', incident_id)
        span.set_attribute('incident.id', incident_id)
        span.set_attribute('agent.name', agent)
        if investigation_id:
            span.set_attribute('investigation.id', investigation_id)
        if call_id:
            span.set_attribute('call.id', call_id)
        span.set_attribute('input.value', json.dumps(sanitized(inputs, secrets), default=str))
        span.set_attribute('input.mime_type', 'application/json')
        yield span


def record_output(span, output, secrets=()):
    span.set_attribute('output.value', json.dumps(sanitized(output, secrets), default=str))
    span.set_attribute('output.mime_type', 'application/json')
    if not isinstance(output, dict):
        return
    usage = output.get('usage')
    if not isinstance(usage, dict):
        return
    for name, attribute in (
        ('prompt_tokens', 'llm.token_count.prompt'),
        ('completion_tokens', 'llm.token_count.completion'),
        ('total_tokens', 'llm.token_count.total'),
    ):
        value = usage.get(name)
        if type(value) is int and value >= 0:
            span.set_attribute(attribute, value)
    details = usage.get('completion_tokens_details')
    if isinstance(details, dict):
        value = details.get('reasoning_tokens')
        if type(value) is int and value >= 0:
            span.set_attribute('llm.token_count.reasoning', value)
    prompt_details = usage.get('prompt_tokens_details')
    if isinstance(prompt_details, dict):
        value = prompt_details.get('cached_tokens')
        if type(value) is int and value >= 0:
            span.set_attribute('llm.token_count.cached', value)
    if 'reserved_cost' in usage:
        span.set_attribute('llm.cost.reserved', str(usage['reserved_cost']))
    if usage.get('actual_cost') is None:
        span.set_attribute('llm.cost.known', False)
    else:
        span.set_attribute('llm.cost.actual', str(usage['actual_cost']))
        span.set_attribute('llm.cost.known', True)


def start_model_span(incident_id, agent, model, inputs, secrets=(), *, investigation_id=None, call_id=None):
    span = trace.get_tracer('pipeline-agents').start_span('model.request')
    span.set_attribute('openinference.span.kind', 'LLM')
    span.set_attribute('session.id', incident_id)
    span.set_attribute('incident.id', incident_id)
    span.set_attribute('agent.name', agent)
    span.set_attribute('llm.model_name', model)
    if investigation_id:
        span.set_attribute('investigation.id', investigation_id)
    if call_id:
        span.set_attribute('call.id', call_id)
    messages = inputs.get('messages', inputs) if isinstance(inputs, dict) else inputs
    span.set_attribute('input.value', json.dumps(sanitized(messages, secrets), default=str))
    span.set_attribute('input.mime_type', 'application/json')
    return span
