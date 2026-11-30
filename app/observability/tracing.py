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
def observation(name, kind, incident_id, agent, inputs, secrets=()):
    tracer = trace.get_tracer('pipeline-agents')
    with tracer.start_as_current_span(name, record_exception=False, set_status_on_exception=False) as span:
        span.set_attribute('openinference.span.kind', kind)
        span.set_attribute('session.id', incident_id)
        span.set_attribute('incident.id', incident_id)
        span.set_attribute('agent.name', agent)
        span.set_attribute('input.value', json.dumps(sanitized(inputs, secrets), default=str))
        span.set_attribute('input.mime_type', 'application/json')
        yield span


def record_output(span, output, secrets=()):
    span.set_attribute('output.value', json.dumps(sanitized(output, secrets), default=str))
    span.set_attribute('output.mime_type', 'application/json')


def start_model_span(incident_id, agent, model, inputs, secrets=()):
    span = trace.get_tracer('pipeline-agents').start_span('model.request')
    span.set_attribute('openinference.span.kind', 'LLM')
    span.set_attribute('session.id', incident_id)
    span.set_attribute('incident.id', incident_id)
    span.set_attribute('agent.name', agent)
    span.set_attribute('llm.model_name', model)
    span.set_attribute('input.value', json.dumps(sanitized(inputs, secrets)))
    span.set_attribute('input.mime_type', 'application/json')
    return span
