import os
from flask import Flask, jsonify
from opentelemetry import trace
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Конфигурация OpenTelemetry
resource = Resource(attributes={
    "service.name": "service-b",
    "service.namespace": "default",
    "service.instance.id": os.getenv("HOSTNAME", "unknown")
})

provider = TracerProvider(resource=resource)
# Правильная конфигурация экспортера
otlp_endpoint = f"{os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT', 'http://localhost:4318')}/v1/traces"
processor = BatchSpanProcessor(
    OTLPSpanExporter(
        endpoint=otlp_endpoint,
    )
)
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)

app = Flask(__name__)
FlaskInstrumentor().instrument_app(app)
RequestsInstrumentor().instrument()

@app.route('/hello', methods=['GET'])
def hello():
    with trace.get_tracer(__name__).start_as_current_span("service_b_processing"):
        return jsonify({"message": "Hello from Orders Service!"}), 200

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080)