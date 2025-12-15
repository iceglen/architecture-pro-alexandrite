import os
import requests
from flask import Flask, request, jsonify
from opentelemetry import trace
from opentelemetry.instrumentation.flask import FlaskInstrumentor
from opentelemetry.instrumentation.requests import RequestsInstrumentor
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

# Конфигурация OpenTelemetry
resource = Resource(attributes={
    "service.name": "service-a",
    "service.namespace": "default",
    "service.instance.id": os.getenv("HOSTNAME", "unknown")
})

provider = TracerProvider(resource=resource)
# Правильная конфигурация экспортера - endpoint должен включать полный путь
otlp_endpoint = f"{os.getenv('OTEL_EXPORTER_OTLP_ENDPOINT', 'http://localhost:4318')}/v1/traces"
processor = BatchSpanProcessor(
    OTLPSpanExporter(
        endpoint=otlp_endpoint,
        # Параметр protocol больше не нужен - используется тип экспортера
    )
)
provider.add_span_processor(processor)
trace.set_tracer_provider(provider)

app = Flask(__name__)
FlaskInstrumentor().instrument_app(app)
RequestsInstrumentor().instrument()

@app.route('/calculate', methods=['GET'])
def calculate():
    tracer = trace.get_tracer(__name__)
    
    with tracer.start_as_current_span("calculate_operation") as span:
        try:
            a = float(request.args.get('a', 0))
            b = float(request.args.get('b', 0))
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid parameters"}), 400
        
        result = a * b
        span.set_attribute("calculation.result", result)
        
        # Вызов Service B с автоматической передачей контекста
        with tracer.start_as_current_span("call_service_b"):
            try:
                # Используем Kubernetes DNS имя сервиса
                response = requests.get("http://service-b:8080/hello", timeout=3.0)
                response.raise_for_status()
                service_b_msg = response.json().get("message", "No message")
            except Exception as e:
                service_b_msg = f"Service B call failed: {str(e)}"
                span.record_exception(e)
                span.set_attribute("service_b.error", str(e))
        
        return jsonify({
            "product": result,
            "service_b_message": service_b_msg,
            "trace_id": format(span.get_span_context().trace_id, "032x")
        }), 200

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080)