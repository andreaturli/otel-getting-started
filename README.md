# architecture diagram

## serverless managed edot collector as gateway
1. zero-code application + managed edot collector as gateway + es 
2. edge setup (zero-code application + edot collector as edge) + managed edot collector as gateway + es


# install

```sh
uv venv
source .venv/bin/activate
```

# Install the dependencies```
```sh
source .venv/bin/activate
uv pip install opentelemetry-distro opentelemetry-exporter-otlp
uv run opentelemetry-bootstrap -a requirements | uv pip install --requirement -
```

```sh
source .venv/bin/activate
uv pip install elastic-opentelemetry
uv run edot-bootstrap --action=install
```

```sh
docker compose up -d
````

# Run the application with zero code instrumentation (no collector)
```sh
export OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true
export OTEL_EXPORTER_OTLP_ENDPOINT=https://otel-d66c7e.ingest.us-central1.gcp.qa.elastic.cloud:443
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=ApiKey SWJoejZaWUJsajJRX0FYYUxiOE46S1hsU1BrVmpZeFhZRVJEQTl0eG4xUQ=="
export OTEL_RESOURCE_ATTRIBUTES=service.name=zero-code,service.version=0.0.1,deployment.environment=qa
uv run opentelemetry-instrument python zero.py
```


# Run the application with zero code instrumentation (with collector, uncomment otel-collector on edge)
```sh
export OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true
export OTEL_RESOURCE_ATTRIBUTES=service.name=zero-code,service.version=0.0.1,deployment.environment=qa
uv run opentelemetry-instrument python zero.py
```


# Run the application with manual instrumentation 

```sh
#source .venv/bin/activate
export OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true
export OTEL_RESOURCE_ATTRIBUTES=service.name=manual-code,service.version=0.0.1,deployment.environment=qa
#export OTEL_EXPORTER_OTLP_ENDPOINT=https://otel-dbb84d.ingest.us-central1.gcp.qa.elastic.cloud:443
#export OTEL_EXPORTER_OTLP_HEADERS="Authorization=ApiKey aExRdnpKWUJHNWYzMDFqTTIwam06eDRteWg5T2taeUtDbC1Wby1ZdWZuQQ=="
uv run manual.py
```

---



# Run the consumer with zero code instrumentation
```sh   
source .venv/bin/activate
export OTEL_PYTHON_LOGGING_AUTO_INSTRUMENTATION_ENABLED=true
export OTEL_RESOURCE_ATTRIBUTES=service.name=consumer
uv run opentelemetry-instrument python consumer.py
```

---