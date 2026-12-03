FROM docker.io/otel/opentelemetry-collector-contrib:0.166.0
COPY docker/otel-collector/config.yml /etc/otelcol-contrib/config.yml