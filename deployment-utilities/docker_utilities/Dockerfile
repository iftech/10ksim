FROM wakuorg/nwaku:v0.38.0

USER root

RUN if command -v apk >/dev/null 2>&1; then \
        apk add --no-cache jq curl; \
    elif command -v apt-get >/dev/null 2>&1; then \
        apt-get update && \
        apt-get install -y --no-install-recommends jq curl ca-certificates && \
        rm -rf /var/lib/apt/lists/*; \
    else \
        echo "Unsupported package manager" >&2; exit 1; \
    fi