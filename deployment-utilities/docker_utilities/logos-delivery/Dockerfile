# Build with:
# docker build --platform linux/amd64 -t albertodst/logos-delivery:v0.40.0-rc.3 .
FROM quay.io/wakuorg/nwaku-pr:v0.40.0-rc.3@sha256:837b3cb33c24090dc05deb7c49959a2051f8baa085429adf2ce8dd99b8af6185

RUN apt-get update \
    && apt-get install -y --no-install-recommends jq \
    && rm -rf /var/lib/apt/lists/*
