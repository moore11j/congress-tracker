FROM registry.fly.io/congress-tracker-api@sha256:baf4b171bf40e67e446cc81afd9a595850e99e5b025e5d8ae4044fe22f6efaed AS supplement
FROM registry.fly.io/congress-tracker-api@sha256:21c33791934789efb323997104f883cc78afe9e926b5323a91dca4ad41b92869 AS verified
FROM python:3.12-slim-trixie AS wheels
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential libjpeg62-turbo-dev zlib1g-dev libfreetype-dev libwebp-dev \
    libtiff-dev liblcms2-dev libopenjp2-7-dev libraqm-dev libavif-dev
COPY requirements.txt .
RUN python -m pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

FROM python:3.12-slim-trixie

WORKDIR /app
ENV PYTHONPATH=/app

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl poppler-utils tesseract-ocr tzdata util-linux \
       libjpeg62-turbo libfreetype6 libwebp7 libwebpdemux2 libwebpmux3 libtiff6 \
       liblcms2-2 libopenjp2-7 libraqm0 libavif16 \
    && rm -rf /var/lib/apt/lists/*

ARG SUPERCRONIC_VERSION=v0.2.34
ARG TARGETARCH=amd64
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) SUPERCRONIC_ARCH=amd64; SUPERCRONIC_SHA1SUM=e8631edc1775000d119b70fd40339a7238eece14 ;; \
      arm64) SUPERCRONIC_ARCH=arm64; SUPERCRONIC_SHA1SUM=4ab6343b52bf9da592e8b4bb7ae6eb5a8e21b71e ;; \
      *) echo "unsupported TARGETARCH=$TARGETARCH"; exit 1 ;; \
    esac; \
    SUPERCRONIC=supercronic-linux-$SUPERCRONIC_ARCH; \
    curl -fsSLO "https://github.com/aptible/supercronic/releases/download/$SUPERCRONIC_VERSION/$SUPERCRONIC"; \
    echo "$SUPERCRONIC_SHA1SUM  $SUPERCRONIC" | sha1sum -c -; \
    chmod +x "$SUPERCRONIC"; \
    mv "$SUPERCRONIC" "/usr/local/bin/$SUPERCRONIC"; \
    ln -s "/usr/local/bin/$SUPERCRONIC" /usr/local/bin/supercronic; \
    supercronic -version

# Install dependencies
COPY requirements.txt .
RUN --mount=type=bind,from=wheels,source=/wheels,target=/wheels \
    python -m pip install --no-cache-dir --no-index /wheels/*.whl && python -m pip check

# Opt-in browser runtime for the existing cron process. API-only builds stay small.
ARG INSTALL_GROWTH_VIDEO_WORKER=false
COPY requirements-video.txt .
RUN if [ "$INSTALL_GROWTH_VIDEO_WORKER" = "true" ]; then \
      sed '/^-r requirements.txt$/d' requirements-video.txt > /tmp/video-only.txt && \
      python -m pip install --no-cache-dir -r /tmp/video-only.txt && python -m pip check && \
      python -m playwright install --with-deps chromium; \
    fi

# Copy app
COPY . .
# Git working trees on Windows can carry CRLF into the Docker build context.
# Normalize cron and shell entrypoints before the Linux scheduler executes them.
RUN sed -i 's/\r$//' /app/crontab /app/scripts/*.sh

# Verify backfill module exists in deployed package
RUN python -c "import app.backfill_events_from_trades"

COPY --from=supplement --chmod=0444 /holdings/20ed19be8f17c25167ab85e4f66072cd1676171698c19466eb2ba64056fd8eec.sqlite /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0/20ed19be8f17c25167ab85e4f66072cd1676171698c19466eb2ba64056fd8eec.sqlite
RUN echo "20ed19be8f17c25167ab85e4f66072cd1676171698c19466eb2ba64056fd8eec  /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0/20ed19be8f17c25167ab85e4f66072cd1676171698c19466eb2ba64056fd8eec.sqlite" | sha256sum -c -
COPY --from=verified --chmod=0444 /holdings/ /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0/
ENV WALNUT_13F_HOLDINGS_DIR=/opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0
RUN test "$(sha256sum /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0.sqlite | cut -d' ' -f1)" = "84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0" && test "$(sha256sum /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0/sources.json | cut -d' ' -f1)" = "a83b6f3ce1cfe472eaefd093b70d2da4fbeb395ede0ca533213733349a52fd88" && chmod 0555 /opt/walnut /opt/walnut/holdings /opt/walnut/holdings/84547de76f968d09e6adf918aa083f294f69cdb8239ce8802574f0c15db7baa0

# Keep /data available for local/dev SQLite fallback and legacy migration artifacts.
# Production must use PostgreSQL through DATABASE_URL or Fly's attached Postgres injection.
RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 8080

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
