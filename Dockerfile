ARG PYTHON_VERSION=3.12
FROM python:${PYTHON_VERSION}-slim-trixie

# Releases: https://github.com/aptible/supercronic/releases
ARG SUPERCRONIC_VERSION=v0.2.52

# dpkg's names (amd64, arm64) match supercronic's release file names.
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl libimage-exiftool-perl tzdata \
 && curl -fsSL --retry 3 -o /usr/local/bin/supercronic \
      "https://github.com/aptible/supercronic/releases/download/${SUPERCRONIC_VERSION}/supercronic-linux-$(dpkg --print-architecture)" \
 && chmod 755 /usr/local/bin/supercronic \
 && apt-get purge -y --auto-remove curl \
 && rm -rf /var/lib/apt/lists/*

ENV LANG=C.UTF-8 \
    PYTHONUTF8=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/tmp

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --root-user-action=ignore -r /tmp/requirements.txt \
 && rm /tmp/requirements.txt

COPY mediagrabber/ /app/mediagrabber/
COPY docker/entrypoint.sh docker/mg /usr/local/bin/
RUN chmod 755 /usr/local/bin/entrypoint.sh /usr/local/bin/mg

LABEL org.opencontainers.image.title="mediagrabber" \
      org.opencontainers.image.description="Collects photos and videos into a folder structure based on their EXIF create date" \
      org.opencontainers.image.source="https://github.com/ch5i/mediagrabber" \
      org.opencontainers.image.licenses="MIT"

# Unprivileged fallback (nobody). Set the real UID:GID with `user:` / `--user`.
USER 65534:65534

ENTRYPOINT ["entrypoint.sh"]
