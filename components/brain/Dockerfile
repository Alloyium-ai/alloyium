FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    BRAIN_NOTEPAD_DB=/data/brain-notepad.sqlite3 \
    BRAIN_NOTEPAD_LOG=/data/agent-brain-notepad-app.log

WORKDIR /app

RUN groupadd --gid 10001 brain \
    && useradd --uid 10001 --gid brain --home-dir /app --shell /usr/sbin/nologin brain

COPY requirements.lock pyproject.toml README.md LICENSE ./
COPY brain_notepad ./brain_notepad
COPY docs ./docs

RUN pip install --root-user-action=ignore --require-hashes -r requirements.lock \
    && pip install --root-user-action=ignore --no-deps . \
    && mkdir -p /data \
    && chown -R brain:brain /app /data

USER brain

EXPOSE 8787
VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import json, urllib.request; r=urllib.request.urlopen('http://127.0.0.1:8787/api/health', timeout=3); data=json.load(r); raise SystemExit(0 if data.get('ok') else 1)"

CMD ["brain-notepad", "serve", "--host", "0.0.0.0", "--port", "8787"]
