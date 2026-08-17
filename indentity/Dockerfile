# syntax=docker/dockerfile:1

FROM python:3.14-slim AS runtime

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    WEBONE_MYSQL_HOST=mysql \
    WEBONE_MYSQL_PORT=3306 \
    WEBONE_MYSQL_USER=webone \
    WEBONE_IDENTITY_MYSQL_DATABASE=webone_indentity \
    WEBONE_IDENTITY_API_TOKEN=

COPY indentity/pyproject.toml ./pyproject.toml
COPY indentity/src ./src

RUN pip install --no-cache-dir .

EXPOSE 18080

ENTRYPOINT ["webone-indentity", "serve", "--host", "0.0.0.0", "--port", "18080", "--disable-proxy-health"]
