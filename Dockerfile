FROM prefecthq/prefect:3.7.6-python3.12

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    TZ=America/Sao_Paulo

WORKDIR /app

# Usuário não-root para menor privilégio
RUN groupadd --gid 1000 calango \
    && useradd --uid 1000 --gid 1000 --create-home --shell /bin/bash calango

# Dependências Python versionadas
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Código da aplicação, deployments, scripts e carteira (preservada somente leitura)
COPY --chown=calango:calango carteira.csv /app/carteira.csv
COPY --chown=calango:calango prefect.yaml /app/prefect.yaml
COPY --chown=calango:calango src/ /app/src/
COPY --chown=calango:calango scripts/ /app/scripts/

RUN chmod 0444 /app/carteira.csv \
    && chown -R calango:calango /app

USER calango

