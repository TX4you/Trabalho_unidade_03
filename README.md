# Calango Agro — Pipeline de Monitoramento Climático (Prefect 3.7.6)

Projeto da disciplina **Orquestração de Workflows** (Atividade 03 — Prefect). Implementa o pipeline orquestrado de seguro paramétrico da **Calango Agro**, coletando dados climáticos de duas fontes independentes (**Open-Meteo** e **OpenWeatherMap**), realizando validação cruzada e disparando automaticamente o cálculo auditável de indenizações, alertas e conferência manual.

---

## 1. Arquitetura da Solução

```mermaid
flowchart LR
    subgraph Compose["Docker Compose (rede calango-net)"]
        PG[("PostgreSQL 16\n• db: prefect (prefect_user)\n• db: calango_agro (calango_user)")]
        SRV["Prefect Server 3.7.6\n(API + UI localhost:4200\nScheduler + Triggers inline)"]
        W1["worker-1\n(Work Pool: calango-pool / process)\nCódigo + carteira.csv (/app)"]
        W2["worker-2\n(Work Pool: calango-pool / process)\nCódigo + carteira.csv (/app)"]
        BOOT["bootstrap (profile: bootstrap)\nProvisionamento idempotente\nÚnico com OPENWEATHER_API_KEY"]
    end

    OM["Open-Meteo API\n(past_days=30, forecast_days=7)"]
    OWM["OpenWeatherMap API\n(units=metric)"]

    SRV <--> PG
    W1 <--> SRV
    W2 <--> SRV
    W1 --> PG
    W2 --> PG
    BOOT --> SRV
    W1 --> OM
    W1 --> OWM
    W2 --> OM
    W2 --> OWM
```

### Fluxo de Orquestração Desacoplado

1. **Flow 01 (`coleta-climatica`)**: agendado diariamente às **06:00 (`America/Sao_Paulo`)** via deployment `coleta-climatica-diaria`. Valida `carteira.csv`, persiste snapshot com SHA-256, executa tasks independentes por fonte via `.map()`, consolida e persiste todos os resultados (inclusive falhas) em `calango_agro`. Se `falhas / municipios > 20%`, finaliza em `Failed`.
2. **Prefect Automation (`disparar-indenizacao-apos-coleta`)**: observa exclusivamente eventos `prefect.flow-run.Completed` do `deployment_id` de coleta e aciona `calculo-indenizacao-auto` passando apenas `coleta_run_id` via template Jinja `{{ flow_run.id }}`.
3. **Flow 02 (`calculo-indenizacao`)**: sem agendamento próprio e sem chamada direta pelo Flow 01. Confirma estado `Completed` no Prefect e `CONCLUIDA` no PostgreSQL, lê exclusivamente o snapshot e as medições daquele `coleta_run_id`, aplica as 4 regras em `Decimal` e persiste decisões atomicamente com idempotência.

---

## 2. Tecnologias e Estrutura do Projeto

- **Prefect**: `3.7.6` (`prefecthq/prefect:3.7.6-python3.12`)
- **Python**: `3.12`
- **Banco de Dados**: `PostgreSQL 16` (`postgres:16-alpine`) com `psycopg 3.2.4`
- **HTTP / Relatórios**: `requests 2.32.3`, `reportlab 4.3.1` (opcional de host para `evidencias.pdf`)
- **Orquestração Local**: Docker e Docker Compose (sem Redis, Celery ou Kubernetes)

```text
Trabalho_unidade_03/
├── carteira.csv                        # Carteira original (40 apólices, 20 municípios de MG)
├── Dockerfile                          # Imagem customizada dos workers (Prefect 3.7.6, usuário não-root)
├── docker-compose.yml                  # PostgreSQL, Prefect Server, worker-1, worker-2 e profile bootstrap
├── prefect.yaml                        # Deployments e agendamento diário (06:00 America/Sao_Paulo)
├── requirements.txt                    # Dependências versionadas dos workers
├── requirements-evidence.txt           # Dependências de host para geração do evidencias.pdf
├── .env.example                        # Template de variáveis de ambiente (sem credenciais)
├── db/init/
│   ├── 01_init_roles_and_dbs.sh        # Roles isoladas e bancos prefect / calango_agro
│   └── sql/02_schema_calango_agro.sql  # DDL completo (execuções, snapshots, coletas, decisões)
├── src/calango/
│   ├── config.py                       # Configurações e validação de data de referência
│   ├── csv_loader.py                   # Leitura somente leitura, SHA-256, validação e deduplicação
│   ├── domain.py                       # Modelos e regras de negócio em Decimal (sem arredondamento prévio)
│   ├── weather_clients.py              # Clientes Open-Meteo/OWM sanitizados, rate limit e Secret Block interno
│   ├── db.py                           # Persistência transacional e idempotente
│   └── flows/
│       ├── coleta.py                   # Flow 01 — Coleta climática paralela
│       └── indenizacao.py              # Flow 02 — Cálculo de indenizações e alertas
├── scripts/
│   ├── bootstrap.py                    # Provisionamento idempotente (Work Pool, Secret, Deploys, Automation)
│   ├── setup.sh                        # Inicialização ordenada do ambiente
│   ├── run_coleta.sh                   # Disparo manual exclusivo do deployment de coleta
│   ├── inspect_audit.sh                # Consultas SQL de auditoria no banco calango_agro
│   ├── collect_evidence.sh             # Coleta de artefatos sanitizados e cenário de chave inválida
│   └── generate_evidence_pdf.py        # Gerador de evidencias.pdf com bloqueio de pendências/segredos
├── docs/
│   ├── relatorios/                     # Relatórios por fase (FASE_00.md ... FASE_07.md)
│   └── evidencias/                     # manifest.json, GUIA_CAPTURAS.md, artifacts/ e screenshots/
└── evidencias.pdf                      # Relatório final de evidências reais
```

---

## 3. Pré-requisitos e Configuração do `.env`

- Docker Engine + Docker Compose v2.
- Chave de API válida do OpenWeatherMap.
- Python 3.12 local (apenas para gerar `evidencias.pdf` na Fase 07).

Crie o arquivo `.env` local (ignorado pelo Git e pelo Docker):

```bash
cp .env.example .env
```

Preencha no `.env`:
- Senhas fortes para `POSTGRES_PASSWORD`, `PREFECT_DB_PASSWORD` e `CALANGO_DB_PASSWORD`.
- `OPENWEATHER_API_KEY`: sua chave real (usada **apenas** no provisionamento inicial via `bootstrap`).
- `PREFECT_SERVER_ENCRYPTION_KEY`: gere com `python3 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`.
- Opcionalmente ajuste `COLETA_MAX_WORKERS`, `OPEN_METEO_MAX_RPS` e `OPENWEATHER_MAX_RPS`.

---

## 4. Inicialização, Bootstrap e Execução

### Subida completa e ordenada

```bash
chmod +x scripts/*.sh db/init/01_init_roles_and_dbs.sh
./scripts/setup.sh
```

O script constrói a imagem dos workers, sobe PostgreSQL e Prefect Server, aguarda os healthchecks, executa `docker compose --profile bootstrap run --rm bootstrap` (idempotente) e inicia `worker-1` e `worker-2`.

A Prefect UI fica disponível exclusivamente em `http://127.0.0.1:4200`.

### Reexecução idempotente do bootstrap

```bash
docker compose --profile bootstrap run --rm bootstrap
```

Se `OPENWEATHER_API_KEY` não for informada (ou mantiver placeholder), o Secret Block `openweather-api-key` existente é **preservado**.

### Disparo manual da coleta (Flow 01)

```bash
./scripts/run_coleta.sh --cenario REAL --watch
```

> O script dispara **exclusivamente** `coleta-climatica/coleta-climatica-diaria`. Quando a coleta termina em `Completed`, a Automation aciona automaticamente `calculo-indenizacao/calculo-indenizacao-auto`.

### Consulta de auditoria no PostgreSQL

```bash
./scripts/inspect_audit.sh
./scripts/inspect_audit.sh --data 2026-12-12
./scripts/inspect_audit.sh --run-id <UUID_DA_COLETA>
```

---

## 5. Regras de Negócio

### Flow 01 — Coleta Climática
- Deduplicação por `(municipio, uf)` validando coordenadas idênticas; cada município é consultado uma única vez por fonte (desconsiderando retries).
- **Open-Meteo**: `past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m`, `timezone=America/Sao_Paulo`. Validação explícita das 30 datas `[D-30 .. D-1]` (acumulado) e das 7 datas `[D .. D+6]` (previsão), sem assumir zero em lacunas e verificando unidades (`mm` e `°C`).
- **OpenWeatherMap**: temperatura atual com `units=metric` e validação de faixa física em Celsius (`[-60, 65] °C`).
- **Divergência térmica**: `|temp_open_meteo - temp_openweather| > 3 °C` (avaliado em `Decimal` antes de arredondamentos) → `SUSPEITO` (não conta como falha de captura).
- **Corte de falha generalizada**: após persistir todos os resultados (inclusive falhas), se `falhas / municipios_distintos > 20%` → Flow 01 termina em `Failed`.

### Flow 02 — Cálculo de Indenização (ordem exata em `Decimal`)
1. **Município `SUSPEITO` ou `FALHA`** → `CONFERENCIA_MANUAL` (`R$ 0,00`, sem indenização nem alerta).
2. **`acumulado < limite`** → `INDENIZACAO = valor_segurado × fator` (`ROUND_HALF_UP`, 2 casas decimais).
3. **`limite ≤ acumulado ≤ 1,2 × limite` e `previsao < 5 mm`** → `ALERTA` (`R$ 0,00`).
4. **Demais situações** → `NORMAL` (`R$ 0,00`).

Não são realizados pagamentos reais.

---

## 6. Decisões para Cada Problema da Seção 1.1 do Enunciado

| Problema (Seção 1.1) | Decisão Arquitetural Adotada | Por quê |
|---|---|---|
| **Não termina a tempo** (consultas sequenciais; meta de 400 municípios) | Deduplicação de municípios por `(municipio, uf)`, tasks independentes por fonte paralelizadas nativamente com Prefect `.map()` (`ThreadPoolTaskRunner`), dois workers no Work Pool `calango-pool` e rate limit configurável por provedor (`OPEN_METEO_MAX_RPS`, `OPENWEATHER_MAX_RPS`). | Elimina consultas repetidas quando há múltiplas apólices no mesmo município, paraleliza I/O sem threads manuais e permite escalar horizontalmente respeitando os limites das APIs externas. |
| **Um erro para tudo** (falha pontual interrompe o dia inteiro) | Tasks independentes por fonte com retries nativos (`exponential_backoff` apenas para erros transitórios 408/429/5xx/rede), consolidação dos estados finais de todas as futures sem abortar o flow por falhas isoladas e corte global apenas quando `falhas / municipios > 20%`. | Falhas pontuais em um município não impedem o processamento dos demais nem reexecutam a fonte que já respondeu com sucesso; falhas sistêmicas (> 20%, como chave inválida) abortam a cadeia com segurança. |
| **Dados perdidos** (notebook desligado impediu coleta) | Execução containerizada em servidor dedicado (`prefect-server` + `postgres` + `worker-1` + `worker-2` com `restart: unless-stopped`) e agendamento diário às 06:00 em `America/Sao_Paulo` gerenciado pelo scheduler do Prefect Server. | Remove a dependência da máquina local de um analista e garante execução recorrente confiável com alta disponibilidade entre dois workers. |
| **Pagamento indevido** (estação com defeito gerou 0 mm sem conferência) | Validação cruzada de temperatura entre duas fontes independentes (`|ΔT| > 3 °C` → `SUSPEITO`), validação estrita de datas/unidades sem jamais substituir ausência por 0 mm e encaminhamento obrigatório de municípios `SUSPEITO`/`FALHA` para `CONFERENCIA_MANUAL` antes da regra de indenização. | Impede pagamentos automáticos baseados em leituras anômalas, lacunas de dados ou falhas de fonte. |
| **Sem prova** (contestação sem rastreabilidade dos dados usados) | Persistência em banco PostgreSQL dedicado (`calango_agro`) acessível por qualquer worker, gravando `execucoes_coleta`, `carteira_snapshots` (com SHA-256), `coletas_municipios`, `execucoes_indenizacao` e `decisoes_indenizacao` com insumos, limites, fatores, datas, status, motivos e histórico completo de reexecuções. | Garante trilha de auditoria imutável por `coleta_run_id` e data, permitindo reconstruir exatamente quais dados e versões da carteira fundamentaram cada decisão. |
| **Chave exposta** (API key hardcoded circulando por e-mail) | Credencial armazenada em Prefect Secret Block (`openweather-api-key`) criptografado em repouso (`PREFECT_SERVER_ENCRYPTION_KEY`), carregada internamente no cliente OpenWeatherMap (nunca como parâmetro/retorno de task), `.env` ignorado no Git e no Docker, `OPENWEATHER_API_KEY` ausente dos workers e sanitização estrita de exceções HTTP sem uso de `raise_for_status()`. | Elimina credenciais no código, na imagem Docker, nos logs, nos traces de erro e no repositório Git. |

---

## 7. Automation, Agendamento, Segurança e Auditoria

- **Agendamento**: `coleta-climatica-diaria` configurado com `cron: "0 6 * * *"` e `timezone: "America/Sao_Paulo"`. `calculo-indenizacao-auto` possui `schedules: []`.
- **Automation**: `EventTrigger` reativo filtrando `prefect.flow-run.Completed` com `prefect.resource.role = deployment` e `prefect.resource.id = prefect.deployment.<coleta_deployment_id>`. Evita disparos recursivos ou por outros deployments.
- **Segurança**:
  - Interfaces administrativas restritas a `127.0.0.1` (`4200` e `5432`).
  - Roles PostgreSQL separadas sem superusuário (`prefect_user` e `calango_user`) com `REVOKE ALL FROM PUBLIC`.
  - Container dos workers roda sob usuário não-root `calango` (UID 1000) com `carteira.csv` em modo `0444`.
- **Idempotência**: `execucoes_indenizacao(coleta_run_id)` como chave primária e `decisoes_indenizacao` gravados em transação única impedem duplicação mesmo sob disparos concorrentes da Automation.

---

## 8. Demonstração e Geração de `evidencias.pdf`

Consulte o roteiro detalhado em [docs/evidencias/GUIA_CAPTURAS.md](docs/evidencias/GUIA_CAPTURAS.md):

1. Execute a coleta real (`./scripts/run_coleta.sh --cenario REAL --watch`) e aguarde o disparo automático da indenização.
2. Execute os cenários controlados isolados (todos preservam `carteira.csv`, o Secret Block real `openweather-api-key`, o agendamento das 06:00 e os dados `REAL` já persistidos):
   - `./scripts/run_coleta.sh --cenario TESTE_FALHA_PARCIAL --watch` (4/20 municípios com falha no OpenWeatherMap = 20%, `Completed`, `>= 8` apólices em `CONFERENCIA_MANUAL`)
   - `./scripts/run_coleta.sh --cenario TESTE_ALERTA --watch` (cenário determinístico com apólices em `ALERTA` preventivo)
   - `./scripts/collect_evidence.sh --coleta-run-id <UUID_REAL> --indenizacao-run-id <UUID_IND_REAL> --falha-parcial-run-id <UUID_FP> --alerta-run-id <UUID_AL> --alerta-indenizacao-run-id <UUID_AL_IND> --data <YYYY-MM-DD> --cenario-chave-invalida` (utiliza o Secret Block exclusivo `openweather-api-key-invalida`, sem alterar a chave real nem o schedule, e comprova ausência de disparo da indenização via verificação paginada na API Prefect e SQL)
3. Capture os screenshots reais listados em `docs/evidencias/GUIA_CAPTURAS.md` e revise-os visualmente (legibilidade e ausência de segredos).
4. Preencha `metadata` e `cenarios` em `docs/evidencias/manifest.json` e gere o PDF definitivo:
   ```bash
   pip install -r requirements-evidence.txt
   python3 scripts/generate_evidence_pdf.py
   ```

---

## 9. Recuperação de Falhas e Encerramento Seguro

### Reprovisionamento idempotente de recursos Prefect

Caso precise sincronizar Work Pool, Secret Blocks (`openweather-api-key` e `openweather-api-key-invalida`), deployments ou Automation sem perder dados:

```bash
docker compose --profile bootstrap run --rm bootstrap
```

### Encerramento seguro do ambiente

Preservando o volume PostgreSQL (dados de auditoria mantidos):

```bash
docker compose down
```

Para reinicialização limpa (remove o volume `postgres_data` — usar apenas quando desejar zerar os bancos):

```bash
docker compose down -v
```

