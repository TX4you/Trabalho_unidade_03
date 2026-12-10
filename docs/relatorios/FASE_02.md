# Relatório da Fase 02 — Coleta Climática

## 1. Arquivos Criados

- `src/calango/__init__.py` — Inicialização do pacote.
- `src/calango/config.py` — Carregamento de variáveis de ambiente (`Settings`), limite de concorrência (`get_coleta_max_workers`) e resolução/validação estrita de `data_referencia` em `America/Sao_Paulo` (rejeitando datas históricas ou futuras incompatíveis com os endpoints atuais).
- `src/calango/domain.py` — Dataclasses imutáveis (`Apolice`, `Municipio`, `CarteiraCarregada`, `OpenMeteoResult`, `OpenWeatherResult`, `SourceOutcome`, `MunicipioColetaConsolidada`) e regras puras de consolidação (`consolidar_municipio`, `calcular_taxa_falha`, `excedeu_limite_falhas`) usando `Decimal` exato antes de qualquer arredondamento.
- `src/calango/csv_loader.py` — Leitura somente leitura de `carteira.csv` (`utf-8-sig`, CRLF/LF), cálculo de `SHA-256`, validação de cabeçalho/tipos/faixas/unicidade de apólice e deduplicação por `(municipio, uf)` com verificação de consistência de coordenadas.
- `src/calango/weather_clients.py` — Clientes HTTP sanitizados para Open-Meteo e OpenWeatherMap, exceções `TransientWeatherError` / `PermanentWeatherError`, rate limiter thread-safe configurável por provedor (`OPEN_METEO_MAX_RPS`, `OPENWEATHER_MAX_RPS`) e carregamento interno do Secret Block `openweather-api-key` com cache por `flow_run.id`.
- `src/calango/db.py` — Persistência atômica no PostgreSQL (`calango_agro`): `criar_execucao_e_snapshot` (execução + snapshot completo da carteira em transação única), `finalizar_execucao_coleta` (resultados por município + atualização de status/totais em transação única) e `marcar_execucao_falha_inesperada` (proteção contra status preso em `EM_ANDAMENTO`).
- `src/calango/flows/__init__.py` — Inicialização do subpacote de flows.
- `src/calango/flows/coleta.py` — Flow 01 (`coleta-climatica`) com `ThreadPoolTaskRunner`, tasks independentes por fonte (`coletar-open-meteo` e `coletar-openweather`) paralelizadas via `.map()`, retries nativos (`exponential_backoff` + `retry_condition_fn`), consolidação de estados finais inclusive falhos, persistência prévia e `RuntimeError` final quando `taxa_falha > 20%`.

---

## 2. Decisões Técnicas da Fase 02

- **Independência total por fonte**: Open-Meteo e OpenWeatherMap são `@task` distintos submetidos via `.map()`. Retries de uma fonte nunca repetem chamadas bem-sucedidas da outra fonte; na consolidação, `status_open_meteo` e `status_openweather` são registrados separadamente.
- **Proteção de segredos em parâmetros e exceptions**:
  - `OPENWEATHER_API_KEY` é carregada exclusivamente dentro de `weather_clients.py` via `Secret.load("openweather-api-key").get()`, nunca trafegada como parâmetro ou retorno de task.
  - `Settings` (que contém `CALANGO_DB_PASSWORD`) também não é passado como parâmetro entre tasks — cada task carrega `load_settings()` internamente.
  - `response.raise_for_status()` nunca é utilizado; todas as falhas HTTP/conexão/timeout são sanitizadas via `sanitize_error_message` removendo URLs, `appid=...` e eventual segredo.
- **Validação climática rigorosa**: Open-Meteo exige `daily_units.precipitation_sum == "mm"`, `current_units.temperature_2m == "°C"`, ausência de lacunas/nulos nas 30 datas `[D-30..D-1]` e nas 7 datas `[D..D+6]`, valores `>= 0` (nunca substitui ausência por zero) e temperatura na faixa física `[-60, 65] °C` em ambas as fontes.
- **Tolerância a falhas e ausência de `EM_ANDAMENTO` órfão**: `_extract_outcome` aguarda cada `PrefectFuture` via `.wait()` e extrai `state.result(raise_on_failure=False)`, garantindo consolidação e persistência de todos os municípios antes de avaliar o corte de 20%. Um bloco `except` no flow chama `marcar_execucao_falha_inesperada` caso ocorra erro inesperado antes da finalização.

---

## 3. Revisão Estática

- `carteira.csv` original preservado intacto e lido apenas em modo leitura.
- Nenhum código de indenização, Automation ou bootstrap foi implementado nesta fase.
- Nenhuma credencial ou URL autenticada em código ou logs.
- Todas as comparações de limite (`diff_temp > Decimal("3")` e `taxa_falha > Decimal("0.20")`) são avaliadas em `Decimal` exato antes de qualquer arredondamento ou formatação de log.
- Compatibilidade com Prefect 3.7.6 verificada: `ThreadPoolTaskRunner`, `.map()`, `unmapped`, `exponential_backoff`, `retry_condition_fn(task, task_run, state)`, `Secret.load(...).get()`, `prefect.runtime.flow_run.id`.
- Nenhum teste automatizado, build, container, chamada externa ou operação Git foi executado.

---

## 4. Desvios, Riscos e Pendências

- **Desvios**: nenhum em relação à `FASE_00.md` e correções aprovadas.
- **Risco 1 (Open-Meteo `current_units.temperature_2m`)**: validação exige `"°C"` (UTF-8); será confirmada em execução real na Fase 06.
- **Risco 2 (cache do Secret Block por `flow_run.id`)**: quando executado fora de servidor Prefect (`flow_run.id` nulo), o fallback `"local"` mantém o segredo em memória durante o processo; nos workers (`process` work pool), cada flow run executa em subprocesso isolado com UUID único.
- **Pendência para Fase 03**: implementar Flow 02 (`src/calango/flows/indenizacao.py` consumindo exclusivamente `carteira_snapshots` e `coletas_municipios` de uma coleta `CONCLUIDA`), `prefect.yaml` e `scripts/bootstrap.py` idempotente (Work Pool, Secret Block, deployments, schedule 06:00 e Automation com filtro por `deployment_id` e parâmetro Jinja).

