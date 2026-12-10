# Relatório da Fase 00 — Análise e Decisões Arquiteturais (Aprovado)

Baseado na leitura integral de `Atividade 03 - Prefect.pdf` e `carteira.csv`.

---

## 1. Matriz de Requisitos Rastreável ao PDF

| ID | Requisito | Origem no PDF | Solução Planejada |
|---|---|---|---|
| R01 | Coletar chuva acumulada (D-30 a D-1) e prevista (D a D+6, 7 dias) via Open-Meteo (`past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m`) | Seções 3.1 e 4 | Task independente Open-Meteo com `timezone=America/Sao_Paulo` e validação explícita de datas |
| R02 | Coletar temperatura atual via OpenWeatherMap (`units=metric`) | Seções 3.1 e 4 | Task independente OpenWeatherMap carregando internamente Secret Block `openweather-api-key` |
| R03 | Paralelizar captura entre municípios usando exclusivamente Prefect (`.map()` ou `.submit()`), sem threads manuais | Seções 1.1, 3.2 e 4 | `.map()` sobre lista deduplicada de municípios com `ThreadPoolTaskRunner` nativo do Prefect |
| R04 | Consultar cada município uma única vez por fonte (desconsiderando retries) | Seção 4 | Deduplicação por `(municipio, uf)` com validação de consistência de coordenadas antes do `.map()` |
| R05 | Retries automáticos nas tasks de captura | Seção 4 | Retries nativos do Prefect independentes por fonte (Open-Meteo e OpenWeatherMap) para erros transitórios; sem repetir fonte já bem-sucedida |
| R06 | Marcar município como `SUSPEITO` se `|temp_om - temp_owm| > 3 °C` | Seções 1.1 e 3.3 | Validação cruzada antes de arredondamentos na consolidação; suspeito não conta como falha de captura |
| R07 | Continuar em falha pontual, registrar município falho; se `falhas / municipios_distintos > 20%`, finalizar Flow 01 em `Failed` | Seções 1.1 e 3.4 | Consolidação dos estados finais por município, persistência prévia de todos os resultados (inclusive falhas) e `raise` ao final se razão > 0,20 |
| R08 | Flow 02 (indenização) disparado exclusivamente por Prefect Automation após `Completed` do deployment de coleta | Seções 3.5 e 4 | Automation `EventTrigger` (`prefect.flow-run.Completed`) filtrando `deployment_id` exato da coleta; sem agendamento próprio e sem chamada direta |
| R09 | Trafegar apenas metadados pequenos entre flows (sem datasets em Variables; limite 5.000 chars) | Seção 4 | Passagem de `coleta_run_id` via Jinja na Automation; leitura dos dados e snapshot da carteira no PostgreSQL (`calango_agro`) |
| R10 | Regras de decisão em ordem: (1) Suspeito/Falha → `CONFERENCIA_MANUAL`; (2) `acumulado < limite` → `INDENIZACAO = valor_segurado × fator`; (3) `limite ≤ acumulado ≤ 1,2 × limite` e `previsao < 5 mm` → `ALERTA`; (4) demais → `NORMAL` | Seções 3.6–3.8 | Avaliação determinística em `Decimal` antes de arredondamentos, persistindo decisões atomicamente com idempotência |
| R11 | Auditoria diária persistida e acessível por qualquer worker/container | Seções 1.1 e 4 | Banco PostgreSQL `calango_agro` compartilhado entre containers, preservando histórico, reexecuções e snapshot da carteira (SHA-256) |
| R12 | Credencial OWM em Secret Block; nunca em código, repo, logs ou mensagens de erro HTTP | Seções 1.1, 4 e 5 | `Secret("openweather-api-key")` carregado internamente no cliente OWM; sanitização obrigatória de exceptions HTTP/conexão/timeout |
| R13 | Agendamento diário da coleta às 06:00 (`America/Sao_Paulo`) | Seção 4 | Cron `0 6 * * *` com `timezone: America/Sao_Paulo` no deployment de coleta |
| R14 | Prefect 3.7.6 em Docker (Server + Postgres + Workers em Work Pool com código na imagem) | Seção 4 | `prefecthq/prefect:3.7.6-python3.12`, Docker Compose, Work Pool `process` com 2 workers |
| R15 | Entregáveis: flows, Dockerfile, Compose, script de deploy, `carteira.csv`, `README.md` (com seção 1.1), `evidencias.pdf` | Seção 5 | Estrutura na raiz do workspace + scripts operacionais, coleta de evidências e geração de PDF |

---

## 2. Análise da Estrutura e Conteúdo de `carteira.csv`

- **Dimensões**: 41 linhas (1 cabeçalho + 40 apólices), delimitador `,`, terminação CRLF (`\r\n`), codificação UTF-8 com acentuação.
- **Colunas (9)**: `apolice`, `municipio`, `uf`, `latitude`, `longitude`, `cultura`, `limite_chuva_mm`, `valor_segurado`, `fator`.
- **Integridade**:
  - 40 apólices únicas (`AGR-0001` a `AGR-0040`), todas em `MG`.
  - **20 municípios distintos**, exatamente **2 apólices por município**.
  - Coordenadas 100% consistentes por `(municipio, uf)` (`lat` `-21.7878` a `-15.4878`; `lon` `-48.2772` a `-41.5053`).
  - 9 culturas distintas; `limite_chuva_mm` de 110 a 200 mm; `valor_segurado` de R\$ 28.000 a R\$ 240.000 (total R\$ 3.536.000,00); `fator` de 0,30 a 0,50.
- **Limiar de 20%**: com 20 municípios, `falhas / 20 > 0,20` equivale a **5 ou mais municípios com falha** para marcar Flow 01 como `Failed`.

---

## 3. Arquitetura Recomendada

- PostgreSQL 16 (`postgres:16-alpine`) com bancos `prefect` e `calango_agro` e roles separadas.
- Prefect Server (`prefecthq/prefect:3.7.6-python3.12`) executando `prefect server start` com serviços de background inline (scheduler e triggers/automations), dispensando Redis, Celery ou Kubernetes.
- Dois workers (`worker-1`, `worker-2`) em Work Pool `calango-pool` (tipo `process`), construídos sobre `prefecthq/prefect:3.7.6-python3.12` com código e `carteira.csv` incorporados em `/app`.
- Serviço `bootstrap` em profile dedicado (`profiles: ["bootstrap"]`) para provisionamento idempotente, isolando `OPENWEATHER_API_KEY` dos workers.

---

## 4. Compatibilidade Técnica com Prefect 3.7.6

- Imagem oficial `prefecthq/prefect:3.7.6-python3.12` (Python 3.12).
- `PREFECT_SERVER_DATABASE_CONNECTION_URL` (preferencial no Prefect 3.7+).
- `PREFECT_SERVER_ENCRYPTION_KEY` para criptografia Fernet de `block_document` em repouso (validação prática na Fase 06).
- `prefect.yaml` com `set_working_directory: /app`, cron `0 6 * * *` e `timezone: America/Sao_Paulo`.
- `Automation`, `EventTrigger`, `RunDeployment` com `{"__prefect_kind": "jinja", "template": "{{ flow_run.id }}"}` (validação prática na Fase 06).

---

## 5. Modelagem dos Bancos e Tabelas

- Banco `prefect` (role `prefect_user`): exclusivo do Prefect Server.
- Banco `calango_agro` (role `calango_user`):
  - `execucoes_coleta`: metadados da execução, `carteira_sha256`, totais, `taxa_falha`, `origem_cenario`.
  - `carteira_snapshots`: snapshot imutável das apólices por `coleta_run_id` e `carteira_sha256` (consumido pelo Flow 02).
  - `coletas_municipios`: medições com precisão integral antes de arredondamentos, status individual por fonte (`status_open_meteo`, `status_openweather`) e consolidado (`OK`, `SUSPEITO`, `FALHA`).
  - `execucoes_indenizacao`: cabeçalho atômico e idempotente (`coleta_run_id` PK) da execução do Flow 02.
  - `decisoes_indenizacao`: decisão por apólice (`UNIQUE (coleta_run_id, apolice)`), insumos, `valor_indenizacao` e `motivo`.

---

## 6. Decisões Arquiteturais Aprovadas (D01–D09) e Correções Obrigatórias

| Código | Decisão |
|---|---|
| **D01** | Prefect Server único (`prefect server start`) sem Redis |
| **D02** | Work Pool `process` com 2 containers workers e código na imagem |
| **D03** | Dois bancos lógicos (`prefect`, `calango_agro`) com roles separadas no Postgres 16 |
| **D04** | `coleta_run_id` (UUID do Prefect) passado via Jinja na Automation |
| **D05** | Persistência atômica e idempotência por `coleta_run_id` + `UNIQUE (coleta_run_id, apolice)` |
| **D06** | `Decimal` para cálculos financeiros e avaliação de limites antes de arredondamentos |
| **D07** | Validação estrita de datas Open-Meteo, faixa física de temperatura OWM e data de referência consistente (sem datas históricas incompatíveis) |
| **D08** | Tasks independentes por fonte com retries nativos do Prefect (sem repetir fonte bem-sucedida) e rate limit configurável por provedor |
| **D09** | Secret Block carregado internamente no cliente OWM (nunca como parâmetro/retorno de task), `PREFECT_SERVER_ENCRYPTION_KEY` e sanitização estrita de erros HTTP |

### Correções Obrigatórias Incorporadas na Aprovação
1. Tasks independentes por fonte com retries nativos do Prefect e consolidação dos estados finais por município (não repetir consultas bem-sucedidas por falha da outra fonte).
2. Carregar Secret Block internamente no cliente OpenWeatherMap; nunca trafegar a chave como parâmetro ou resultado de task.
3. Confirmar sintaxe da Automation/Jinja e configuração de criptografia na versão 3.7.6.
4. Persistir snapshot da carteira e SHA-256 por `coleta_run_id`; Flow 02 deve consumir esse snapshot.
5. Avaliar limites de temperatura e chuva antes de arredondamentos.
6. Persistir decisões atomicamente e garantir idempotência.
7. Prever rate limit configurável por provedor, além da concorrência.
8. Utilizar data de referência consistente durante toda a execução; não aceitar datas históricas incompatíveis com os endpoints atuais.

---

## 7. Critérios de Conclusão das Fases

- **Fase 00**: Relatório aprovado e salvo em `docs/relatorios/FASE_00.md`.
- **Fase 01**: Infraestrutura Docker, Postgres (bancos, roles, DDL com snapshot), dependências, `.env.example`, `.gitignore`, `.dockerignore`.
- **Fase 02**: Módulos de domínio, clientes HTTP sanitizados/rate-limited, snapshot do CSV e Flow 01 com tasks independentes por fonte.
- **Fase 03**: Flow 02 (consumindo snapshot), `prefect.yaml` e `scripts/bootstrap.py` idempotente.
- **Fase 04**: Scripts operacionais, coleta de evidências e gerador de PDF.
- **Fase 05**: Revisão estática completa e `README.md` (incluindo seção 1.1).
- **Fase 06**: Execução demonstrativa autorizada e coleta de evidências reais.
- **Fase 07**: `evidencias.pdf` final na raiz e publicação no GitHub.

