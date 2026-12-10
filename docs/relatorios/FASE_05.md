# Relatório da Fase 05 — Revisão Estática Integral e Documentação

## 1. Matriz de Conformidade Estática (Código vs PDF Original e Decisões Aprovadas)

| Área | Verificação | Status | Referência |
|---|---|---|---|
| **Prefect 3.7.6 & Python 3.12** | Imagem oficial `prefecthq/prefect:3.7.6-python3.12`, `PREFECT_SERVER_DATABASE_CONNECTION_URL`, `prefect.yaml` v3 (`schedules`, `set_working_directory`), `Secret.asave/aload`, `Automation`/`EventTrigger`/`RunDeployment` | Conforme (validação prática na Fase 06) | `Dockerfile`, `docker-compose.yml`, `prefect.yaml`, `scripts/bootstrap.py` |
| **Infraestrutura & Permissões** | Postgres 16 com bancos/roles isolados (`REVOKE ALL FROM PUBLIC`), `prefect-server` inline sem Redis, 2 workers `process` não-root (`calango:1000`), healthchecks, portas em `127.0.0.1`, `setup.sh` ordenado | Conforme | `Dockerfile`, `docker-compose.yml`, `db/init/*`, `scripts/setup.sh` |
| **Carteira & Snapshot** | `carteira.csv` original preservado (`0444` na imagem), leitura somente leitura, SHA-256, deduplicação por `(municipio, uf)` com consistência de coordenadas, snapshot em `carteira_snapshots` consumido exclusivamente pelo Flow 02 | Conforme | `src/calango/csv_loader.py`, `src/calango/db.py`, `src/calango/flows/indenizacao.py` |
| **Paralelismo, Retries & Rate Limit** | Tasks independentes por fonte via `.map()` + `ThreadPoolTaskRunner`, retries nativos só para `TransientWeatherError` (`exponential_backoff`), rate limit configurável por provedor (`OPEN_METEO_MAX_RPS`, `OPENWEATHER_MAX_RPS`) | Conforme | `src/calango/weather_clients.py`, `src/calango/flows/coleta.py` |
| **Datas, Precisão & Tolerância** | `data_referencia` consistente em `America/Sao_Paulo` rejeitando datas históricas/futuras, validação estrita D-30..D-1 e D..D+6 sem assumir chuva zero, limites (`> 3 °C`, `> 20%`, `< limite`, `1,2 × limite`, `< 5 mm`) em `Decimal` antes de arredondamentos, proteção contra `EM_ANDAMENTO` órfão | Conforme | `src/calango/config.py`, `src/calango/domain.py`, `src/calango/weather_clients.py`, `src/calango/flows/coleta.py` |
| **Atomicidade & Idempotência** | Transação única para `execucoes_coleta` + `carteira_snapshots`, transação única para `coletas_municipios` + atualização final, transação única `execucoes_indenizacao` (PK `coleta_run_id`) + `decisoes_indenizacao` segura sob disparos concorrentes | Conforme | `db/init/sql/02_schema_calango_agro.sql`, `src/calango/db.py` |
| **Automation & Desacoplamento** | `EventTrigger` filtrando `prefect.flow-run.Completed` + `prefect.deployment.<id>`, Jinja `{{ flow_run.id }}`, dupla validação (`Completed` na API + `CONCLUIDA` no DB), zero chamadas diretas entre flows | Conforme (validação prática Jinja na Fase 06) | `scripts/bootstrap.py`, `src/calango/flows/indenizacao.py` |
| **Segurança da API Key** | `.env` fora do Git/Docker, `OPENWEATHER_API_KEY` isolada no profile `bootstrap`, Secret Block carregado internamente em `weather_clients.py` (nunca em parâmetros/retornos), zero `raise_for_status()`, sanitização de URLs/`appid=`, varredura anti-vazamento em `collect_evidence.sh` e `generate_evidence_pdf.py` | Conforme | `.gitignore`, `.dockerignore`, `docker-compose.yml`, `src/calango/weather_clients.py`, `scripts/collect_evidence.sh`, `scripts/generate_evidence_pdf.py` |
| **Cenário Chave Inválida & Isolamento** | Pausa automática do agendamento antes do teste, `origem_cenario=TESTE_CHAVE_INVALIDA`, restauração garantida via `trap ... EXIT INT TERM` e procedimento manual documentado | Conforme (corrigido nesta fase) | `scripts/collect_evidence.sh`, `docs/evidencias/GUIA_CAPTURAS.md`, `README.md` |
| **Evidências & PDF** | 7 grupos obrigatórios completos, 3 cenários previstos, bloqueio de geração se faltar evidência ou vazar segredo, orientação de revisão visual | Conforme | `docs/evidencias/manifest.json`, `docs/evidencias/GUIA_CAPTURAS.md`, `scripts/generate_evidence_pdf.py` |
| **Documentação (`README.md`)** | Arquitetura Mermaid, pré-requisitos, `.env`, setup, regras, resposta individual aos 6 problemas da seção 1.1, segurança, demonstração, recuperação e encerramento | Conforme | `README.md` |

---

## 2. Correções Aplicadas na Fase 05

1. **`scripts/collect_evidence.sh` (G01 — Prefect 3.7.6)**: substituído `prefect worker ls` (inexistente no CLI do Prefect 3) por `prefect work-pool ls`, `prefect work-pool inspect` e consulta oficial via SDK `client.read_workers_for_work_pool(...)`.
2. **`scripts/collect_evidence.sh` (Cenário chave inválida)**: adicionada pausa do agendamento de `coleta-climatica/coleta-climatica-diaria` antes de alterar o Secret Block e restauração conjunta (Secret Block + reativação do agendamento via `bootstrap`) dentro de `restore_secret_and_schedule` com `trap ... EXIT INT TERM`.
3. **`scripts/collect_evidence.sh` (G06 — ordem de imports Prefect 3)**: adicionado `import prefect` antes de importar `FlowRunFilter` e `FlowRunFilterDeploymentId`.
4. **`docs/evidencias/GUIA_CAPTURAS.md`**: incluídos procedimento de pausa/restauração do agendamento, comandos de recuperação manual caso o `trap` falhe e checklist de revisão visual dos screenshots.
5. **`README.md`**: criado integralmente com diagrama Mermaid, cobertura individual de todos os 6 problemas da seção 1.1 do PDF e procedimentos operacionais completos.

---

## 3. Revisão de `.gitignore` e `.dockerignore`

- **`.gitignore`**: ignora `.env` e `.env.*` (mantendo `.env.example`), caches Python, `.venv` e arquivos de IDE. **Permite versionamento** de `carteira.csv`, `evidencias.pdf`, `docs/evidencias/manifest.json`, `docs/relatorios/` e todo o código-fonte, sem risco de versionar credenciais.
- **`.dockerignore`**: bloqueia `.env`, `.env.*`, `.git/`, `docs/`, `README.md`, `evidencias.pdf` e `Atividade 03 - Prefect.pdf`, mantendo a imagem dos workers limpa e sem credenciais.

---

## 4. Riscos e Pendências para a Fase 06

- **P01 (Prefect 3.7.6 — Jinja na Automation)**: confirmar em execução real se `{{ flow_run.id }}` resolve o UUID da coleta no `RunDeployment` ou se exige `{{ event.resource.id.replace('prefect.flow-run.', '') }}`.
- **P02 (Prefect 3.7.6 — `client.update_automation`)**: confirmar se a segunda execução de `bootstrap.py` (idempotência) aceita instância de `Automation` em `client.update_automation(primary.id, automation_spec)`.
- **P03 (Prefect 3.7.6 — `PREFECT_SERVER_ENCRYPTION_KEY`)**: confirmar inicialização limpa do servidor com chave Fernet configurada no `.env`.
- **P04 (Open-Meteo — `current_units.temperature_2m`)**: confirmar retorno exato `"°C"` em execução real.
- **P05 (Permissões de scripts)**: executar `chmod +x scripts/*.sh db/init/01_init_roles_and_dbs.sh` na abertura da Fase 06.

---

## 5. Roteiro Sequencial da Fase 06 (Execução Demonstrativa Autorizada)

### Passo 1 — Preparar `.env` e permissões
```bash
cp .env.example .env
# Preencher senhas, PREFECT_SERVER_ENCRYPTION_KEY (Fernet) e OPENWEATHER_API_KEY real no .env
chmod +x scripts/*.sh db/init/01_init_roles_and_dbs.sh
mkdir -p docs/evidencias/screenshots
```
- **Validação**: `.env` não aparece em `git status` (quando Git for inicializado na Fase 07).

### Passo 2 — Subir ambiente e validar idempotência do bootstrap
```bash
./scripts/setup.sh
docker compose --profile bootstrap run --rm bootstrap
```
- **Resultado esperado**: `postgres`, `prefect-server`, `worker-1` e `worker-2` em estado `healthy`; segunda execução do `bootstrap` não duplica Work Pool, deployments, schedules nem Automation.
- **Screenshots (UI `http://127.0.0.1:4200`)**:
  - `01_work_pool_workers_online.png` (Work Pool `calango-pool` com `worker-1` e `worker-2` Online)
  - `02_secret_block_mascarado.png` (Secret Block `openweather-api-key` mascarado)
  - `03_agendamento_coleta_0600.png` (Deployment `coleta-climatica-diaria` com `0 6 * * *` e `America/Sao_Paulo`)
  - `05a_automation_configurada.png` (Automation `disparar-indenizacao-apos-coleta`)

### Passo 3 — Cenário 1: Coleta Real + Disparo Automático da Indenização
```bash
./scripts/run_coleta.sh --cenario REAL --watch
./scripts/inspect_audit.sh --cenario REAL
```
- **Resultado esperado**: Flow 01 termina `Completed` com tasks `coletar-open-meteo` e `coletar-openweather` em paralelo; Automation dispara automaticamente Flow 02 passando `coleta_run_id`; Flow 02 termina `Completed` gravando 40 decisões em `decisoes_indenizacao`.
- **Validação extra de idempotência**: confirmar que reexecutar Flow 02 com o mesmo `coleta_run_id` não duplica linhas em `decisoes_indenizacao`.
- **Screenshots**:
  - `04a_coleta_tasks_paralelas.png`
  - `04b_coleta_logs_suspeitos_falhos.png`
  - `05b_indenizacao_disparada_logs.png`
  - `07_auditoria_postgres.png` (saída de `./scripts/inspect_audit.sh --run-id <UUID_COLETA_REAL>`)

### Passo 4 — Cenário 3: Falha com Chave Inválida + Coleta de Artefatos Sanitizados
```bash
./scripts/collect_evidence.sh \
  --coleta-run-id <UUID_COLETA_REAL> \
  --indenizacao-run-id <UUID_INDENIZACAO_REAL> \
  --data <YYYY-MM-DD> \
  --cenario-chave-invalida
```
- **Resultado esperado**: agendamento pausado → chave alterada temporariamente → coleta `TESTE_CHAVE_INVALIDA` termina em `Failed` (HTTP 401 sanitizado, sem URL/chave) → `0` disparos de indenização comprovados via API Prefect e SQL → Secret Block e agendamento restaurados automaticamente → 7 arquivos `.txt` gerados em `docs/evidencias/artifacts/` com varredura de segurança `[OK]`.
- **Screenshots**:
  - `06a_coleta_failed_chave_invalida.png`
  - `06b_ausencia_disparo_indenizacao.png`

### Passo 5 — Conferência Final Pré-Fase 07
- Revisar visualmente todos os screenshots em `docs/evidencias/screenshots/` (legibilidade e ausência de segredos).
- Atualizar `metadata` e `cenarios` em `docs/evidencias/manifest.json` com os UUIDs e datas reais.
- Verificar preservação de `carteira.csv` e restauração do agendamento (`prefect deployment inspect`).

