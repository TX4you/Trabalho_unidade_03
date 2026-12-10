# Relatório da Fase 01 — Infraestrutura

## 1. Arquivos Criados

- `docs/relatorios/FASE_00.md` — Relatório aprovado da Fase 00 com as correções obrigatórias incorporadas.
- `Dockerfile` — Imagem customizada sobre `prefecthq/prefect:3.7.6-python3.12`, usuário não-root `calango` (UID/GID 1000), `carteira.csv` em modo somente leitura (`0444`) e `PYTHONPATH=/app/src`.
- `docker-compose.yml` — Stack com `postgres` (`postgres:16-alpine`), `prefect-server` (`prefecthq/prefect:3.7.6-python3.12`), `worker-1`, `worker-2` (Work Pool `process`) e serviço `bootstrap` sob `profiles: ["bootstrap"]`.
- `requirements.txt` — Dependências de runtime versionadas (`requests==2.32.3`, `psycopg[binary]==3.2.4`, `psycopg-pool==3.2.6`, `tzdata==2025.1`).
- `db/init/01_init_roles_and_dbs.sh` — Inicialização idempotente de roles sem superusuário (`PREFECT_DB_USER`, `CALANGO_DB_USER`), bancos (`prefect`, `calango_agro`), isolamento via `REVOKE ALL FROM PUBLIC` e aplicação do DDL sob `SET ROLE`.
- `db/init/sql/02_schema_calango_agro.sql` — DDL completo do domínio (`execucoes_coleta`, `carteira_snapshots`, `coletas_municipios`, `execucoes_indenizacao`, `decisoes_indenizacao`).
- `.env.example` — Template completo sem credenciais, com variáveis de banco, Prefect, criptografia, rate limit por provedor e concorrência.
- `.gitignore` — Ignora `.env`, `.env.*` (exceto `.env.example`), caches Python e arquivos de IDE.
- `.dockerignore` — Bloqueia `.env`, `.env.*`, `.git/`, `docs/`, `evidencias.pdf` e artefatos locais no build da imagem.

---

## 2. Decisões Técnicas da Fase 01

- **Isolamento de credenciais**: `OPENWEATHER_API_KEY` existe apenas no serviço efêmero `bootstrap` (`profiles: ["bootstrap"]`) e nunca é exposta a `worker-1`, `worker-2` ou `prefect-server`.
- **Isolamento de bancos e roles**: `prefect-server` conecta apenas com `PREFECT_DB_USER` ao banco `prefect`; workers conectam apenas com `CALANGO_DB_USER` ao banco `calango_agro`. `REVOKE ALL ON DATABASE/SCHEMA public FROM PUBLIC` impede acesso cruzado.
- **Precisão e auditoria no DDL**:
  - `carteira_snapshots` persiste o snapshot integral da carteira + `carteira_sha256` por `coleta_run_id` para consumo exclusivo do Flow 02.
  - `coletas_municipios` separa `status_open_meteo` e `status_openweather` (refletindo tasks independentes por fonte) e usa alta precisão numérica (`NUMERIC(12,4)` / `NUMERIC(8,4)`) para avaliação antes de arredondamentos.
  - `execucoes_indenizacao` (`coleta_run_id` PK) + `decisoes_indenizacao` (`FK` para `execucoes_indenizacao` e `UNIQUE(coleta_run_id, apolice)`) suportam gravação atômica em transação única e idempotência estrita.
- **Restrição de rede**: portas `4200` e `5432` publicadas exclusivamente em `127.0.0.1`.
- **Healthchecks sem dependências extras**: `prefect-server` valida `/api/health` via `urllib.request`; workers validam processo ativo em `/proc` via Python; Postgres valida prontidão via `pg_isready`.

---

## 3. Revisão Estática

- `carteira.csv` original preservado intacto na raiz.
- Nenhuma credencial real em arquivos versionados; `.env` bloqueado em `.gitignore` e `.dockerignore`.
- `02_schema_calango_agro.sql` posicionado em `db/init/sql/` para evitar execução automática indevida contra o banco padrão `postgres` pelo entrypoint da imagem oficial.
- `01_init_roles_and_dbs.sh` ajustado para executar `SET ROLE` + DDL em sessão única via pipe no `psql` com `ON_ERROR_STOP=1`.
- Nenhum comando operacional, build, container, chamada de API ou operação Git foi executado.

---

## 4. Desvios, Riscos e Pendências

- **Desvios**: nenhum em relação às diretrizes da Fase 01 e correções aprovadas.
- **Risco 1 (`Dockerfile` pré-Fase 02/03)**: `Dockerfile` já referencia `prefect.yaml`, `src/` e `scripts/`, que serão criados nas Fases 02–04; portanto, o build só deve ocorrer a partir da Fase 06 (conforme cronograma).
- **Risco 2 (`PREFECT_SERVER_ENCRYPTION_KEY`)**: compatibilidade exata da variável de ambiente com Prefect 3.7.6 OSS e comportamento quando vazia serão confirmados na Fase 06.
- **Pendência para Fase 02**: implementar `src/calango/` (configuração, conexão/pool Postgres, loader+hash+snapshot da carteira, clientes HTTP sanitizados com rate limit por provedor, domínio e Flow 01 com tasks independentes por fonte).
- **Pendência pré-execução (Fase 06)**: garantir permissão de leitura/execução em `db/init/01_init_roles_and_dbs.sh` (já compatível com fallback `source` do entrypoint Postgres, sem `exit`).

