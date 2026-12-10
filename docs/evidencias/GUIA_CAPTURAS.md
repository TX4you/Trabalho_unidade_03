# Guia de Capturas e Coleta de Evidências — Calango Agro

Este guia orienta a coleta de evidências **reais** na Fase 06 para geração do `evidencias.pdf` na Fase 07.
**Nunca fabrique dados, logs ou prints e nunca exponha a chave da API OpenWeatherMap.**

---

## Pré-requisitos

1. `.env` preenchido localmente a partir de `.env.example` (com `OPENWEATHER_API_KEY` real).
2. Ambiente iniciado via:
   ```bash
   ./scripts/setup.sh
   ```
3. Prefect UI acessível em `http://127.0.0.1:4200`.
4. Diretório de screenshots criado:
   ```bash
   mkdir -p docs/evidencias/screenshots
   ```

---

## Cenário 1 — Coleta Real (`origem_cenario=REAL`)

1. Dispare apenas o deployment de coleta (a indenização será disparada automaticamente pela Automation):
   ```bash
   ./scripts/run_coleta.sh --cenario REAL --watch
   ```
2. Anote o `coleta_run_id` exibido e aguarde a Automation disparar `calculo-indenizacao-auto` (anote o `indenizacao_run_id` na UI ou via `./scripts/inspect_audit.sh --cenario REAL`).
3. Capture os screenshots na Prefect UI (`http://127.0.0.1:4200`) salvando exatamente com os nomes abaixo:
   - `docs/evidencias/screenshots/01_work_pool_workers_online.png`: menu **Work Pools → `calango-pool` → Workers** exibindo `worker-1` e `worker-2` como **Online**.
   - `docs/evidencias/screenshots/02_secret_block_mascarado.png`: menu **Blocks → `openweather-api-key`** mostrando o valor mascarado (`********`).
   - `docs/evidencias/screenshots/03_agendamento_coleta_0600.png`: menu **Deployments → `coleta-climatica-diaria`** exibindo schedule `0 6 * * *` e timezone `America/Sao_Paulo`.
   - `docs/evidencias/screenshots/04a_coleta_tasks_paralelas.png`: menu **Runs → `<coleta_run_id>` → Timeline / Task Runs** mostrando `coletar-open-meteo` e `coletar-openweather` em paralelo.
   - `docs/evidencias/screenshots/04b_coleta_logs_suspeitos_falhos.png`: menu **Runs → `<coleta_run_id>` → Logs** mostrando municípios `SUSPEITO`/`FALHA` (se houver) e resumo consolidado.
   - `docs/evidencias/screenshots/05a_automation_configurada.png`: menu **Automations → `disparar-indenizacao-apos-coleta`** exibindo o trigger `prefect.flow-run.Completed` filtrado pelo deployment de coleta e ação `RunDeployment`.
   - `docs/evidencias/screenshots/05b_indenizacao_disparada_logs.png`: menu **Runs → `<indenizacao_run_id>` → Logs** mostrando `INDENIZACAO`, `ALERTA`, `CONFERENCIA_MANUAL`, `NORMAL` e resumo final.
   - `docs/evidencias/screenshots/07_auditoria_postgres.png`: captura do terminal executando `./scripts/inspect_audit.sh --run-id <coleta_run_id>` evidenciando as 5 tabelas de auditoria no banco `calango_agro`.

---

## Cenário 2 — Falha Parcial Controlada (`origem_cenario=TESTE_FALHA_PARCIAL`, opcional/isolado)

Use **somente** se a coleta real do dia tiver 0 municípios suspeitos/falhos e desejar demonstrar tolerância a falha pontual (`<= 20%`) sem alterar `carteira.csv` nem misturar com dados reais:

1. Identifique a execução sempre com `--cenario TESTE_FALHA_PARCIAL` para manter isolamento total na coluna `execucoes_coleta.origem_cenario`.
2. Registre claramente no `manifest.json` (`cenarios.falha_parcial_controlada`) que se trata de cenário controlado isolado.
3. Nunca modifique `carteira.csv` original na raiz.

---

## Cenário 3 — Falha Generalizada com Chave Inválida (`origem_cenario=TESTE_CHAVE_INVALIDA`)

O script `scripts/collect_evidence.sh --cenario-chave-invalida` executa este cenário de forma segura:
- **Pausa o agendamento** de `coleta-climatica/coleta-climatica-diaria` antes de alterar o Secret Block, evitando que uma coleta agendada rode com chave inválida.
- Altera temporariamente o Secret Block `openweather-api-key` para `CHAVE_INVALIDA_TESTE_CONTROLADO`.
- Configura `trap restore_secret_and_schedule EXIT INT TERM` para **garantir restauração automática da chave real a partir do `.env` e reativação do agendamento**, mesmo em caso de interrupção (`Ctrl+C`) ou erro.
- Dispara `coleta-climatica-diaria` com `origem_cenario=TESTE_CHAVE_INVALIDA` (todas as chamadas OpenWeatherMap retornam HTTP 401 sem retry → taxa de falha 100% > 20% → flow termina em `Failed`).
- Restaura o Secret Block original e o agendamento automaticamente.

### Recuperação manual (caso o `trap` falhe)

```bash
docker compose --profile bootstrap run --rm bootstrap
docker compose exec -T worker-1 prefect deployment schedule resume "coleta-climatica/coleta-climatica-diaria" --all
docker compose exec -T worker-1 prefect deployment inspect "coleta-climatica/coleta-climatica-diaria"
```

### Revisão visual obrigatória dos screenshots

Antes de executar `generate_evidence_pdf.py`, abra cada arquivo em `docs/evidencias/screenshots/` e confirme:
1. Texto legível em página A4 (evite telas ultrawide sem zoom; prefira janela ~1280×800).
2. Ausência total da chave `OPENWEATHER_API_KEY`, senhas ou URLs autenticadas em qualquer captura.

Execute a coleta consolidada de artefatos textuais sanitizados:

```bash
./scripts/collect_evidence.sh \
  --coleta-run-id <UUID_COLETA_REAL> \
  --indenizacao-run-id <UUID_INDENIZACAO_REAL> \
  --data <YYYY-MM-DD> \
  --cenario-chave-invalida
```

Em seguida, capture na Prefect UI:
- `docs/evidencias/screenshots/06a_coleta_failed_chave_invalida.png`: run `<UUID_FALHA>` em estado **Failed** com log sanitizado (sem URL nem chave).
- `docs/evidencias/screenshots/06b_ausencia_disparo_indenizacao.png`: tela **Runs** filtrada por `calculo-indenizacao-auto` comprovando que nenhuma execução foi disparada para a coleta `Failed`.

---

## Geração do PDF Final (Fase 07)

1. Atualize os campos `metadata` e `cenarios` em `docs/evidencias/manifest.json` com os dados reais das runs.
2. Instale as dependências de geração do PDF em ambiente virtual local (se necessário):
   ```bash
   pip install -r requirements-evidence.txt
   ```
3. Gere e valide o PDF definitivo na raiz:
   ```bash
   python3 scripts/generate_evidence_pdf.py
   ```
   O script **impede** a geração se qualquer screenshot ou artefato obrigatório estiver ausente ou se detectar qualquer padrão de credencial não mascarada.

