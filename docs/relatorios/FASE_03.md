# Relatório da Fase 03 — Indenização e Automation

## 1. Arquivos Criados e Alterados

- `src/calango/domain.py` *(alterado)* — Adicionados modelos `ExecucaoColetaAudit`, `DecisaoApolice`, `ResumoIndenizacao` e função pura `avaliar_apolice` com as 4 regras de negócio na ordem oficial usando `Decimal` exato (sem arredondamento prévio de limites; arredondamento `ROUND_HALF_UP` para 2 casas somente no valor financeiro final da indenização).
- `src/calango/db.py` *(alterado)* — Adicionados `carregar_contexto_coleta_concluida` (exige `status = 'CONCLUIDA'`, carrega exclusivamente `carteira_snapshots` e `coletas_municipios` daquele `coleta_run_id` e valida completude) e `persistir_indenizacao_atomica_idempotente` (transação única com `INSERT INTO execucoes_indenizacao ... ON CONFLICT (coleta_run_id) DO NOTHING RETURNING` + `decisoes_indenizacao`, garantindo atomicidade e idempotência mesmo em disparos concorrentes).
- `src/calango/flows/indenizacao.py` *(criado)* — Flow 02 (`calculo-indenizacao`) independente, sem importação nem chamada direta ao Flow 01:
  - `confirmar_coleta_completed_prefect_task`: valida via API do Prefect (`client.read_flow_run`) que `coleta_run_id` está em estado `Completed`.
  - `carregar_snapshot_e_coletas_task`: carrega exclusivamente snapshot e medições da coleta `CONCLUIDA` no PostgreSQL (nunca relê `carteira.csv`).
  - `calcular_decisoes_task`: garante decisão individual para 100% das apólices do snapshot.
  - `persistir_e_registrar_decisoes_task`: persiste atomicamente, trata reexecução idempotente e registra decisões individuais (`INDENIZACAO`, `ALERTA`, `CONFERENCIA_MANUAL`, `NORMAL`) e totais nos logs.
- `prefect.yaml` *(criado)* — Deployments `coleta-climatica-diaria` (cron `0 6 * * *`, `timezone: America/Sao_Paulo`, `active: true`) e `calculo-indenizacao-auto` (`schedules: []`), ambos no Work Pool `calango-pool` com `set_working_directory: /app`.
- `scripts/bootstrap.py` *(criado)* — Provisionamento idempotente via Prefect 3.7.6:
  - Garante Work Pool `calango-pool` (`type="process"`).
  - Provisiona `Secret("openweather-api-key")` via `asave` quando `OPENWEATHER_API_KEY` válida é informada, ou preserva o Secret Block existente via `aload` quando omitida/placeholder (sem nunca expor a chave).
  - Aplica deployments e schedule via `prefect --no-prompt deploy --all`.
  - Cria ou atualiza a Automation `disparar-indenizacao-apos-coleta` (`EventTrigger` filtrando `prefect.flow-run.Completed` + `prefect.resource.role=deployment` + `prefect.resource.id=prefect.deployment.<coleta_dep.id>` e `RunDeployment` passando `coleta_run_id` via `{"__prefect_kind": "jinja", "template": "{{ flow_run.id }}"}`), removendo eventuais duplicatas por nome.
- `docker-compose.yml` *(alterado)* — Ajustada variável `OPENWEATHER_API_KEY` do serviço `bootstrap` de `:?` para `:-` para permitir reexecuções idempotentes preservando o Secret Block existente.

---

## 2. Revisão Estática e Compatibilidade Prefect 3.7.6

- **Desacoplamento**: Flow 01 e Flow 02 não se importam nem se chamam diretamente; apenas `coleta_run_id` trafega pela Automation.
- **Ordem das regras (Decimal sem arredondamento prévio)**:
  1. `SUSPEITO` ou `FALHA` (ou chuva nula) → `CONFERENCIA_MANUAL` (`R$ 0.00`).
  2. `acumulado < limite` → `INDENIZACAO = valor_segurado × fator` (`ROUND_HALF_UP`, 2 casas).
  3. `limite ≤ acumulado ≤ 1,2 × limite` e `previsao < 5` → `ALERTA` (`R$ 0.00`).
  4. Demais → `NORMAL` (`R$ 0.00`).
- **Concorrência e idempotência**: a chave primária `execucoes_indenizacao(coleta_run_id)` serializa inserções concorrentes no PostgreSQL; apenas a primeira transação grava `execucoes_indenizacao` e `decisoes_indenizacao`, enquanto disparos repetidos/concorrentes retornam o resumo já persistido sem duplicar linhas.
- **Segurança**: nenhuma credencial exposta; `asave`/`aload` utilizados no contexto assíncrono do bootstrap; nenhum pagamento real implementado.
- **Compatibilidade Prefect 3.7.6 confirmada estaticamente**: `prefect.yaml` (`schedules`, `set_working_directory`), `Secret.asave`/`aload`, `WorkPoolCreate`, `Automation`, `EventTrigger`, `Posture.Reactive`, `RunDeployment`, `client.read_flow_run`, `client.read_automations_by_name`, `client.update_automation`, `client.create_automation`.

---

## 3. Desvios, Incertezas e Pendências

- **Desvio pontual justificado**: ajuste mínimo em `docker-compose.yml` (`OPENWEATHER_API_KEY: ${OPENWEATHER_API_KEY:-}` no serviço `bootstrap`) para atender à diretriz da Fase 03 de preservar o Secret Block existente quando nenhuma nova chave for informada.
- **Incertezas a validar em execução real (Fase 06)**:
  1. Renderização do parâmetro Jinja `{"__prefect_kind": "jinja", "template": "{{ flow_run.id }}"}` no `RunDeployment` do Prefect 3.7.6 OSS (caso a estrutura de contexto do evento exija `{{ event.resource.id.replace('prefect.flow-run.', '') }}`, será ajustado na validação da Fase 06).
  2. Assinatura exata de `client.update_automation(primary.id, automation_spec)` com instância de `Automation` (vs `AutomationCore`) na versão 3.7.6.
- **Pendência para Fase 04**: implementar scripts operacionais (`run_coleta.sh`, `inspect_audit.sh`), coleta de evidências (`collect_evidence.sh`), gerador de PDF (`generate_evidence_pdf.py`) e manifesto (`docs/evidencias/manifest.json`).

