# Guia de Capturas e Evidências — Calango Agro

Este guia documenta o conjunto definitivo das **28 capturas reais** armazenadas em `docs/evidencias/screenshots/` e utilizadas pelo gerador `scripts/generate_evidence_pdf.py` para produzir `evidencias.pdf` na raiz do projeto.

**Diretrizes permanentes:** nunca fabricar evidências, nunca alterar as imagens originais e nunca expor a chave da API OpenWeatherMap.

---

## Inventário Definitivo das 28 Capturas

### Infraestrutura (G01–G03)
- `docs/evidencias/screenshots/01_work_pool_workers_online.png` — Work Pool `calango-pool` com `worker-1` e `worker-2` Online (`http://127.0.0.1:4200`).
- `docs/evidencias/screenshots/02_secret_block_mascarado.png` — Secret Block `openweather-api-key` com valor mascarado (`********`).
- `docs/evidencias/screenshots/03_agendamento_coleta_0600.png` — Deployment `coleta-climatica-diaria` com cron `0 6 * * *` em `America/Sao_Paulo`.

### Coleta Paralela — REAL e TESTE_FALHA_PARCIAL (G04)
- `docs/evidencias/screenshots/04a_coleta_tasks_paralelas.png` — Timeline da coleta `REAL` com tasks independentes em paralelo.
- `docs/evidencias/screenshots/04b_coleta_logs_suspeitos_falhos.png` — Logs da coleta `REAL` com municípios suspeitos e resumo consolidado.
- `docs/evidencias/screenshots/04c_coleta_falha_parcial_timeline.png` — Timeline da coleta `TESTE_FALHA_PARCIAL` (`Completed`).
- `docs/evidencias/screenshots/04d_coleta_falha_parcial_resumo.png` — Resumo da coleta `TESTE_FALHA_PARCIAL` (4/20 falhas = 20%).
- `docs/evidencias/screenshots/04e_coleta_falha_parcial_tasks_failed.png` — Tasks individuais com falha no OpenWeatherMap sem interromper Open-Meteo nem os demais municípios.

### Automation e Indenização — REAL e TESTE_FALHA_PARCIAL (G05)
- `docs/evidencias/screenshots/05a_automation_configurada.png` — Automation `disparar-indenizacao-apos-coleta` filtrando `Completed` do deployment de coleta.
- `docs/evidencias/screenshots/05b_indenizacao_disparada_logs.png` — Logs completos da indenização `REAL` disparada pela Automation.
- `docs/evidencias/screenshots/05c_indenizacao_falha_parcial_timeline.png` — Timeline da indenização disparada em `TESTE_FALHA_PARCIAL`.
- `docs/evidencias/screenshots/05d_indenizacao_falha_parcial_resumo.png` — Resumo consolidado de `TESTE_FALHA_PARCIAL`.
- `docs/evidencias/screenshots/05e_indenizacao_falha_parcial_conferencia.png` — Logs de encaminhamento para `CONFERENCIA_MANUAL`.
- `docs/evidencias/screenshots/05f_indenizacao_falha_parcial_apolices_falhas.png` — Detalhamento das apólices dos 4 municípios falhos.

### Coleta Failed com Chave Inválida sem Disparo da Indenização (G06)
- `docs/evidencias/screenshots/06a_coleta_chave_invalida_failed.png` — Coleta `TESTE_CHAVE_INVALIDA` em estado `Failed` usando Secret Block dedicado `openweather-api-key-invalida`.
- `docs/evidencias/screenshots/06b_coleta_limite_falhas.png` — Acionamento da regra de corte `> 20%` após persistência dos resultados.
- `docs/evidencias/screenshots/06c_coleta_resumo_http401.png` — Resumo com 20/20 falhas por HTTP 401 sanitizado (sem URL nem chave).
- `docs/evidencias/screenshots/06d_coleta_municipios_falhos.png` — Logs sanitizados dos municípios falhos.
- `docs/evidencias/screenshots/06e_indenizacao_nao_disparada.png` — Comprovação de ausência de disparo de `calculo-indenizacao` após a coleta `Failed`.

### Cenário Controlado de Alerta Preventivo — TESTE_ALERTA (G07)
- `docs/evidencias/screenshots/07a_coleta_alerta_timeline.png` — Timeline da coleta `TESTE_ALERTA`.
- `docs/evidencias/screenshots/07b_coleta_alerta_resumo.png` — Resumo da coleta `TESTE_ALERTA`.
- `docs/evidencias/screenshots/07c_indenizacao_alerta_timeline.png` — Timeline da indenização disparada em `TESTE_ALERTA`.
- `docs/evidencias/screenshots/07d_indenizacao_alerta_resumo.png` — Resumo consolidado de `TESTE_ALERTA`.
- `docs/evidencias/screenshots/07e_indenizacao_alerta_detalhes.png` — Detalhamento das 2 apólices em `ALERTA` (`AGR-0001` e `AGR-0002`).

### Auditoria PostgreSQL — Banco `calango_agro` (G08)
- `docs/evidencias/screenshots/08a_postgresql_historico_coletas.png` — Histórico das 4 execuções em `execucoes_coleta`.
- `docs/evidencias/screenshots/08b_postgresql_historico_indenizacoes.png` — Junção `execucoes_coleta × execucoes_indenizacao` (3 indenizações gravadas; nenhuma para `TESTE_CHAVE_INVALIDA`).
- `docs/evidencias/screenshots/08c_postgresql_rastreabilidade.png` — Rastreabilidade por `coleta_run_id` (160 snapshots, 80 coletas municipais, 120 decisões).
- `docs/evidencias/screenshots/08d_postgresql_integridade_sha256.png` — Consistência entre os hashes SHA-256 armazenados em `carteira_snapshots` e `execucoes_coleta` (1 hash distinto, 0 divergências).

---

## Geração do PDF Definitivo

```bash
python3 scripts/generate_evidence_pdf.py \
  --manifest docs/evidencias/manifest.json \
  --output evidencias.pdf
```

O gerador valida presença e integridade das 28 imagens obrigatórias, bloqueia placeholders pendentes ou vazamento de credenciais e divide automaticamente capturas verticais longas (como `05b_indenizacao_disparada_logs.png`) em páginas consecutivas em memória, preservando os arquivos originais intactos.
