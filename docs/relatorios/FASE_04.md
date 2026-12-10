# Relatório da Fase 04 — Scripts Operacionais e Evidências

## 1. Arquivos Criados

- `scripts/setup.sh` — Inicialização ordenada do ambiente: valida `.env`, ajusta permissão de `db/init/01_init_roles_and_dbs.sh`, faz build da imagem dos workers, sobe `postgres` e `prefect-server`, aguarda healthchecks `healthy`, executa `bootstrap` idempotente e sobe `worker-1` e `worker-2`.
- `scripts/run_coleta.sh` — Dispara manualmente apenas `coleta-climatica/coleta-climatica-diaria` (nunca chama o Flow 02 diretamente), com suporte a `--cenario`, `--csv-path` e `--watch`.
- `scripts/inspect_audit.sh` — Consultas SQL de auditoria no banco `calango_agro` filtráveis por `--data`, `--run-id` e `--cenario`, exibindo as 5 tabelas (`execucoes_coleta`, `carteira_snapshots`, `coletas_municipios`, `execucoes_indenizacao` e `decisoes_indenizacao`).
- `scripts/collect_evidence.sh` — Coleta evidências reais e sanitizadas em `docs/evidencias/artifacts/` para os 7 grupos obrigatórios, suporta o cenário controlado `--cenario-chave-invalida` com restauração garantida do Secret Block via `trap ... EXIT INT TERM` e executa verificação final anti-vazamento de credenciais.
- `scripts/generate_evidence_pdf.py` — Gerador de `evidencias.pdf` na raiz usando ReportLab (`NumberedCanvas` com paginação `Página X de Y`), capa acadêmica configurável, resumo da arquitetura, tabela de cenários, 7 seções obrigatórias, redimensionamento legível de screenshots, blocos de logs/SQL e conclusão. Bloqueia a geração se houver evidências obrigatórias ausentes ou qualquer padrão de credencial exposta.
- `requirements-evidence.txt` — Dependências versionadas de host para geração do PDF (`reportlab==4.3.1`, `Pillow==11.1.0`), mantendo a imagem dos workers enxuta.
- `docs/evidencias/manifest.json` — Manifesto estruturado dos 7 grupos obrigatórios (Seção 5 do PDF original) e 3 cenários (`coleta_real`, `falha_parcial_controlada`, `falha_chave_invalida`).
- `docs/evidencias/GUIA_CAPTURAS.md` — Roteiro passo a passo de execução, telas da Prefect UI, nomes exatos dos screenshots, isolamento de cenários controlados e restauração segura da credencial.

---

## 2. Decisões Técnicas da Fase 04

- **Isolamento de cenários controlados**: todas as execuções controladas utilizam `origem_cenario` explícito (`TESTE_FALHA_PARCIAL`, `TESTE_CHAVE_INVALIDA`), mantendo intactos os registros `REAL` e preservando `carteira.csv` original.
- **Restauração garantida da credencial**: o cenário de chave inválida em `collect_evidence.sh` registra `trap restore_secret_block EXIT INT TERM`, garantindo restauração do Secret Block `openweather-api-key` via `bootstrap` mesmo em caso de erro ou interrupção (`Ctrl+C`).
- **Sanitização dupla**: `collect_evidence.sh` sanitiza todos os streams de saída e aplica varredura pós-coleta; `generate_evidence_pdf.py` revalida todos os artefatos textuais e o `manifest.json` contra `appid=` não mascarado e segredos do `.env` antes de gerar o PDF.
- **Bloqueio de PDF incompleto**: `generate_evidence_pdf.py` aborta com código de saída `1` e lista detalhada caso qualquer screenshot, artefato textual obrigatório ou UUID de cenário esteja ausente/pendente, impedindo fabricação de evidências.

---

## 3. Revisão Estática

- Os 7 grupos de evidências da Seção 5 do enunciado estão integralmente mapeados entre `collect_evidence.sh`, `manifest.json`, `GUIA_CAPTURAS.md` e `generate_evidence_pdf.py`.
- `run_coleta.sh` nunca invoca Flow 02 diretamente.
- `inspect_audit.sh` não expõe senha do banco na linha de comando (usa `-e PGPASSWORD=...`) e utiliza variáveis `psql -v` para filtros.
- Nenhuma credencial real foi inserida em qualquer arquivo.
- `evidencias.pdf` não foi gerado nesta fase e nenhum comando operacional, build, container, chamada de API ou operação Git foi executado.

---

## 4. Desvios, Riscos e Pendências

- **Desvios**: nenhum; adição de `requirements-evidence.txt` apenas para isolar ReportLab/Pillow da imagem Docker dos workers.
- **Risco 1 (Permissões de execução)**: os scripts `scripts/*.sh` precisarão de `chmod +x` na Fase 06 antes da execução direta (ou execução via `bash scripts/...`).
- **Risco 2 (Filtros Prefect CLI/SDK em `collect_evidence.sh`)**: confirmar na Fase 06 a saída de `prefect worker ls` e o filtro `FlowRunFilterDeploymentId` na versão 3.7.6.
- **Pendência para Fase 05**: realizar revisão estática geral de todo o projeto (segurança, requisitos, consistência) e escrever `README.md` completo (incluindo resposta individual a cada problema da seção 1.1 do PDF).

