# Relatório da Fase 06 — Correção 02 (Cenários Controlados Isolados e Auditoria)

## 1. Contexto

A execução `REAL` em homologação foi concluída com sucesso (20 municípios, 43 tasks, 2 suspeitos, 0 falhas, Automation disparada, 40 apólices processadas: 11 indenizações totalizando R\$ 293.550,00, 4 conferências manuais, 25 normais e 0 alertas). Todos os registros e a lógica de negócio do cenário `REAL` foram preservados integralmente.

---

## 2. Alterações Implementadas

| Arquivo | Alteração |
|---|---|
| `src/calango/config.py` | Adicionados `OPENWEATHER_INVALID_SECRET_BLOCK_NAME = "openweather-api-key-invalida"`, `ALLOWED_SCENARIOS` (`REAL`, `TESTE_FALHA_PARCIAL`, `TESTE_CHAVE_INVALIDA`, `TESTE_ALERTA`) e `validate_scenario()` (padrão `REAL`). |
| `src/calango/weather_clients.py` | Cache de Secret Block indexado por `(flow_run_id, block_name)`; implementados os 3 cenários controlados isolados sem alterar o caminho `REAL`:<br>• `TESTE_FALHA_PARCIAL`: falha determinística apenas no OpenWeatherMap em exatamente 4 municípios (`Uberlândia`, `Uberaba`, `Patos de Minas`, `Unaí`), preservando Open-Meteo (20/20) e os demais 16 municípios (taxa 4/20 = 20%, `Completed`, Automation disparada, `>= 8` apólices em `CONFERENCIA_MANUAL`).<br>• `TESTE_CHAVE_INVALIDA`: carrega exclusivamente o Secret Block `openweather-api-key-invalida` e realiza chamadas reais ao OpenWeatherMap (HTTP 401 sanitizado, 100% falhas, `Failed`, 0 disparos de indenização), sem nunca tocar em `openweather-api-key` nem no agendamento regular.<br>• `TESTE_ALERTA`: valores climáticos controlados determinísticos para `Uberlândia/MG` (`180,00 mm` acumulado, `2,50 mm` previsto, `24,00 °C` em ambas as fontes), levando `AGR-0001` e `AGR-0002` a `ALERTA` pelas regras inalteradas do Flow 02. |
| `src/calango/flows/coleta.py` | Validação de `origem_cenario` via `validate_scenario()` na entrada do flow e repasse via `unmapped(cenario_validado)` para `coletar_open_meteo_task` e `coletar_openweather_task`. |
| `scripts/bootstrap.py` | Adicionada `ensure_invalid_secret_block()` para provisionar idempotentemente `openweather-api-key-invalida`, preservando integralmente `openweather-api-key`. |
| `scripts/run_coleta.sh` | Suporte e validação para `--cenario REAL|TESTE_FALHA_PARCIAL|TESTE_CHAVE_INVALIDA|TESTE_ALERTA`. |
| `scripts/collect_evidence.sh` | Removida alteração/pausa da chave real e do agendamento; `--cenario-chave-invalida` dispara `TESTE_CHAVE_INVALIDA` com Secret Block exclusivo; adicionados aguardo assíncrono (`AUTOMATION_SETTLE_SECONDS=10`) e paginação completa (`limit=200`, `offset`) na API do Prefect para comprovar 0 disparos de Flow 02 após `Failed`; adicionados argumentos opcionais `--falha-parcial-run-id`, `--alerta-run-id` e `--alerta-indenizacao-run-id`. |
| `docs/evidencias/manifest.json` | Adicionado cenário `teste_alerta` e artefatos opcionais `04c_teste_falha_parcial.txt` e `05c_teste_alerta.txt`. |
| `docs/evidencias/GUIA_CAPTURAS.md` e `README.md` | Atualizados com os 4 cenários, remoção de manipulação da chave real/schedule e instruções atualizadas de coleta. |

---

## 3. Revisão Estática de Segurança e Auditoria (`db.py`)

- **`src/calango/db.py` (sem necessidade de alteração)**: todas as queries de leitura e escrita (`execucoes_coleta`, `carteira_snapshots`, `coletas_municipios`, `execucoes_indenizacao`, `decisoes_indenizacao`) são isoladas estritamente por `coleta_run_id` (UUID único por execução). Novas execuções controladas jamais sobrescrevem ou apagam snapshots, coletas ou decisões da execução `REAL` já persistida.
- **Lógica `REAL` intocada**: `src/calango/domain.py` e `src/calango/flows/indenizacao.py` não sofreram qualquer alteração; os ramos controlados em `weather_clients.py` só são acionados quando `origem_cenario != "REAL"`.
- **Credenciais e agendamento preservados**: `openweather-api-key` e o cron `0 6 * * *` (`America/Sao_Paulo`) nunca são modificados em nenhum cenário de teste. Nenhuma credencial é exposta em logs, parâmetros ou exceções.
- **Preservação do CSV**: `carteira.csv` permanece intacto.
- **Compatibilidade Prefect 3.7.6**: mantida integralmente (`AutomationCore`, `Secret.asave/aload`, `.map()`/`unmapped`, `read_flow_runs(limit=..., offset=...)`).

---

## 4. Nota Operacional para Homologação

Como o código em `src/calango/` e `scripts/bootstrap.py` fica incorporado à imagem Docker (`calango-agro-worker:3.7.6`), após aprovação e publicação no Git, na máquina de homologação será necessário:
1. `git pull`
2. Rebuild da imagem dos workers (`docker compose build worker-1`) e recriação de `worker-1` e `worker-2` (`docker compose up -d worker-1 worker-2`) — preservando o volume `postgres_data` e os resultados `REAL`.
3. Reexecução idempotente do `bootstrap` (`docker compose --profile bootstrap run --rm bootstrap`) para provisionar `openweather-api-key-invalida` (preservando `openweather-api-key` e os dados existentes).

