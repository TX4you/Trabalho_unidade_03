# Relatório da Fase 06 — Correção 01 (Automation Schema Prefect 3.7.6)

## 1. Causa Raiz

No Prefect 3.7.6, `prefect.automations.Automation` é uma subclasse de `AutomationCore` que adiciona o campo de metadado `id: UUID | None = None`.

Ao passar uma instância de `Automation` diretamente para `client.create_automation(automation_spec)` (que serializa o objeto via `model_dump(mode="json")`), o payload enviado para `POST /api/automations/` incluía `"id": null`. O schema de entrada da API do servidor utiliza validação estrita (`extra="forbid"`) e rejeita o campo `id`, retornando:

```text
HTTP 422 — extra_forbidden
loc: ['body', 'id']
input: None
```

Os métodos `client.create_automation(automation: AutomationCore)` e `client.update_automation(automation_id: UUID, automation: AutomationCore)` esperam explicitamente o modelo `AutomationCore` (`prefect.events.schemas.automations`), que contém apenas os campos de configuração (`name`, `description`, `enabled`, `trigger`, `actions`) sem `id`.

---

## 2. Código Anterior (`scripts/bootstrap.py`)

```python
from prefect.automations import Automation, EventTrigger, Posture, RunDeployment
...
        automation_spec = Automation(
            name=AUTOMATION_NAME,
            description=(
                "Dispara calculo-indenizacao exclusivamente quando o deployment "
                "coleta-climatica-diaria conclui em estado Completed."
            ),
            enabled=True,
            trigger=EventTrigger(
                expect={"prefect.flow-run.Completed"},
                match_related={
                    "prefect.resource.role": "deployment",
                    "prefect.resource.id": f"prefect.deployment.{coleta_dep.id}",
                },
                posture=Posture.Reactive,
                threshold=1,
                within=timedelta(0),
            ),
            actions=[
                RunDeployment(
                    source="selected",
                    deployment_id=indenizacao_dep.id,
                    parameters={
                        "coleta_run_id": {
                            "__prefect_kind": "jinja",
                            "template": "{{ flow_run.id }}",
                        }
                    },
                )
            ],
        )
```

---

## 3. Código Corrigido (`scripts/bootstrap.py`)

```python
from prefect.automations import EventTrigger, Posture, RunDeployment
from prefect.events.schemas.automations import AutomationCore
...
        automation_spec = AutomationCore(
            name=AUTOMATION_NAME,
            description=(
                "Dispara calculo-indenizacao exclusivamente quando o deployment "
                "coleta-climatica-diaria conclui em estado Completed."
            ),
            enabled=True,
            trigger=EventTrigger(
                expect={"prefect.flow-run.Completed"},
                match_related={
                    "prefect.resource.role": "deployment",
                    "prefect.resource.id": f"prefect.deployment.{coleta_dep.id}",
                },
                posture=Posture.Reactive,
                threshold=1,
                within=timedelta(0),
            ),
            actions=[
                RunDeployment(
                    source="selected",
                    deployment_id=indenizacao_dep.id,
                    parameters={
                        "coleta_run_id": {
                            "__prefect_kind": "jinja",
                            "template": "{{ flow_run.id }}",
                        }
                    },
                )
            ],
        )
```

---

## 4. Justificativa Técnica e Garantias

- **Compatibilidade com Prefect 3.7.6**: `AutomationCore` é o tipo oficial da assinatura de `PrefectClient.create_automation` e `PrefectClient.update_automation`, eliminando o campo `id: null` do corpo JSON enviado a `POST /api/automations/` e `PUT /api/automations/{id}`.
- **Idempotência preservada**: mantém `read_automations_by_name` + `update_automation` (com remoção de duplicatas) ou `create_automation`, além de preservar Work Pool, Secret Block e deployments existentes.
- **Filtro e parâmetros preservados**: mantém `EventTrigger` exclusivo para `prefect.flow-run.Completed` com `prefect.resource.id = prefect.deployment.<coleta_dep.id>` e parâmetro Jinja `coleta_run_id: {{ flow_run.id }}`.
- **Escopo estrito**: nenhuma alteração nas regras de negócio ou em outros arquivos. Como o código de `scripts/bootstrap.py` fica incorporado à imagem Docker (`calango-agro-worker:3.7.6`), será necessário rebuild da imagem (`docker compose build`) antes de reexecutar o `bootstrap` na próxima etapa autorizada.

