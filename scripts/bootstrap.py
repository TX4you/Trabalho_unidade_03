"""Provisionamento idempotente do ambiente Prefect (Work Pool, Secret Block, Deployments e Automation)."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from datetime import timedelta

from prefect.automations import EventTrigger, Posture, RunDeployment
from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.events.schemas.automations import AutomationCore
from prefect.exceptions import ObjectNotFound

WORK_POOL_NAME = os.getenv("WORK_POOL_NAME", "calango-pool").strip() or "calango-pool"
SECRET_BLOCK_NAME = "openweather-api-key"
INVALID_SECRET_BLOCK_NAME = "openweather-api-key-invalida"
INVALID_SECRET_TEST_VALUE = "CHAVE_INVALIDA_TESTE_CONTROLADO"
COLETA_DEPLOYMENT_FQN = "coleta-climatica/coleta-climatica-diaria"
INDENIZACAO_DEPLOYMENT_FQN = "calculo-indenizacao/calculo-indenizacao-auto"
AUTOMATION_NAME = "disparar-indenizacao-apos-coleta"


def _is_placeholder(value: str) -> bool:
    upper = value.upper()
    return (
        not value
        or upper.startswith("TROCAR_")
        or upper in {"YOUR_API_KEY", "CHANGEME", "PLACEHOLDER"}
    )


async def ensure_work_pool() -> None:
    """Garante a existencia do Work Pool tipo process de forma idempotente."""
    async with get_client() as client:
        try:
            pool = await client.read_work_pool(WORK_POOL_NAME)
            if pool.type != "process":
                raise RuntimeError(
                    f"Work Pool '{WORK_POOL_NAME}' existe com tipo '{pool.type}' (esperado: 'process')."
                )
            print(f"[OK] Work Pool '{WORK_POOL_NAME}' (type=process) ja existente.")
        except ObjectNotFound:
            await client.create_work_pool(
                WorkPoolCreate(
                    name=WORK_POOL_NAME,
                    type="process",
                    description="Work Pool de execucao dos flows da Calango Agro.",
                )
            )
            print(f"[OK] Work Pool '{WORK_POOL_NAME}' (type=process) criado.")


async def ensure_secret_block() -> None:
    """Provisiona ou preserva o Secret Block openweather-api-key sem expor a credencial."""
    env_key = os.getenv("OPENWEATHER_API_KEY", "").strip()

    if not _is_placeholder(env_key):
        secret = Secret(value=env_key)
        await secret.asave(name=SECRET_BLOCK_NAME, overwrite=True)
        print(f"[OK] Secret Block '{SECRET_BLOCK_NAME}' provisionado/atualizado.")
        return

    try:
        existing = await Secret.aload(SECRET_BLOCK_NAME)
        if existing is not None and str(existing.get() or "").strip():
            print(
                f"[OK] Secret Block '{SECRET_BLOCK_NAME}' existente preservado "
                "(nenhuma nova chave informada no ambiente)."
            )
            return
    except Exception:
        pass

    raise RuntimeError(
        f"Secret Block '{SECRET_BLOCK_NAME}' nao existe e OPENWEATHER_API_KEY nao foi "
        "informada no ambiente. Configure OPENWEATHER_API_KEY no .env para o provisionamento inicial."
    )


async def ensure_invalid_secret_block() -> None:
    """Provisiona idempotentemente o Secret Block exclusivo para o cenario TESTE_CHAVE_INVALIDA."""
    secret = Secret(value=INVALID_SECRET_TEST_VALUE)
    await secret.asave(name=INVALID_SECRET_BLOCK_NAME, overwrite=True)
    print(
        f"[OK] Secret Block controlado '{INVALID_SECRET_BLOCK_NAME}' provisionado "
        "(sem alterar openweather-api-key)."
    )


def deploy_flows() -> None:
    """Aplica prefect.yaml de forma idempotente via CLI oficial do Prefect."""
    cmd = ["prefect", "--no-prompt", "deploy", "--all"]
    result = subprocess.run(cmd, cwd="/app", check=False)
    if result.returncode != 0:
        raise RuntimeError(f"Falha ao executar 'prefect deploy --all' (codigo {result.returncode}).")
    print("[OK] Deployments e agendamento aplicados via prefect.yaml.")


async def ensure_automation() -> None:
    """Cria ou atualiza idempotentemente a Automation que encadeia Coleta -> Indenizacao."""
    async with get_client() as client:
        coleta_dep = await client.read_deployment_by_name(COLETA_DEPLOYMENT_FQN)
        indenizacao_dep = await client.read_deployment_by_name(INDENIZACAO_DEPLOYMENT_FQN)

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

        existing_list = await client.read_automations_by_name(name=AUTOMATION_NAME)
        if existing_list:
            primary = existing_list[0]
            await client.update_automation(primary.id, automation_spec)
            for duplicate in existing_list[1:]:
                await client.delete_automation(duplicate.id)
            print(
                f"[OK] Automation '{AUTOMATION_NAME}' atualizada "
                f"(id={primary.id}, filtro=prefect.deployment.{coleta_dep.id})."
            )
        else:
            created_id = await client.create_automation(automation_spec)
            print(
                f"[OK] Automation '{AUTOMATION_NAME}' criada "
                f"(id={created_id}, filtro=prefect.deployment.{coleta_dep.id})."
            )


async def main() -> None:
    await ensure_work_pool()
    await ensure_secret_block()
    await ensure_invalid_secret_block()
    deploy_flows()
    await ensure_automation()
    print("[OK] Bootstrap concluido com sucesso.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"[ERRO] Bootstrap falhou: {exc}", file=sys.stderr)
        sys.exit(1)
