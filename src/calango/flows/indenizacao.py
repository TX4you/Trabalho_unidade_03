"""Flow 02 — Calculo de indenizacoes, alertas e conferencia manual."""

from __future__ import annotations

from uuid import UUID, uuid4

from prefect import flow, get_run_logger, task
from prefect.client.orchestration import get_client
from prefect.exceptions import ObjectNotFound
from prefect.runtime import flow_run as prefect_flow_run

from calango.config import load_settings
from calango.db import (
    carregar_contexto_coleta_concluida,
    persistir_indenizacao_atomica_idempotente,
)
from calango.domain import (
    Apolice,
    DecisaoApolice,
    ExecucaoColetaAudit,
    MunicipioColetaConsolidada,
    avaliar_apolice,
)


def _resolve_indenizacao_run_id() -> UUID:
    raw_id = prefect_flow_run.id
    return UUID(str(raw_id)) if raw_id else uuid4()


@task(name="confirmar-coleta-completed-prefect")
async def confirmar_coleta_completed_prefect_task(coleta_run_id: UUID) -> str:
    """Confirma na API do Prefect que a execucao de coleta terminou em estado Completed."""
    logger = get_run_logger()
    async with get_client() as client:
        try:
            upstream_run = await client.read_flow_run(coleta_run_id)
        except ObjectNotFound as exc:
            raise ValueError(
                f"Flow run de coleta {coleta_run_id} nao encontrado no Prefect Server."
            ) from exc

    state = upstream_run.state
    if state is None or not state.is_completed():
        state_name = state.name if state is not None else "DESCONHECIDO"
        raise ValueError(
            f"Flow run de coleta {coleta_run_id} nao esta em estado Completed "
            f"(estado atual: {state_name}). Indenizacao abortada."
        )

    logger.info(
        "Estado da coleta %s confirmado na API do Prefect: %s.",
        coleta_run_id,
        state.name,
    )
    return state.name


@task(name="carregar-snapshot-e-coletas")
def carregar_snapshot_e_coletas_task(
    coleta_run_id: UUID,
) -> tuple[ExecucaoColetaAudit, tuple[Apolice, ...], dict[tuple[str, str], MunicipioColetaConsolidada]]:
    """Carrega exclusivamente o snapshot e os resultados da coleta CONCLUIDA no PostgreSQL."""
    logger = get_run_logger()
    settings = load_settings()
    execucao, apolices, coletas_map = carregar_contexto_coleta_concluida(
        settings=settings,
        coleta_run_id=coleta_run_id,
    )
    logger.info(
        "Contexto carregado do PostgreSQL | coleta_run_id=%s | data=%s | "
        "apolices=%d | municipios=%d | sha256=%s | cenario=%s",
        execucao.coleta_run_id,
        execucao.data_referencia.isoformat(),
        len(apolices),
        len(coletas_map),
        execucao.carteira_sha256,
        execucao.origem_cenario,
    )
    return execucao, apolices, coletas_map


@task(name="calcular-decisoes-apolices")
def calcular_decisoes_task(
    apolices: tuple[Apolice, ...],
    coletas_map: dict[tuple[str, str], MunicipioColetaConsolidada],
) -> list[DecisaoApolice]:
    """Aplica as 4 regras de negocio em Decimal para todas as apolices do snapshot."""
    decisoes: list[DecisaoApolice] = []
    for apolice in apolices:
        chave = (apolice.municipio, apolice.uf)
        coleta = coletas_map.get(chave)
        if coleta is None:
            raise ValueError(
                f"Municipio {apolice.municipio}/{apolice.uf} da apolice {apolice.apolice} "
                "ausente nos resultados da coleta."
            )
        decisoes.append(avaliar_apolice(apolice=apolice, coleta=coleta))

    if len(decisoes) != len(apolices):
        raise RuntimeError(
            f"Quantidade de decisoes ({len(decisoes)}) difere das apolices ({len(apolices)})."
        )
    return decisoes


@task(name="persistir-e-registrar-decisoes")
def persistir_e_registrar_decisoes_task(
    execucao: ExecucaoColetaAudit,
    indenizacao_run_id: UUID,
    decisoes: list[DecisaoApolice],
) -> dict[str, str | int | bool]:
    """Persiste decisoes atomicamente com idempotencia e registra logs de auditoria."""
    logger = get_run_logger()
    settings = load_settings()

    persistido_agora, resumo = persistir_indenizacao_atomica_idempotente(
        settings=settings,
        execucao=execucao,
        indenizacao_run_id=indenizacao_run_id,
        decisoes=decisoes,
    )

    if not persistido_agora:
        logger.warning(
            "IDEMPOTENCIA | Coleta %s ja foi processada anteriormente pela run %s. "
            "Nenhuma decisao duplicada foi gravada.",
            resumo.coleta_run_id,
            resumo.indenizacao_run_id,
        )
    else:
        for item in decisoes:
            if item.decisao == "INDENIZACAO":
                logger.info(
                    "INDENIZACAO | apolice=%s | %s/%s | cultura=%s | acum=%s mm | "
                    "limite=%s mm | valor=R$ %s | %s",
                    item.apolice,
                    item.municipio,
                    item.uf,
                    item.cultura,
                    item.chuva_acumulada_30d_mm,
                    item.limite_chuva_mm,
                    item.valor_indenizacao,
                    item.motivo,
                )
            elif item.decisao == "ALERTA":
                logger.warning(
                    "ALERTA | apolice=%s | %s/%s | cultura=%s | acum=%s mm | "
                    "limite=%s mm | prev_7d=%s mm | %s",
                    item.apolice,
                    item.municipio,
                    item.uf,
                    item.cultura,
                    item.chuva_acumulada_30d_mm,
                    item.limite_chuva_mm,
                    item.chuva_prevista_7d_mm,
                    item.motivo,
                )
            elif item.decisao == "CONFERENCIA_MANUAL":
                logger.warning(
                    "CONFERENCIA_MANUAL | apolice=%s | %s/%s | status_coleta=%s | %s",
                    item.apolice,
                    item.municipio,
                    item.uf,
                    item.status_coleta,
                    item.motivo,
                )
            else:
                logger.info(
                    "NORMAL | apolice=%s | %s/%s | acum=%s mm | limite=%s mm | prev_7d=%s mm",
                    item.apolice,
                    item.municipio,
                    item.uf,
                    item.chuva_acumulada_30d_mm,
                    item.limite_chuva_mm,
                    item.chuva_prevista_7d_mm,
                )

    logger.info(
        "Resumo da indenizacao | coleta_run_id=%s | indenizacao_run_id=%s | data=%s | "
        "cenario=%s | persistido_agora=%s | total=%d | indenizacoes=%d (R$ %s) | "
        "alertas=%d | conferencia_manual=%d | normais=%d",
        resumo.coleta_run_id,
        resumo.indenizacao_run_id,
        resumo.data_referencia.isoformat(),
        resumo.origem_cenario,
        persistido_agora,
        resumo.total_apolices,
        resumo.total_indenizacoes,
        resumo.valor_total_indenizacao,
        resumo.total_alertas,
        resumo.total_conferencia_manual,
        resumo.total_normais,
    )

    return {
        "coleta_run_id": resumo.coleta_run_id,
        "indenizacao_run_id": resumo.indenizacao_run_id,
        "data_referencia": resumo.data_referencia.isoformat(),
        "carteira_sha256": resumo.carteira_sha256,
        "origem_cenario": resumo.origem_cenario,
        "persistido_agora": persistido_agora,
        "total_apolices": resumo.total_apolices,
        "total_indenizacoes": resumo.total_indenizacoes,
        "total_alertas": resumo.total_alertas,
        "total_conferencia_manual": resumo.total_conferencia_manual,
        "total_normais": resumo.total_normais,
        "valor_total_indenizacao": str(resumo.valor_total_indenizacao),
    }


@flow(name="calculo-indenizacao")
async def calculo_indenizacao_flow(coleta_run_id: str) -> dict[str, str | int | bool]:
    """Flow 02: calcula indenizacoes e alertas a partir de uma coleta concluida com sucesso."""
    logger = get_run_logger()
    try:
        coleta_uuid = UUID(str(coleta_run_id).strip())
    except ValueError as exc:
        raise ValueError(f"Parametro coleta_run_id invalido: '{coleta_run_id}'.") from exc

    indenizacao_run_id = _resolve_indenizacao_run_id()
    logger.info(
        "Iniciando calculo de indenizacao | indenizacao_run_id=%s | coleta_run_id=%s",
        indenizacao_run_id,
        coleta_uuid,
    )

    await confirmar_coleta_completed_prefect_task(coleta_run_id=coleta_uuid)
    execucao, apolices, coletas_map = carregar_snapshot_e_coletas_task(coleta_run_id=coleta_uuid)
    decisoes = calcular_decisoes_task(apolices=apolices, coletas_map=coletas_map)
    return persistir_e_registrar_decisoes_task(
        execucao=execucao,
        indenizacao_run_id=indenizacao_run_id,
        decisoes=decisoes,
    )

