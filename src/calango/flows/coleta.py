"""Flow 01 — Coleta climatica paralela com validacao cruzada e auditoria."""

from __future__ import annotations

from datetime import date
from uuid import UUID, uuid4

from prefect import flow, get_run_logger, task, unmapped
from prefect.futures import PrefectFuture
from prefect.runtime import flow_run as prefect_flow_run
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.tasks import exponential_backoff

from calango.config import (
    get_coleta_max_workers,
    load_settings,
    resolve_reference_date,
    validate_scenario,
)
from calango.csv_loader import carregar_carteira
from calango.db import (
    criar_execucao_e_snapshot,
    finalizar_execucao_coleta,
    marcar_execucao_falha_inesperada,
)
from calango.domain import (
    CarteiraCarregada,
    Municipio,
    OpenMeteoResult,
    OpenWeatherResult,
    SourceOutcome,
    calcular_taxa_falha,
    consolidar_municipio,
    excedeu_limite_falhas,
)
from calango.weather_clients import (
    TransientWeatherError,
    fetch_open_meteo,
    fetch_openweather,
    sanitize_error_message,
)


def _should_retry_weather_error(task_obj, task_run, state) -> bool:
    """Autoriza retry nativo do Prefect exclusivamente para falhas transitorias."""
    try:
        state.result()
    except TransientWeatherError:
        return True
    except Exception:
        return False
    return False


def _resolve_coleta_run_id() -> UUID:
    raw_id = prefect_flow_run.id
    return UUID(str(raw_id)) if raw_id else uuid4()


def _extract_outcome(future: PrefectFuture) -> SourceOutcome:
    """Aguarda a task terminar e extrai payload ou mensagem sanitizada sem abortar o flow."""
    future.wait()
    state = future.state
    if state.is_completed():
        return SourceOutcome(ok=True, payload=state.result(), error_message=None)

    raw_error = state.result(raise_on_failure=False)
    message = sanitize_error_message(str(raw_error)) if raw_error is not None else "Falha desconhecida"
    return SourceOutcome(ok=False, payload=None, error_message=message)


@task(name="carregar-e-validar-carteira")
def carregar_carteira_task(csv_path: str | None = None) -> CarteiraCarregada:
    logger = get_run_logger()
    settings = load_settings()
    resolved_path = csv_path or settings.carteira_csv_path
    carteira = carregar_carteira(resolved_path)
    logger.info(
        "Carteira validada: %d apolices, %d municipios distintos, sha256=%s",
        len(carteira.apolices),
        len(carteira.municipios),
        carteira.sha256,
    )
    return carteira


@task(name="registrar-execucao-e-snapshot")
def registrar_execucao_e_snapshot_task(
    coleta_run_id: UUID,
    data_referencia: date,
    carteira: CarteiraCarregada,
    origem_cenario: str = "REAL",
) -> None:
    logger = get_run_logger()
    settings = load_settings()
    criar_execucao_e_snapshot(
        settings=settings,
        coleta_run_id=coleta_run_id,
        data_referencia=data_referencia,
        carteira=carteira,
        origem_cenario=origem_cenario,
    )
    logger.info(
        "Execucao %s registrada (EM_ANDAMENTO) com snapshot de %d apolices (cenario=%s).",
        coleta_run_id,
        len(carteira.apolices),
        origem_cenario,
    )


@task(
    name="coletar-open-meteo",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),
    retry_condition_fn=_should_retry_weather_error,
)
def coletar_open_meteo_task(
    municipio: Municipio,
    data_referencia: date,
    origem_cenario: str = "REAL",
) -> OpenMeteoResult:
    settings = load_settings()
    return fetch_open_meteo(
        municipio=municipio,
        data_referencia=data_referencia,
        settings=settings,
        origem_cenario=origem_cenario,
    )


@task(
    name="coletar-openweather",
    retries=3,
    retry_delay_seconds=exponential_backoff(backoff_factor=2),
    retry_condition_fn=_should_retry_weather_error,
)
def coletar_openweather_task(
    municipio: Municipio,
    origem_cenario: str = "REAL",
) -> OpenWeatherResult:
    settings = load_settings()
    return fetch_openweather(
        municipio=municipio,
        settings=settings,
        origem_cenario=origem_cenario,
    )


@task(name="consolidar-e-persistir-coleta")
def consolidar_e_persistir_task(
    coleta_run_id: UUID,
    data_referencia: date,
    municipios: tuple[Municipio, ...],
    om_outcomes: list[SourceOutcome],
    owm_outcomes: list[SourceOutcome],
) -> dict[str, str | int | bool]:
    logger = get_run_logger()
    settings = load_settings()

    consolidados = [
        consolidar_municipio(mun, om_out, owm_out)
        for mun, om_out, owm_out in zip(municipios, om_outcomes, owm_outcomes)
    ]

    total_municipios = len(consolidados)
    total_ok = sum(1 for r in consolidados if r.status_coleta == "OK")
    total_suspeitos = sum(1 for r in consolidados if r.status_coleta == "SUSPEITO")
    total_falhas = sum(1 for r in consolidados if r.status_coleta == "FALHA")

    taxa_falha = calcular_taxa_falha(total_falhas, total_municipios)
    falha_global = excedeu_limite_falhas(total_falhas, total_municipios)
    status_final = "FALHA" if falha_global else "CONCLUIDA"
    mensagem_erro = (
        f"Taxa de falha ({total_falhas}/{total_municipios} = {taxa_falha * 100:.2f}%) "
        "ultrapassou o limite maximo de 20%."
        if falha_global
        else None
    )

    finalizar_execucao_coleta(
        settings=settings,
        coleta_run_id=coleta_run_id,
        data_referencia=data_referencia,
        resultados=consolidados,
        status_final=status_final,
        taxa_falha=taxa_falha,
        mensagem_erro=mensagem_erro,
    )

    for item in consolidados:
        if item.status_coleta == "SUSPEITO":
            logger.warning(
                "MUNICIPIO SUSPEITO | %s/%s | OM=%s C | OWM=%s C | diff=%s C | %s",
                item.municipio,
                item.uf,
                item.temp_open_meteo_c,
                item.temp_openweather_c,
                item.diff_temp_c,
                item.motivo_status,
            )
        elif item.status_coleta == "FALHA":
            logger.error(
                "MUNICIPIO COM FALHA | %s/%s | status_om=%s | status_owm=%s | %s",
                item.municipio,
                item.uf,
                item.status_open_meteo,
                item.status_openweather,
                item.motivo_status,
            )

    logger.info(
        "Resumo da coleta %s (%s): total=%d | ok=%d | suspeitos=%d | falhas=%d | "
        "taxa_falha=%.2f%% | status=%s",
        coleta_run_id,
        data_referencia.isoformat(),
        total_municipios,
        total_ok,
        total_suspeitos,
        total_falhas,
        taxa_falha * 100,
        status_final,
    )

    return {
        "coleta_run_id": str(coleta_run_id),
        "data_referencia": data_referencia.isoformat(),
        "total_municipios": total_municipios,
        "total_ok": total_ok,
        "total_suspeitos": total_suspeitos,
        "total_falhas": total_falhas,
        "taxa_falha_pct": f"{taxa_falha * 100:.2f}",
        "status": status_final,
        "falha_global": falha_global,
        "mensagem_erro": mensagem_erro or "",
    }


@flow(
    name="coleta-climatica",
    task_runner=ThreadPoolTaskRunner(max_workers=get_coleta_max_workers()),
)
def coleta_climatica_flow(
    data_referencia: str | None = None,
    csv_path: str | None = None,
    origem_cenario: str = "REAL",
) -> dict[str, str | int | bool]:
    """Flow 01: coleta dados climaticos em paralelo, consolida, persiste e valida limiar de falhas."""
    logger = get_run_logger()
    cenario_validado = validate_scenario(origem_cenario)
    data_ref = resolve_reference_date(data_referencia)
    coleta_run_id = _resolve_coleta_run_id()

    logger.info(
        "Iniciando coleta climatica | coleta_run_id=%s | data_referencia=%s | cenario=%s",
        coleta_run_id,
        data_ref.isoformat(),
        cenario_validado,
    )

    carteira = carregar_carteira_task(csv_path=csv_path)
    registrar_execucao_e_snapshot_task(
        coleta_run_id=coleta_run_id,
        data_referencia=data_ref,
        carteira=carteira,
        origem_cenario=cenario_validado,
    )

    try:
        om_futures = coletar_open_meteo_task.map(
            carteira.municipios,
            data_referencia=unmapped(data_ref),
            origem_cenario=unmapped(cenario_validado),
        )
        owm_futures = coletar_openweather_task.map(
            carteira.municipios,
            origem_cenario=unmapped(cenario_validado),
        )

        om_outcomes = [_extract_outcome(fut) for fut in om_futures]
        owm_outcomes = [_extract_outcome(fut) for fut in owm_futures]

        resumo = consolidar_e_persistir_task(
            coleta_run_id=coleta_run_id,
            data_referencia=data_ref,
            municipios=carteira.municipios,
            om_outcomes=om_outcomes,
            owm_outcomes=owm_outcomes,
        )
    except Exception as exc:
        sanitized = sanitize_error_message(str(exc))
        try:
            marcar_execucao_falha_inesperada(
                settings=load_settings(),
                coleta_run_id=coleta_run_id,
                mensagem_erro=f"Erro inesperado na execucao da coleta: {sanitized}",
            )
        except Exception as db_exc:
            logger.error(
                "Nao foi possivel atualizar status de falha inesperada no banco: %s",
                sanitize_error_message(str(db_exc)),
            )
        logger.error("Coleta %s encerrada por erro inesperado: %s", coleta_run_id, sanitized)
        raise

    if resumo["falha_global"]:
        raise RuntimeError(str(resumo["mensagem_erro"]))

    return resumo

