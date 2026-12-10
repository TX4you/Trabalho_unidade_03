"""Persistencia atomica no PostgreSQL (banco calango_agro)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from decimal import Decimal
from uuid import UUID

import psycopg

from calango.config import Settings
from calango.domain import (
    Apolice,
    CarteiraCarregada,
    DecisaoApolice,
    ExecucaoColetaAudit,
    MunicipioColetaConsolidada,
    ResumoIndenizacao,
)


def open_connection(settings: Settings) -> psycopg.Connection:
    """Abre conexao PostgreSQL com o banco de dominio calango_agro."""
    return psycopg.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
        connect_timeout=10,
    )


def criar_execucao_e_snapshot(
    settings: Settings,
    coleta_run_id: UUID,
    data_referencia: date,
    carteira: CarteiraCarregada,
    origem_cenario: str = "REAL",
) -> None:
    """Cria registro inicial da execucao de coleta e snapshot da carteira em transacao unica."""
    with open_connection(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO execucoes_coleta (
                        coleta_run_id,
                        data_referencia,
                        status,
                        total_municipios,
                        total_apolices,
                        carteira_sha256,
                        origem_cenario
                    )
                    VALUES (%s, %s, 'EM_ANDAMENTO', %s, %s, %s, %s)
                    ON CONFLICT (coleta_run_id) DO NOTHING
                    """,
                    (
                        coleta_run_id,
                        data_referencia,
                        len(carteira.municipios),
                        len(carteira.apolices),
                        carteira.sha256,
                        origem_cenario,
                    ),
                )

                snapshot_rows = [
                    (
                        coleta_run_id,
                        carteira.sha256,
                        ap.apolice,
                        ap.municipio,
                        ap.uf,
                        ap.latitude,
                        ap.longitude,
                        ap.cultura,
                        ap.limite_chuva_mm,
                        ap.valor_segurado,
                        ap.fator,
                    )
                    for ap in carteira.apolices
                ]
                cur.executemany(
                    """
                    INSERT INTO carteira_snapshots (
                        coleta_run_id,
                        carteira_sha256,
                        apolice,
                        municipio,
                        uf,
                        latitude,
                        longitude,
                        cultura,
                        limite_chuva_mm,
                        valor_segurado,
                        fator
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (coleta_run_id, apolice) DO NOTHING
                    """,
                    snapshot_rows,
                )


def finalizar_execucao_coleta(
    settings: Settings,
    coleta_run_id: UUID,
    data_referencia: date,
    resultados: Sequence[MunicipioColetaConsolidada],
    status_final: str,
    taxa_falha: Decimal,
    mensagem_erro: str | None = None,
) -> None:
    """Persiste atomicamente os resultados por municipio e finaliza execucoes_coleta."""
    total_ok = sum(1 for r in resultados if r.status_coleta == "OK")
    total_suspeitos = sum(1 for r in resultados if r.status_coleta == "SUSPEITO")
    total_falhas = sum(1 for r in resultados if r.status_coleta == "FALHA")

    rows = [
        (
            coleta_run_id,
            data_referencia,
            r.municipio,
            r.uf,
            r.latitude,
            r.longitude,
            r.chuva_acumulada_30d_mm,
            r.chuva_prevista_7d_mm,
            r.temp_open_meteo_c,
            r.temp_openweather_c,
            r.diff_temp_c,
            r.status_open_meteo,
            r.status_openweather,
            r.status_coleta,
            r.motivo_status,
            r.data_inicio_acumulado,
            r.data_fim_acumulado,
            r.data_inicio_previsao,
            r.data_fim_previsao,
        )
        for r in resultados
    ]

    with open_connection(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO coletas_municipios (
                        coleta_run_id,
                        data_referencia,
                        municipio,
                        uf,
                        latitude,
                        longitude,
                        chuva_acumulada_30d_mm,
                        chuva_prevista_7d_mm,
                        temp_open_meteo_c,
                        temp_openweather_c,
                        diff_temp_c,
                        status_open_meteo,
                        status_openweather,
                        status_coleta,
                        motivo_status,
                        data_inicio_acumulado,
                        data_fim_acumulado,
                        data_inicio_previsao,
                        data_fim_previsao
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (coleta_run_id, municipio, uf) DO UPDATE SET
                        chuva_acumulada_30d_mm = EXCLUDED.chuva_acumulada_30d_mm,
                        chuva_prevista_7d_mm = EXCLUDED.chuva_prevista_7d_mm,
                        temp_open_meteo_c = EXCLUDED.temp_open_meteo_c,
                        temp_openweather_c = EXCLUDED.temp_openweather_c,
                        diff_temp_c = EXCLUDED.diff_temp_c,
                        status_open_meteo = EXCLUDED.status_open_meteo,
                        status_openweather = EXCLUDED.status_openweather,
                        status_coleta = EXCLUDED.status_coleta,
                        motivo_status = EXCLUDED.motivo_status,
                        data_inicio_acumulado = EXCLUDED.data_inicio_acumulado,
                        data_fim_acumulado = EXCLUDED.data_fim_acumulado,
                        data_inicio_previsao = EXCLUDED.data_inicio_previsao,
                        data_fim_previsao = EXCLUDED.data_fim_previsao,
                        coletado_em = NOW()
                    """,
                    rows,
                )

                cur.execute(
                    """
                    UPDATE execucoes_coleta
                    SET
                        status = %s,
                        finalizado_em = NOW(),
                        total_ok = %s,
                        total_suspeitos = %s,
                        total_falhas = %s,
                        taxa_falha = %s,
                        mensagem_erro = %s
                    WHERE coleta_run_id = %s
                    """,
                    (
                        status_final,
                        total_ok,
                        total_suspeitos,
                        total_falhas,
                        taxa_falha,
                        mensagem_erro,
                        coleta_run_id,
                    ),
                )


def marcar_execucao_falha_inesperada(
    settings: Settings,
    coleta_run_id: UUID,
    mensagem_erro: str,
) -> None:
    """Garante que uma execucao interrompida inesperadamente nao permaneca EM_ANDAMENTO."""
    with open_connection(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE execucoes_coleta
                    SET
                        status = 'FALHA',
                        finalizado_em = NOW(),
                        mensagem_erro = %s
                    WHERE coleta_run_id = %s
                      AND status = 'EM_ANDAMENTO'
                    """,
                    (mensagem_erro, coleta_run_id),
                )


def carregar_contexto_coleta_concluida(
    settings: Settings,
    coleta_run_id: UUID,
) -> tuple[ExecucaoColetaAudit, tuple[Apolice, ...], dict[tuple[str, str], MunicipioColetaConsolidada]]:
    """Carrega exclusivamente a execucao CONCLUIDA, seu snapshot de carteira e suas coletas."""
    with open_connection(settings) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    coleta_run_id,
                    data_referencia,
                    status,
                    total_municipios,
                    total_apolices,
                    carteira_sha256,
                    origem_cenario
                FROM execucoes_coleta
                WHERE coleta_run_id = %s
                """,
                (coleta_run_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise ValueError(
                    f"Execucao de coleta {coleta_run_id} nao encontrada em execucoes_coleta."
                )

            execucao = ExecucaoColetaAudit(
                coleta_run_id=str(row[0]),
                data_referencia=row[1],
                status=row[2],
                total_municipios=row[3],
                total_apolices=row[4],
                carteira_sha256=row[5],
                origem_cenario=row[6],
            )
            if execucao.status != "CONCLUIDA":
                raise ValueError(
                    f"Execucao de coleta {coleta_run_id} possui status '{execucao.status}'. "
                    "Somente coletas com status CONCLUIDA podem gerar indenizacoes."
                )

            cur.execute(
                """
                SELECT
                    apolice,
                    municipio,
                    uf,
                    latitude,
                    longitude,
                    cultura,
                    limite_chuva_mm,
                    valor_segurado,
                    fator
                FROM carteira_snapshots
                WHERE coleta_run_id = %s
                ORDER BY apolice
                """,
                (coleta_run_id,),
            )
            apolices = tuple(
                Apolice(
                    apolice=r[0],
                    municipio=r[1],
                    uf=r[2],
                    latitude=r[3],
                    longitude=r[4],
                    cultura=r[5],
                    limite_chuva_mm=r[6],
                    valor_segurado=r[7],
                    fator=r[8],
                )
                for r in cur.fetchall()
            )
            if len(apolices) != execucao.total_apolices:
                raise ValueError(
                    f"Snapshot incompleto para coleta {coleta_run_id}: "
                    f"esperado {execucao.total_apolices} apolices, encontrado {len(apolices)}."
                )

            cur.execute(
                """
                SELECT
                    municipio,
                    uf,
                    latitude,
                    longitude,
                    chuva_acumulada_30d_mm,
                    chuva_prevista_7d_mm,
                    temp_open_meteo_c,
                    temp_openweather_c,
                    diff_temp_c,
                    status_open_meteo,
                    status_openweather,
                    status_coleta,
                    motivo_status,
                    data_inicio_acumulado,
                    data_fim_acumulado,
                    data_inicio_previsao,
                    data_fim_previsao
                FROM coletas_municipios
                WHERE coleta_run_id = %s
                """,
                (coleta_run_id,),
            )
            coletas_map: dict[tuple[str, str], MunicipioColetaConsolidada] = {}
            for r in cur.fetchall():
                item = MunicipioColetaConsolidada(
                    municipio=r[0],
                    uf=r[1],
                    latitude=r[2],
                    longitude=r[3],
                    chuva_acumulada_30d_mm=r[4],
                    chuva_prevista_7d_mm=r[5],
                    temp_open_meteo_c=r[6],
                    temp_openweather_c=r[7],
                    diff_temp_c=r[8],
                    status_open_meteo=r[9],
                    status_openweather=r[10],
                    status_coleta=r[11],
                    motivo_status=r[12] or "",
                    data_inicio_acumulado=r[13],
                    data_fim_acumulado=r[14],
                    data_inicio_previsao=r[15],
                    data_fim_previsao=r[16],
                )
                coletas_map[(item.municipio, item.uf)] = item

            if len(coletas_map) != execucao.total_municipios:
                raise ValueError(
                    f"Coletas incompletas para {coleta_run_id}: esperado "
                    f"{execucao.total_municipios} municipios, encontrado {len(coletas_map)}."
                )

            return execucao, apolices, coletas_map


def persistir_indenizacao_atomica_idempotente(
    settings: Settings,
    execucao: ExecucaoColetaAudit,
    indenizacao_run_id: UUID,
    decisoes: Sequence[DecisaoApolice],
) -> tuple[bool, ResumoIndenizacao]:
    """Persiste cabecalho e decisoes atomicamente com protecao contra disparos concorrentes.

    Retorna (persistido_agora, resumo). Quando outro disparo ja processou o mesmo
    coleta_run_id, nenhuma linha e duplicada e o resumo ja persistido e retornado.
    """
    coleta_uuid = UUID(execucao.coleta_run_id)
    total_apolices = len(decisoes)
    total_indenizacoes = sum(1 for d in decisoes if d.decisao == "INDENIZACAO")
    total_alertas = sum(1 for d in decisoes if d.decisao == "ALERTA")
    total_conferencia = sum(1 for d in decisoes if d.decisao == "CONFERENCIA_MANUAL")
    total_normais = sum(1 for d in decisoes if d.decisao == "NORMAL")
    valor_total = sum((d.valor_indenizacao for d in decisoes), Decimal("0.00"))

    with open_connection(settings) as conn:
        with conn.transaction():
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO execucoes_indenizacao (
                        coleta_run_id,
                        indenizacao_run_id,
                        data_referencia,
                        carteira_sha256,
                        total_apolices,
                        total_indenizacoes,
                        total_alertas,
                        total_conferencia_manual,
                        total_normais,
                        valor_total_indenizacao
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (coleta_run_id) DO NOTHING
                    RETURNING coleta_run_id
                    """,
                    (
                        coleta_uuid,
                        indenizacao_run_id,
                        execucao.data_referencia,
                        execucao.carteira_sha256,
                        total_apolices,
                        total_indenizacoes,
                        total_alertas,
                        total_conferencia,
                        total_normais,
                        valor_total,
                    ),
                )
                inserted = cur.fetchone()

                if inserted is None:
                    cur.execute(
                        """
                        SELECT
                            coleta_run_id,
                            indenizacao_run_id,
                            data_referencia,
                            carteira_sha256,
                            total_apolices,
                            total_indenizacoes,
                            total_alertas,
                            total_conferencia_manual,
                            total_normais,
                            valor_total_indenizacao
                        FROM execucoes_indenizacao
                        WHERE coleta_run_id = %s
                        """,
                        (coleta_uuid,),
                    )
                    existing = cur.fetchone()
                    if existing is None:
                        raise RuntimeError(
                            f"Conflito de idempotencia inesperado para coleta {coleta_uuid}."
                        )
                    return False, ResumoIndenizacao(
                        coleta_run_id=str(existing[0]),
                        indenizacao_run_id=str(existing[1]),
                        data_referencia=existing[2],
                        carteira_sha256=existing[3],
                        origem_cenario=execucao.origem_cenario,
                        total_apolices=existing[4],
                        total_indenizacoes=existing[5],
                        total_alertas=existing[6],
                        total_conferencia_manual=existing[7],
                        total_normais=existing[8],
                        valor_total_indenizacao=existing[9],
                    )

                decisao_rows = [
                    (
                        coleta_uuid,
                        indenizacao_run_id,
                        execucao.data_referencia,
                        d.apolice,
                        d.municipio,
                        d.uf,
                        d.cultura,
                        d.limite_chuva_mm,
                        d.valor_segurado,
                        d.fator,
                        d.chuva_acumulada_30d_mm,
                        d.chuva_prevista_7d_mm,
                        d.temp_open_meteo_c,
                        d.temp_openweather_c,
                        d.diff_temp_c,
                        d.status_coleta,
                        d.decisao,
                        d.valor_indenizacao,
                        d.motivo,
                    )
                    for d in decisoes
                ]
                cur.executemany(
                    """
                    INSERT INTO decisoes_indenizacao (
                        coleta_run_id,
                        indenizacao_run_id,
                        data_referencia,
                        apolice,
                        municipio,
                        uf,
                        cultura,
                        limite_chuva_mm,
                        valor_segurado,
                        fator,
                        chuva_acumulada_30d_mm,
                        chuva_prevista_7d_mm,
                        temp_open_meteo_c,
                        temp_openweather_c,
                        diff_temp_c,
                        status_coleta,
                        decisao,
                        valor_indenizacao,
                        motivo
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (coleta_run_id, apolice) DO NOTHING
                    """,
                    decisao_rows,
                )

                return True, ResumoIndenizacao(
                    coleta_run_id=execucao.coleta_run_id,
                    indenizacao_run_id=str(indenizacao_run_id),
                    data_referencia=execucao.data_referencia,
                    carteira_sha256=execucao.carteira_sha256,
                    origem_cenario=execucao.origem_cenario,
                    total_apolices=total_apolices,
                    total_indenizacoes=total_indenizacoes,
                    total_alertas=total_alertas,
                    total_conferencia_manual=total_conferencia,
                    total_normais=total_normais,
                    valor_total_indenizacao=valor_total,
                )

