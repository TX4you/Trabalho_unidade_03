"""Modelos de dominio e regras de consolidacao da coleta climatica."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

TEMP_DIFF_SUSPEITO_LIMIT = Decimal("3")
FAILURE_RATIO_LIMIT = Decimal("0.20")
ALERTA_FATOR_LIMITE = Decimal("1.2")
ALERTA_PREVISAO_LIMITE_MM = Decimal("5")
CENTAVOS = Decimal("0.01")
ZERO_FINANCEIRO = Decimal("0.00")


@dataclass(frozen=True)
class Apolice:
    apolice: str
    municipio: str
    uf: str
    latitude: Decimal
    longitude: Decimal
    cultura: str
    limite_chuva_mm: Decimal
    valor_segurado: Decimal
    fator: Decimal


@dataclass(frozen=True)
class Municipio:
    municipio: str
    uf: str
    latitude: Decimal
    longitude: Decimal


@dataclass(frozen=True)
class CarteiraCarregada:
    sha256: str
    apolices: tuple[Apolice, ...]
    municipios: tuple[Municipio, ...]


@dataclass(frozen=True)
class OpenMeteoResult:
    municipio: str
    uf: str
    chuva_acumulada_30d_mm: Decimal
    chuva_prevista_7d_mm: Decimal
    temp_atual_c: Decimal
    data_inicio_acumulado: date
    data_fim_acumulado: date
    data_inicio_previsao: date
    data_fim_previsao: date


@dataclass(frozen=True)
class OpenWeatherResult:
    municipio: str
    uf: str
    temp_atual_c: Decimal


@dataclass(frozen=True)
class SourceOutcome:
    ok: bool
    payload: OpenMeteoResult | OpenWeatherResult | None
    error_message: str | None


@dataclass(frozen=True)
class MunicipioColetaConsolidada:
    municipio: str
    uf: str
    latitude: Decimal
    longitude: Decimal
    chuva_acumulada_30d_mm: Decimal | None
    chuva_prevista_7d_mm: Decimal | None
    temp_open_meteo_c: Decimal | None
    temp_openweather_c: Decimal | None
    diff_temp_c: Decimal | None
    status_open_meteo: str
    status_openweather: str
    status_coleta: str
    motivo_status: str
    data_inicio_acumulado: date | None
    data_fim_acumulado: date | None
    data_inicio_previsao: date | None
    data_fim_previsao: date | None


def consolidar_municipio(
    municipio: Municipio,
    om_outcome: SourceOutcome,
    owm_outcome: SourceOutcome,
) -> MunicipioColetaConsolidada:
    """Consolida os estados finais independentes de Open-Meteo e OpenWeatherMap.

    A comparacao de divergencia termica (> 3 C) e avaliada em Decimal exato
    antes de qualquer arredondamento.
    """
    om_data = om_outcome.payload if om_outcome.ok and isinstance(om_outcome.payload, OpenMeteoResult) else None
    owm_data = owm_outcome.payload if owm_outcome.ok and isinstance(owm_outcome.payload, OpenWeatherResult) else None

    status_om = "OK" if om_data is not None else "FALHA"
    status_owm = "OK" if owm_data is not None else "FALHA"

    if om_data is None or owm_data is None:
        motivos: list[str] = []
        if om_data is None:
            motivos.append(f"Open-Meteo: {om_outcome.error_message or 'falha na captura'}")
        if owm_data is None:
            motivos.append(f"OpenWeatherMap: {owm_outcome.error_message or 'falha na captura'}")

        return MunicipioColetaConsolidada(
            municipio=municipio.municipio,
            uf=municipio.uf,
            latitude=municipio.latitude,
            longitude=municipio.longitude,
            chuva_acumulada_30d_mm=om_data.chuva_acumulada_30d_mm if om_data else None,
            chuva_prevista_7d_mm=om_data.chuva_prevista_7d_mm if om_data else None,
            temp_open_meteo_c=om_data.temp_atual_c if om_data else None,
            temp_openweather_c=owm_data.temp_atual_c if owm_data else None,
            diff_temp_c=None,
            status_open_meteo=status_om,
            status_openweather=status_owm,
            status_coleta="FALHA",
            motivo_status=" | ".join(motivos),
            data_inicio_acumulado=om_data.data_inicio_acumulado if om_data else None,
            data_fim_acumulado=om_data.data_fim_acumulado if om_data else None,
            data_inicio_previsao=om_data.data_inicio_previsao if om_data else None,
            data_fim_previsao=om_data.data_fim_previsao if om_data else None,
        )

    diff_temp = abs(om_data.temp_atual_c - owm_data.temp_atual_c)
    if diff_temp > TEMP_DIFF_SUSPEITO_LIMIT:
        status_coleta = "SUSPEITO"
        motivo = (
            f"Divergencia de temperatura entre fontes: "
            f"|{om_data.temp_atual_c} - {owm_data.temp_atual_c}| = {diff_temp} C > 3 C"
        )
    else:
        status_coleta = "OK"
        motivo = f"Coleta validada entre as duas fontes (diff={diff_temp} C)"

    return MunicipioColetaConsolidada(
        municipio=municipio.municipio,
        uf=municipio.uf,
        latitude=municipio.latitude,
        longitude=municipio.longitude,
        chuva_acumulada_30d_mm=om_data.chuva_acumulada_30d_mm,
        chuva_prevista_7d_mm=om_data.chuva_prevista_7d_mm,
        temp_open_meteo_c=om_data.temp_atual_c,
        temp_openweather_c=owm_data.temp_atual_c,
        diff_temp_c=diff_temp,
        status_open_meteo=status_om,
        status_openweather=status_owm,
        status_coleta=status_coleta,
        motivo_status=motivo,
        data_inicio_acumulado=om_data.data_inicio_acumulado,
        data_fim_acumulado=om_data.data_fim_acumulado,
        data_inicio_previsao=om_data.data_inicio_previsao,
        data_fim_previsao=om_data.data_fim_previsao,
    )


def calcular_taxa_falha(total_falhas: int, total_municipios: int) -> Decimal:
    """Calcula a taxa de falha exata sem arredondamento previo."""
    if total_municipios <= 0:
        raise ValueError("total_municipios deve ser maior que zero.")
    return Decimal(total_falhas) / Decimal(total_municipios)


def excedeu_limite_falhas(total_falhas: int, total_municipios: int) -> bool:
    """Retorna True somente quando falhas / total_municipios > 20% (estritamente maior)."""
    return calcular_taxa_falha(total_falhas, total_municipios) > FAILURE_RATIO_LIMIT


@dataclass(frozen=True)
class ExecucaoColetaAudit:
    coleta_run_id: str
    data_referencia: date
    status: str
    total_municipios: int
    total_apolices: int
    carteira_sha256: str
    origem_cenario: str


@dataclass(frozen=True)
class DecisaoApolice:
    apolice: str
    municipio: str
    uf: str
    cultura: str
    limite_chuva_mm: Decimal
    valor_segurado: Decimal
    fator: Decimal
    chuva_acumulada_30d_mm: Decimal | None
    chuva_prevista_7d_mm: Decimal | None
    temp_open_meteo_c: Decimal | None
    temp_openweather_c: Decimal | None
    diff_temp_c: Decimal | None
    status_coleta: str
    decisao: str
    valor_indenizacao: Decimal
    motivo: str


@dataclass(frozen=True)
class ResumoIndenizacao:
    coleta_run_id: str
    indenizacao_run_id: str
    data_referencia: date
    carteira_sha256: str
    origem_cenario: str
    total_apolices: int
    total_indenizacoes: int
    total_alertas: int
    total_conferencia_manual: int
    total_normais: int
    valor_total_indenizacao: Decimal


def avaliar_apolice(
    apolice: Apolice,
    coleta: MunicipioColetaConsolidada,
) -> DecisaoApolice:
    """Aplica as 4 regras de decisao na ordem oficial usando Decimal sem arredondamento previo.

    1. Municipio SUSPEITO ou FALHA -> CONFERENCIA_MANUAL (sem indenizacao nem alerta)
    2. acumulado < limite -> INDENIZACAO = valor_segurado * fator
    3. limite <= acumulado <= 1.2 * limite e previsao < 5 mm -> ALERTA
    4. Demais situacoes -> NORMAL
    """
    # Regra 1: Municipio suspeito ou com falha
    if (
        coleta.status_coleta in ("SUSPEITO", "FALHA")
        or coleta.chuva_acumulada_30d_mm is None
        or coleta.chuva_prevista_7d_mm is None
    ):
        decisao = "CONFERENCIA_MANUAL"
        valor_indenizacao = ZERO_FINANCEIRO
        motivo = (
            f"Municipio em status {coleta.status_coleta} ({coleta.motivo_status}); "
            "encaminhado para conferencia manual sem indenizacao nem alerta."
        )
    else:
        acumulado = coleta.chuva_acumulada_30d_mm
        previsao = coleta.chuva_prevista_7d_mm
        limite = apolice.limite_chuva_mm
        limite_alerta = limite * ALERTA_FATOR_LIMITE

        # Regra 2: Acumulado < limite
        if acumulado < limite:
            decisao = "INDENIZACAO"
            valor_indenizacao = (apolice.valor_segurado * apolice.fator).quantize(
                CENTAVOS,
                rounding=ROUND_HALF_UP,
            )
            motivo = (
                f"Chuva acumulada ({acumulado} mm) abaixo do limite contratado "
                f"({limite} mm); indenizacao = R$ {valor_indenizacao}."
            )
        # Regra 3: limite <= acumulado <= 1.2 * limite e previsao < 5 mm
        elif limite <= acumulado <= limite_alerta and previsao < ALERTA_PREVISAO_LIMITE_MM:
            decisao = "ALERTA"
            valor_indenizacao = ZERO_FINANCEIRO
            motivo = (
                f"Chuva acumulada ({acumulado} mm) na faixa de alerta "
                f"[{limite} mm, {limite_alerta} mm] com previsao ({previsao} mm) < 5 mm."
            )
        # Regra 4: Demais situacoes
        else:
            decisao = "NORMAL"
            valor_indenizacao = ZERO_FINANCEIRO
            motivo = (
                f"Condicao normal (acumulado={acumulado} mm, limite={limite} mm, "
                f"previsao={previsao} mm)."
            )

    return DecisaoApolice(
        apolice=apolice.apolice,
        municipio=apolice.municipio,
        uf=apolice.uf,
        cultura=apolice.cultura,
        limite_chuva_mm=apolice.limite_chuva_mm,
        valor_segurado=apolice.valor_segurado,
        fator=apolice.fator,
        chuva_acumulada_30d_mm=coleta.chuva_acumulada_30d_mm,
        chuva_prevista_7d_mm=coleta.chuva_prevista_7d_mm,
        temp_open_meteo_c=coleta.temp_open_meteo_c,
        temp_openweather_c=coleta.temp_openweather_c,
        diff_temp_c=coleta.diff_temp_c,
        status_coleta=coleta.status_coleta,
        decisao=decisao,
        valor_indenizacao=valor_indenizacao,
        motivo=motivo,
    )

