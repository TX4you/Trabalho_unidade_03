"""Configurações de runtime e validação de data de referência."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo

TZ_NAME = "America/Sao_Paulo"
TZ_SAO_PAULO = ZoneInfo(TZ_NAME)
OPENWEATHER_SECRET_BLOCK_NAME = "openweather-api-key"
OPENWEATHER_INVALID_SECRET_BLOCK_NAME = "openweather-api-key-invalida"
ALLOWED_SCENARIOS = frozenset(
    {
        "REAL",
        "TESTE_FALHA_PARCIAL",
        "TESTE_CHAVE_INVALIDA",
        "TESTE_ALERTA",
    }
)


def validate_scenario(origem_cenario: str | None) -> str:
    """Valida origem_cenario contra a lista permitida, mantendo REAL como padrao."""
    normalized = (origem_cenario or "REAL").strip().upper()
    if normalized not in ALLOWED_SCENARIOS:
        permitidos = ", ".join(sorted(ALLOWED_SCENARIOS))
        raise ValueError(
            f"origem_cenario invalido: '{origem_cenario}'. Valores permitidos: {permitidos}."
        )
    return normalized


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    raw = os.getenv(name)
    value = int(raw) if raw is not None and raw.strip() != "" else default
    if value < minimum:
        raise ValueError(f"Variavel {name} deve ser >= {minimum} (recebido: {value}).")
    return value


def _env_float(name: str, default: float, minimum: float = 0.01) -> float:
    raw = os.getenv(name)
    value = float(raw) if raw is not None and raw.strip() != "" else default
    if value < minimum:
        raise ValueError(f"Variavel {name} deve ser >= {minimum} (recebido: {value}).")
    return value


@dataclass(frozen=True)
class Settings:
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str
    carteira_csv_path: str
    coleta_max_workers: int
    open_meteo_max_rps: float
    openweather_max_rps: float
    http_connect_timeout: float
    http_read_timeout: float


def load_settings() -> Settings:
    """Carrega configuracoes de ambiente sem incluir credenciais de APIs externas."""
    db_user = os.getenv("CALANGO_DB_USER", "").strip()
    db_password = os.getenv("CALANGO_DB_PASSWORD", "")
    if not db_user or not db_password:
        raise ValueError("Variaveis CALANGO_DB_USER e CALANGO_DB_PASSWORD sao obrigatorias.")

    return Settings(
        db_host=os.getenv("CALANGO_DB_HOST", "postgres").strip(),
        db_port=_env_int("CALANGO_DB_PORT", 5432, minimum=1),
        db_name=os.getenv("CALANGO_DB_NAME", "calango_agro").strip(),
        db_user=db_user,
        db_password=db_password,
        carteira_csv_path=os.getenv("CARTEIRA_CSV_PATH", "/app/carteira.csv").strip(),
        coleta_max_workers=_env_int("COLETA_MAX_WORKERS", 10, minimum=1),
        open_meteo_max_rps=_env_float("OPEN_METEO_MAX_RPS", 5.0, minimum=0.05),
        openweather_max_rps=_env_float("OPENWEATHER_MAX_RPS", 0.8, minimum=0.05),
        http_connect_timeout=_env_float("HTTP_CONNECT_TIMEOUT_SECONDS", 5.0, minimum=1.0),
        http_read_timeout=_env_float("HTTP_READ_TIMEOUT_SECONDS", 15.0, minimum=1.0),
    )


def get_coleta_max_workers() -> int:
    """Retorna o limite de concorrencia do ThreadPoolTaskRunner do Flow 01."""
    return _env_int("COLETA_MAX_WORKERS", 10, minimum=1)


def resolve_reference_date(data_referencia: str | None = None) -> date:
    """Resolve e valida a data de referencia em America/Sao_Paulo.

    Os endpoints atuais (Open-Meteo past_days/forecast_days e OpenWeatherMap /weather)
    refletem apenas a data corrente; datas historicas ou futuras sao rejeitadas.
    """
    hoje_sp = datetime.now(TZ_SAO_PAULO).date()
    if data_referencia is None or not str(data_referencia).strip():
        return hoje_sp

    try:
        parsed = date.fromisoformat(str(data_referencia).strip())
    except ValueError as exc:
        raise ValueError(
            "Parametro data_referencia invalido. Utilize o formato YYYY-MM-DD."
        ) from exc

    if parsed != hoje_sp:
        raise ValueError(
            f"data_referencia ({parsed.isoformat()}) incompativel com a data atual em "
            f"{TZ_NAME} ({hoje_sp.isoformat()}). Os endpoints climaticos atuais nao "
            "suportam coleta historica ou futura."
        )
    return parsed

