"""Clientes HTTP sanitizados para Open-Meteo e OpenWeatherMap com rate limit."""

from __future__ import annotations

import re
import threading
import time
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

import requests
from prefect.blocks.system import Secret
from prefect.runtime import flow_run as prefect_flow_run

from calango.config import (
    OPENWEATHER_INVALID_SECRET_BLOCK_NAME,
    OPENWEATHER_SECRET_BLOCK_NAME,
    TZ_NAME,
    Settings,
)
from calango.domain import Municipio, OpenMeteoResult, OpenWeatherResult

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"

# Conjuntos deterministicos exclusivos dos cenarios controlados (nao afetam REAL)
FALHA_PARCIAL_MUNICIPIOS = frozenset(
    {
        ("Uberlândia", "MG"),
        ("Uberaba", "MG"),
        ("Patos de Minas", "MG"),
        ("Unaí", "MG"),
    }
)
ALERTA_CONTROLADO_MUNICIPIOS = frozenset({("Uberlândia", "MG")})
ALERTA_CONTROLADO_ACUMULADO_MM = Decimal("180.00")
ALERTA_CONTROLADO_PREVISAO_MM = Decimal("2.50")
ALERTA_CONTROLADO_TEMP_C = Decimal("24.00")

TRANSIENT_HTTP_STATUS = frozenset({408, 429, 500, 502, 503, 504})
MIN_TEMP_C = Decimal("-60")
MAX_TEMP_C = Decimal("65")

_APPID_PATTERN = re.compile(r"(?i)(appid=)[^&\s\"']+")
_URL_PATTERN = re.compile(r"https?://[^\s\"']+")


class WeatherClientError(Exception):
    """Erro base sanitizado para chamadas as APIs climaticas."""


class TransientWeatherError(WeatherClientError):
    """Erro transitorio elegivel para retry nativo do Prefect."""


class PermanentWeatherError(WeatherClientError):
    """Erro permanente (credencial invalida, payload invalido, 4xx) sem retry."""


def sanitize_error_message(message: str, secret: str | None = None) -> str:
    """Remove URLs completas, query string appid e eventual segredo da mensagem."""
    sanitized = str(message)
    if secret:
        sanitized = sanitized.replace(secret, "***")
    sanitized = _APPID_PATTERN.sub(r"\1***", sanitized)
    sanitized = _URL_PATTERN.sub("[URL_OMITIDA]", sanitized)
    return sanitized


class _ProviderRateLimiter:
    """Rate limiter thread-safe por provedor baseado em intervalo minimo entre chamadas."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_allowed: dict[str, float] = {}

    def acquire(self, provider: str, max_rps: float) -> None:
        interval = 1.0 / max_rps
        sleep_for = 0.0
        with self._lock:
            now = time.monotonic()
            scheduled = max(now, self._next_allowed.get(provider, now))
            self._next_allowed[provider] = scheduled + interval
            sleep_for = scheduled - now
        if sleep_for > 0:
            time.sleep(sleep_for)


class _SecretCache:
    """Cache em memoria por (flow_run_id, block_name) para evitar recarregar o Secret Block a cada municipio."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str], str] = {}

    def get_openweather_api_key(self, block_name: str = OPENWEATHER_SECRET_BLOCK_NAME) -> str:
        run_id = str(prefect_flow_run.id or "local")
        cache_key = (run_id, block_name)
        with self._lock:
            cached = self._cache.get(cache_key)
            if cached:
                return cached

            try:
                secret_block = Secret.load(block_name)
                raw_value = secret_block.get()
            except Exception as exc:
                raise PermanentWeatherError(
                    f"Falha ao carregar Secret Block '{block_name}': "
                    f"{sanitize_error_message(str(exc))}"
                ) from None

            api_key = str(raw_value).strip() if raw_value is not None else ""
            if not api_key:
                raise PermanentWeatherError(f"Secret Block '{block_name}' vazio.")

            self._cache[cache_key] = api_key
            return api_key


_rate_limiter = _ProviderRateLimiter()
_secret_cache = _SecretCache()


def _to_decimal(value: Any, field_name: str, provider: str) -> Decimal:
    if value is None or isinstance(value, bool):
        raise PermanentWeatherError(f"{provider}: campo '{field_name}' ausente ou nulo.")
    try:
        dec = Decimal(str(value))
    except InvalidOperation:
        raise PermanentWeatherError(
            f"{provider}: campo '{field_name}' nao numerico."
        ) from None
    if not dec.is_finite():
        raise PermanentWeatherError(f"{provider}: campo '{field_name}' nao finito.")
    return dec


def _validate_temperature_c(temp: Decimal, provider: str) -> Decimal:
    if temp < MIN_TEMP_C or temp > MAX_TEMP_C:
        raise PermanentWeatherError(
            f"{provider}: temperatura fora da faixa fisica em Celsius ({temp} C)."
        )
    return temp


def _handle_http_status(status_code: int, provider: str) -> None:
    if status_code == 200:
        return
    if status_code in (401, 403):
        raise PermanentWeatherError(
            f"{provider}: autenticacao rejeitada ou chave invalida (HTTP {status_code})."
        )
    if status_code in TRANSIENT_HTTP_STATUS:
        raise TransientWeatherError(
            f"{provider}: erro HTTP transitorio (HTTP {status_code})."
        )
    raise PermanentWeatherError(f"{provider}: erro HTTP permanente (HTTP {status_code}).")


def fetch_open_meteo(
    municipio: Municipio,
    data_referencia: date,
    settings: Settings,
    origem_cenario: str = "REAL",
) -> OpenMeteoResult:
    """Consulta Open-Meteo e valida datas exatas (D-30..D-1 e D..D+6), unidades e valores."""
    if (
        origem_cenario == "TESTE_ALERTA"
        and (municipio.municipio, municipio.uf) in ALERTA_CONTROLADO_MUNICIPIOS
    ):
        return OpenMeteoResult(
            municipio=municipio.municipio,
            uf=municipio.uf,
            chuva_acumulada_30d_mm=ALERTA_CONTROLADO_ACUMULADO_MM,
            chuva_prevista_7d_mm=ALERTA_CONTROLADO_PREVISAO_MM,
            temp_atual_c=ALERTA_CONTROLADO_TEMP_C,
            data_inicio_acumulado=data_referencia - timedelta(days=30),
            data_fim_acumulado=data_referencia - timedelta(days=1),
            data_inicio_previsao=data_referencia,
            data_fim_previsao=data_referencia + timedelta(days=6),
        )

    provider = "Open-Meteo"
    _rate_limiter.acquire("open-meteo", settings.open_meteo_max_rps)

    params = {
        "latitude": str(municipio.latitude),
        "longitude": str(municipio.longitude),
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": 30,
        "forecast_days": 7,
        "timezone": TZ_NAME,
    }
    timeout = (settings.http_connect_timeout, settings.http_read_timeout)

    try:
        response = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    except requests.exceptions.Timeout:
        raise TransientWeatherError(f"{provider}: timeout na requisicao HTTP.") from None
    except requests.exceptions.ConnectionError:
        raise TransientWeatherError(f"{provider}: erro de conexao HTTP.") from None
    except requests.exceptions.RequestException as exc:
        raise TransientWeatherError(
            f"{provider}: erro de rede ({sanitize_error_message(str(exc))})."
        ) from None

    _handle_http_status(response.status_code, provider)

    try:
        payload = response.json()
    except ValueError:
        raise PermanentWeatherError(f"{provider}: resposta JSON invalida.") from None

    if not isinstance(payload, dict):
        raise PermanentWeatherError(f"{provider}: payload inesperado.")

    daily_units = payload.get("daily_units") or {}
    current_units = payload.get("current_units") or {}
    if daily_units.get("precipitation_sum") != "mm":
        raise PermanentWeatherError(
            f"{provider}: unidade de precipitacao inesperada "
            f"('{daily_units.get('precipitation_sum')}')."
        )
    if current_units.get("temperature_2m") != "°C":
        raise PermanentWeatherError(
            f"{provider}: unidade de temperatura inesperada "
            f"('{current_units.get('temperature_2m')}')."
        )

    current = payload.get("current") or {}
    temp_atual = _validate_temperature_c(
        _to_decimal(current.get("temperature_2m"), "current.temperature_2m", provider),
        provider,
    )

    daily = payload.get("daily") or {}
    dates_raw = daily.get("time")
    precip_raw = daily.get("precipitation_sum")
    if not isinstance(dates_raw, list) or not isinstance(precip_raw, list):
        raise PermanentWeatherError(f"{provider}: series diarias ausentes no payload.")
    if len(dates_raw) != len(precip_raw):
        raise PermanentWeatherError(
            f"{provider}: series 'daily.time' e 'daily.precipitation_sum' com tamanhos distintos."
        )

    precip_by_date: dict[date, Decimal] = {}
    for raw_date, raw_precip in zip(dates_raw, precip_raw):
        try:
            parsed_date = date.fromisoformat(str(raw_date))
        except ValueError:
            raise PermanentWeatherError(
                f"{provider}: data diaria invalida ('{raw_date}')."
            ) from None
        if parsed_date in precip_by_date:
            raise PermanentWeatherError(
                f"{provider}: data diaria duplicada ({parsed_date.isoformat()})."
            )
        precip_val = _to_decimal(
            raw_precip,
            f"daily.precipitation_sum[{parsed_date.isoformat()}]",
            provider,
        )
        if precip_val < Decimal("0"):
            raise PermanentWeatherError(
                f"{provider}: precipitacao negativa em {parsed_date.isoformat()} ({precip_val})."
            )
        precip_by_date[parsed_date] = precip_val

    inicio_acumulado = data_referencia - timedelta(days=30)
    fim_acumulado = data_referencia - timedelta(days=1)
    inicio_previsao = data_referencia
    fim_previsao = data_referencia + timedelta(days=6)

    datas_acumulado = [inicio_acumulado + timedelta(days=i) for i in range(30)]
    datas_previsao = [inicio_previsao + timedelta(days=i) for i in range(7)]

    faltantes_acum = [d.isoformat() for d in datas_acumulado if d not in precip_by_date]
    if faltantes_acum:
        raise PermanentWeatherError(
            f"{provider}: datas ausentes no acumulado D-30..D-1 ({len(faltantes_acum)} dia(s))."
        )

    faltantes_prev = [d.isoformat() for d in datas_previsao if d not in precip_by_date]
    if faltantes_prev:
        raise PermanentWeatherError(
            f"{provider}: datas ausentes na previsao D..D+6 ({len(faltantes_prev)} dia(s))."
        )

    chuva_acumulada = sum((precip_by_date[d] for d in datas_acumulado), Decimal("0"))
    chuva_prevista = sum((precip_by_date[d] for d in datas_previsao), Decimal("0"))

    return OpenMeteoResult(
        municipio=municipio.municipio,
        uf=municipio.uf,
        chuva_acumulada_30d_mm=chuva_acumulada,
        chuva_prevista_7d_mm=chuva_prevista,
        temp_atual_c=temp_atual,
        data_inicio_acumulado=inicio_acumulado,
        data_fim_acumulado=fim_acumulado,
        data_inicio_previsao=inicio_previsao,
        data_fim_previsao=fim_previsao,
    )


def fetch_openweather(
    municipio: Municipio,
    settings: Settings,
    origem_cenario: str = "REAL",
) -> OpenWeatherResult:
    """Consulta OpenWeatherMap carregando a API key internamente via Prefect Secret Block."""
    provider = "OpenWeatherMap"
    chave_mun = (municipio.municipio, municipio.uf)

    if origem_cenario == "TESTE_FALHA_PARCIAL" and chave_mun in FALHA_PARCIAL_MUNICIPIOS:
        raise PermanentWeatherError(
            f"{provider}: falha controlada deterministica para {municipio.municipio}/{municipio.uf} "
            "(cenario TESTE_FALHA_PARCIAL)."
        )

    if origem_cenario == "TESTE_ALERTA" and chave_mun in ALERTA_CONTROLADO_MUNICIPIOS:
        return OpenWeatherResult(
            municipio=municipio.municipio,
            uf=municipio.uf,
            temp_atual_c=ALERTA_CONTROLADO_TEMP_C,
        )

    block_name = (
        OPENWEATHER_INVALID_SECRET_BLOCK_NAME
        if origem_cenario == "TESTE_CHAVE_INVALIDA"
        else OPENWEATHER_SECRET_BLOCK_NAME
    )
    api_key = _secret_cache.get_openweather_api_key(block_name=block_name)
    _rate_limiter.acquire("openweather", settings.openweather_max_rps)

    params = {
        "lat": str(municipio.latitude),
        "lon": str(municipio.longitude),
        "units": "metric",
        "appid": api_key,
    }
    timeout = (settings.http_connect_timeout, settings.http_read_timeout)

    try:
        response = requests.get(OPENWEATHER_URL, params=params, timeout=timeout)
    except requests.exceptions.Timeout:
        raise TransientWeatherError(f"{provider}: timeout na requisicao HTTP.") from None
    except requests.exceptions.ConnectionError:
        raise TransientWeatherError(f"{provider}: erro de conexao HTTP.") from None
    except requests.exceptions.RequestException as exc:
        raise TransientWeatherError(
            f"{provider}: erro de rede ({sanitize_error_message(str(exc), secret=api_key)})."
        ) from None

    _handle_http_status(response.status_code, provider)

    try:
        payload = response.json()
    except ValueError:
        raise PermanentWeatherError(f"{provider}: resposta JSON invalida.") from None

    if not isinstance(payload, dict) or not isinstance(payload.get("main"), dict):
        raise PermanentWeatherError(f"{provider}: bloco 'main' ausente no payload.")

    temp_atual = _validate_temperature_c(
        _to_decimal(payload["main"].get("temp"), "main.temp", provider),
        provider,
    )

    return OpenWeatherResult(
        municipio=municipio.municipio,
        uf=municipio.uf,
        temp_atual_c=temp_atual,
    )

