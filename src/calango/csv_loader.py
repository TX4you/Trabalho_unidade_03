"""Leitura somente leitura, hash SHA-256, validacao e deduplicacao da carteira."""

from __future__ import annotations

import csv
import hashlib
from decimal import Decimal, InvalidOperation
from pathlib import Path

from calango.domain import Apolice, CarteiraCarregada, Municipio

EXPECTED_COLUMNS = (
    "apolice",
    "municipio",
    "uf",
    "latitude",
    "longitude",
    "cultura",
    "limite_chuva_mm",
    "valor_segurado",
    "fator",
)


def _parse_decimal(raw: str, field_name: str, line_number: int) -> Decimal:
    text = (raw or "").strip()
    if not text:
        raise ValueError(f"Linha {line_number}: campo '{field_name}' vazio.")
    try:
        value = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError(
            f"Linha {line_number}: campo '{field_name}' invalido ('{text}')."
        ) from exc
    if not value.is_finite():
        raise ValueError(f"Linha {line_number}: campo '{field_name}' nao finito.")
    return value


def carregar_carteira(csv_path: str | Path) -> CarteiraCarregada:
    """Le e valida carteira.csv preservando o arquivo original e gerando SHA-256."""
    path = Path(csv_path)
    if not path.is_file():
        raise FileNotFoundError(f"Arquivo de carteira nao encontrado: {path}")

    raw_bytes = path.read_bytes()
    sha256_hex = hashlib.sha256(raw_bytes).hexdigest()

    apolices: list[Apolice] = []
    apolices_vistas: set[str] = set()
    municipios_map: dict[tuple[str, str], Municipio] = {}

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError("Arquivo carteira.csv vazio ou sem cabecalho.")

        normalized_headers = tuple(col.strip() for col in reader.fieldnames)
        if normalized_headers != EXPECTED_COLUMNS:
            raise ValueError(
                f"Cabecalho invalido em carteira.csv. Esperado {EXPECTED_COLUMNS}, "
                f"recebido {normalized_headers}."
            )

        for line_number, row in enumerate(reader, start=2):
            if None in row:
                raise ValueError(f"Linha {line_number}: colunas excedentes no CSV.")

            apolice_id = (row["apolice"] or "").strip()
            municipio_nome = (row["municipio"] or "").strip()
            uf = (row["uf"] or "").strip().upper()
            cultura = (row["cultura"] or "").strip()

            if not apolice_id:
                raise ValueError(f"Linha {line_number}: 'apolice' vazia.")
            if apolice_id in apolices_vistas:
                raise ValueError(f"Linha {line_number}: apolice duplicada '{apolice_id}'.")
            if not municipio_nome:
                raise ValueError(f"Linha {line_number}: 'municipio' vazio.")
            if len(uf) != 2 or not uf.isalpha():
                raise ValueError(f"Linha {line_number}: 'uf' invalida ('{uf}').")
            if not cultura:
                raise ValueError(f"Linha {line_number}: 'cultura' vazia.")

            latitude = _parse_decimal(row["latitude"], "latitude", line_number)
            longitude = _parse_decimal(row["longitude"], "longitude", line_number)
            limite_chuva_mm = _parse_decimal(row["limite_chuva_mm"], "limite_chuva_mm", line_number)
            valor_segurado = _parse_decimal(row["valor_segurado"], "valor_segurado", line_number)
            fator = _parse_decimal(row["fator"], "fator", line_number)

            if latitude < Decimal("-90") or latitude > Decimal("90"):
                raise ValueError(f"Linha {line_number}: latitude fora da faixa [-90, 90].")
            if longitude < Decimal("-180") or longitude > Decimal("180"):
                raise ValueError(f"Linha {line_number}: longitude fora da faixa [-180, 180].")
            if limite_chuva_mm <= Decimal("0"):
                raise ValueError(f"Linha {line_number}: limite_chuva_mm deve ser > 0.")
            if valor_segurado <= Decimal("0"):
                raise ValueError(f"Linha {line_number}: valor_segurado deve ser > 0.")
            if fator <= Decimal("0") or fator > Decimal("1"):
                raise ValueError(f"Linha {line_number}: fator deve estar em (0, 1].")

            chave_municipio = (municipio_nome, uf)
            existente = municipios_map.get(chave_municipio)
            if existente is None:
                municipios_map[chave_municipio] = Municipio(
                    municipio=municipio_nome,
                    uf=uf,
                    latitude=latitude,
                    longitude=longitude,
                )
            elif existente.latitude != latitude or existente.longitude != longitude:
                raise ValueError(
                    f"Linha {line_number}: coordenadas inconsistentes para {municipio_nome}/{uf} "
                    f"(esperado ({existente.latitude}, {existente.longitude}), "
                    f"recebido ({latitude}, {longitude}))."
                )

            apolices_vistas.add(apolice_id)
            apolices.append(
                Apolice(
                    apolice=apolice_id,
                    municipio=municipio_nome,
                    uf=uf,
                    latitude=latitude,
                    longitude=longitude,
                    cultura=cultura,
                    limite_chuva_mm=limite_chuva_mm,
                    valor_segurado=valor_segurado,
                    fator=fator,
                )
            )

    if not apolices:
        raise ValueError("carteira.csv nao contem nenhuma apolice valida.")

    return CarteiraCarregada(
        sha256=sha256_hex,
        apolices=tuple(apolices),
        municipios=tuple(municipios_map.values()),
    )

