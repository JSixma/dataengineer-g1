"""Tests de la ingesta: no usan red ni base de datos.

Se ejecutan con:  uv run pytest
"""

from __future__ import annotations

import json
from datetime import date

import pytest

from ingestion.config import backup_path, date_range
from ingestion.wikimedia import ContractError, read_backup, validate_payload


def _payload(project: str = "es.wikipedia", day: date = date(2026, 11, 28)) -> dict:
    return {
        "items": [
            {
                "project": project,
                "access": "all-access",
                "year": str(day.year),
                "month": f"{day.month:02d}",
                "day": f"{day.day:02d}",
                "articles": [
                    {"article": "Wikipedia:Portada", "views": 453857, "rank": 1},
                    {"article": "Copa_Libertadores_de_América", "views": 48686, "rank": 2},
                ],
            }
        ]
    }


def test_date_range_incluye_los_extremos():
    dias = list(date_range("2026-11-22", "2026-11-28"))
    assert dias[0] == date(2026, 11, 22)
    assert dias[-1] == date(2026, 11, 28)
    assert len(dias) == 7


def test_date_range_invalido():
    with pytest.raises(ValueError):
        list(date_range("2026-11-28", "2026-11-22"))


def test_backup_path_usa_guion_bajo():
    ruta = backup_path("es.wikipedia", date(2026, 11, 28))
    assert ruta.name == "2026-11-28.json"
    assert ruta.parent.name == "es_wikipedia"


def test_validate_payload_valido():
    validate_payload(_payload(), "es.wikipedia", date(2026, 11, 28))


def test_validate_payload_proyecto_equivocado():
    with pytest.raises(ContractError):
        validate_payload(_payload(), "en.wikipedia", date(2026, 11, 28))


def test_validate_payload_views_negativas():
    payload = _payload()
    payload["items"][0]["articles"][0]["views"] = -1
    with pytest.raises(ContractError):
        validate_payload(payload, "es.wikipedia", date(2026, 11, 28))


def test_validate_payload_sin_articulos():
    payload = _payload()
    payload["items"][0]["articles"] = []
    with pytest.raises(ContractError):
        validate_payload(payload, "es.wikipedia", date(2026, 11, 28))


def test_read_backup(tmp_path):
    destino = tmp_path / "es_wikipedia"
    destino.mkdir()
    ruta = destino / "2026-11-28.json"
    ruta.write_text(json.dumps(_payload()), encoding="utf-8")

    payload = read_backup(
        "es.wikipedia", date(2026, 11, 28), backup_dir=tmp_path
    )
    assert payload["items"][0]["articles"][0]["article"] == "Wikipedia:Portada"
