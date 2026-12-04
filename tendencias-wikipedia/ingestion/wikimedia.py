"""Cliente de la API Pageviews de Wikimedia.

Reglas de la fuente:
- User-Agent identificable obligatorio.
- 429 / 5xx / timeout / conexion -> se reintentan con backoff.
- 404 -> ese dia no tiene dato; NO es un error y NO se reintenta.
- Otro 4xx -> la peticion esta mal; NO se reintenta.
- JSON con forma inesperada -> ContractError y no entra a Bronze.
"""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path

import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_random,
)

from ingestion.config import API_URL, Settings, backup_path

logger = logging.getLogger(__name__)


class NoDataError(Exception):
    """El dia no tiene datos (HTTP 404). No se reintenta."""


class PermanentHTTPError(Exception):
    """Error 4xx que no se arregla reintentando (400, 403, ...)."""


class TransientHTTPError(Exception):
    """Error temporal: 429, 5xx. Se puede reintentar."""


class ContractError(Exception):
    """El JSON no tiene la forma esperada. No debe entrar a Bronze."""


def _url(project: str, day: date) -> str:
    return API_URL.format(
        project=project, year=day.year, month=day.month, day=day.day
    )


def validate_payload(
    payload: dict,
    project: str,
    day: date,
    settings: Settings | None = None,
) -> None:
    """Valida el contrato minimo antes de escribir en Bronze."""
    if not isinstance(payload, dict):
        raise ContractError("La respuesta no es un objeto JSON")

    items = payload.get("items")
    if not isinstance(items, list) or len(items) != 1:
        raise ContractError("Se esperaba exactamente un elemento en 'items'")

    item = items[0]
    if item.get("project") != project:
        raise ContractError(
            f"Proyecto inesperado: {item.get('project')!r} != {project!r}"
        )

    articles = item.get("articles")
    if not isinstance(articles, list) or not articles:
        raise ContractError("'articles' debe ser una lista no vacia")

    for position, article in enumerate(articles):
        if not isinstance(article, dict):
            raise ContractError(f"articles[{position}] no es un objeto")
        title = article.get("article")
        views = article.get("views")
        rank = article.get("rank")
        if not isinstance(title, str) or not title.strip():
            raise ContractError(f"articles[{position}].article vacio")
        if not isinstance(views, int) or views < 0:
            raise ContractError(f"articles[{position}].views invalido: {views!r}")
        if not isinstance(rank, int) or rank < 1:
            raise ContractError(f"articles[{position}].rank invalido: {rank!r}")

    min_articles = settings.min_articles_per_day if settings else 900
    if len(articles) < min_articles:
        logger.warning(
            "Aviso de volumen: %s %s trajo %s articulos (se esperaban ~%s)",
            project,
            day,
            len(articles),
            min_articles,
        )


@retry(
    retry=retry_if_exception_type(
        (TransientHTTPError, requests.Timeout, requests.ConnectionError)
    ),
    stop=stop_after_attempt(4),
    wait=wait_exponential(multiplier=2, min=2, max=30) + wait_random(0, 1),
    before_sleep=before_sleep_log(logger, logging.WARNING),
    reraise=True,
)
def _fetch_once(
    project: str,
    day: date,
    session: requests.Session,
    settings: Settings,
) -> dict:
    """Una sola llamada HTTP con reintentos (4 intentos, backoff exponencial)."""
    url = _url(project, day)
    response = session.get(
        url,
        headers={"User-Agent": settings.user_agent},
        timeout=settings.timeout_s,
    )

    if response.status_code == 404:
        raise NoDataError(f"{project} {day}: la API respondio 404 (sin datos)")
    if response.status_code == 429 or 500 <= response.status_code < 600:
        raise TransientHTTPError(f"HTTP {response.status_code} en {url}")
    if 400 <= response.status_code < 500:
        raise PermanentHTTPError(f"HTTP {response.status_code} en {url}")

    response.raise_for_status()
    try:
        payload = response.json()
    except ValueError as exc:  # JSON invalido
        raise ContractError(f"JSON invalido en {url}: {exc}") from exc

    validate_payload(payload, project, day, settings)
    return payload


def fetch_top(
    project: str,
    day: date,
    *,
    session: requests.Session | None = None,
    settings: Settings | None = None,
) -> dict:
    """Descarga el top de un dia. Los reintentos los aplica _fetch_once."""
    settings = settings or Settings.from_env()
    session = session or requests.Session()
    return _fetch_once(project, day, session, settings)


def read_backup(
    project: str,
    day: date,
    *,
    backup_dir: Path | None = None,
    settings: Settings | None = None,
) -> dict:
    """Lee un JSON guardado en datos_respaldo/ (modo offline)."""
    settings = settings or Settings.from_env()
    path = backup_path(project, day, backup_dir or settings.backup_dir)
    if not path.exists():
        raise FileNotFoundError(f"No existe el respaldo: {path}")
    with path.open(encoding="utf-8") as handle:
        payload = json.load(handle)
    validate_payload(payload, project, day, settings)
    return payload
