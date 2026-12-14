"""Checagens de qualidade de dados entre as camadas.

Rodam como um "gate": se uma asserção crítica falha, o pipeline **para** antes
de persistir a camada — escolhemos "nenhum relatório" em vez de "relatório
errado" (ADR 0001).

O ADR 0003 estende essa decisão sem revogá-la: cada checagem tem uma
**severidade** (``fail`` | ``warn`` | ``off``), e o default de todas continua
``fail``. A motivação é adoção. Boa parte das checagens de coerência expressa
como a *nossa* origem modela o ciclo de vida, não uma verdade do domínio — uma
ferramenta que grava duração em chamado cancelado falharia na primeira
execução por divergência de modelo, não por dado ruim.

Por isso as checagens se dividem em dois grupos:

  * **invariantes estruturais** — silver não vazia, ``ticket_id`` único e não
    nulo, domínio de status e de prioridade, ``export_date`` presente, duração
    não negativa. Não são negociáveis: rebaixá-las é recusado. Sem elas o
    relatório não é "divergente", é inválido;
  * **coerência de modelo** — ``open_without_closure``,
    ``resolved_with_closure``, ``cancelled_without_resolution``. O adotante
    pode rebaixar para ``warn`` ou desligar.

A faixa de satisfação é **configuração** (``min``/``max``), não severidade:
existe CSAT de 0 a 10 e existe NPS, e isso é parâmetro, não gravidade.

Rebaixar exige escrever na configuração versionada. Deliberadamente **não**
existe flag de linha de comando nem modo "ignora erros": a divergência de
modelo tem que ser uma declaração explícita e revisável em code review, não um
argumento esquecido num agendador.

Os domínios de valor vêm de uma fonte única: os códigos canônicos de
``domain.py`` (a silver já traduziu os valores da origem) e as prioridades das
regras da política de SLA no config.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Mapping

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .domain import OPEN_STATUSES, STATUS_CANCELLED, STATUS_DOMAIN, STATUS_RESOLVED

if TYPE_CHECKING:  # evita ciclo: `config` importa a configuração do gate daqui
    from .config import Settings

# --- severidades -----------------------------------------------------------
SEVERITY_FAIL = "fail"
SEVERITY_WARN = "warn"
SEVERITY_OFF = "off"
SEVERITIES = (SEVERITY_FAIL, SEVERITY_WARN, SEVERITY_OFF)

# --- grupos de checagem ----------------------------------------------------
# Invariantes estruturais: sempre `fail`, não rebaixáveis.
CHECK_SILVER_NOT_EMPTY = "silver_not_empty"
CHECK_TICKET_ID_UNIQUE = "ticket_id_unique"
CHECK_TICKET_ID_NOT_NULL = "ticket_id_not_null"
CHECK_NO_NEGATIVE_DURATION = "no_negative_duration"
CHECK_PRIORITY_DOMAIN = "priority_domain"
CHECK_STATUS_DOMAIN = "status_domain"
CHECK_EXPORT_DATE_PRESENT = "export_date_present"

# Coerência de modelo: rebaixáveis pelo adotante.
CHECK_OPEN_WITHOUT_CLOSURE = "open_without_closure"
CHECK_RESOLVED_WITH_CLOSURE = "resolved_with_closure"
CHECK_CANCELLED_WITHOUT_RESOLUTION = "cancelled_without_resolution"
CHECK_SATISFACTION_IN_RANGE = "satisfaction_in_range"

STRUCTURAL_CHECKS = (
    CHECK_SILVER_NOT_EMPTY,
    CHECK_TICKET_ID_UNIQUE,
    CHECK_TICKET_ID_NOT_NULL,
    CHECK_NO_NEGATIVE_DURATION,
    CHECK_PRIORITY_DOMAIN,
    CHECK_STATUS_DOMAIN,
    CHECK_EXPORT_DATE_PRESENT,
)
COHERENCE_CHECKS = (
    CHECK_OPEN_WITHOUT_CLOSURE,
    CHECK_RESOLVED_WITH_CLOSURE,
    CHECK_CANCELLED_WITHOUT_RESOLUTION,
    CHECK_SATISFACTION_IN_RANGE,
)
ALL_CHECKS = (*STRUCTURAL_CHECKS, *COHERENCE_CHECKS)

DEFAULT_SATISFACTION_MIN = 1
DEFAULT_SATISFACTION_MAX = 5


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str
    severity: str = SEVERITY_FAIL


class DataQualityError(RuntimeError):
    """Levantada quando uma checagem de severidade `fail` falha."""


class QualityConfigError(ValueError):
    """Configuração do gate de qualidade inválida."""


@dataclass(frozen=True)
class QualityConfig:
    """Severidades por checagem e faixa de satisfação, vindas do config."""

    severity: Mapping[str, str]
    satisfaction_min: int
    satisfaction_max: int

    def severity_of(self, check: str) -> str:
        return self.severity.get(check, SEVERITY_FAIL)

    def is_off(self, check: str) -> bool:
        return self.severity_of(check) == SEVERITY_OFF


def load_quality_config(raw: Mapping[str, Any] | None) -> QualityConfig:
    """Lê o bloco ``quality`` da configuração e valida as severidades."""
    raw = raw or {}
    severity: dict[str, str] = {}
    for check, level in (raw.get("severity") or {}).items():
        if check not in ALL_CHECKS:
            raise QualityConfigError(
                f"quality.severity[{check!r}]: checagem desconhecida. "
                f"Existentes: {', '.join(ALL_CHECKS)}."
            )
        level = str(level).strip().lower()
        if level not in SEVERITIES:
            raise QualityConfigError(
                f"quality.severity[{check!r}] = {level!r}: severidade inválida. "
                f"Aceitas: {', '.join(SEVERITIES)}."
            )
        if check in STRUCTURAL_CHECKS and level != SEVERITY_FAIL:
            raise QualityConfigError(
                f"quality.severity[{check!r}] = {level!r}: {check} é um invariante "
                "estrutural e não pode ser rebaixado. Sem ele o relatório não fica "
                "divergente do seu modelo, fica inválido. Rebaixáveis: "
                f"{', '.join(COHERENCE_CHECKS)}."
            )
        severity[check] = level

    satisfaction = raw.get("satisfaction") or {}
    smin = int(satisfaction.get("min", DEFAULT_SATISFACTION_MIN))
    smax = int(satisfaction.get("max", DEFAULT_SATISFACTION_MAX))
    if smin > smax:
        raise QualityConfigError(
            f"quality.satisfaction: min ({smin}) maior que max ({smax})."
        )
    return QualityConfig(severity=severity, satisfaction_min=smin, satisfaction_max=smax)


def check_silver(df: DataFrame, settings: "Settings") -> list[CheckResult]:
    """Conjunto de checagens sobre a camada silver (antes de persistir).

    Checagem com severidade ``off`` não é executada: além de não reprovar, ela
    não gasta uma varredura do DataFrame.
    """
    cfg = settings.quality
    results: list[CheckResult] = []

    def record(name: str, passed: bool, detail: str) -> None:
        results.append(CheckResult(name, passed, detail, cfg.severity_of(name)))

    total = df.count()
    if not cfg.is_off(CHECK_SILVER_NOT_EMPTY):
        record(CHECK_SILVER_NOT_EMPTY, total > 0, f"{total} linhas")

    # ticket_id único (dedup por versão funcionou).
    if not cfg.is_off(CHECK_TICKET_ID_UNIQUE):
        distinct_ids = df.select("ticket_id").distinct().count()
        record(
            CHECK_TICKET_ID_UNIQUE,
            distinct_ids == total,
            f"{distinct_ids} ids distintos de {total} linhas",
        )

    # ticket_id nunca nulo.
    if not cfg.is_off(CHECK_TICKET_ID_NOT_NULL):
        null_ids = df.filter(F.col("ticket_id").isNull()).count()
        record(CHECK_TICKET_ID_NOT_NULL, null_ids == 0, f"{null_ids} nulos")

    # Nenhuma duração negativa sobreviveu à limpeza.
    if not cfg.is_off(CHECK_NO_NEGATIVE_DURATION):
        negativos = df.filter(F.col("resolution_minutes") < 0).count()
        record(CHECK_NO_NEGATIVE_DURATION, negativos == 0, f"{negativos} negativos")

    # Domínio de prioridade: deriva da política de SLA (fonte única).
    if not cfg.is_off(CHECK_PRIORITY_DOMAIN):
        prioridades_validas = settings.sla_policy.priorities
        achadas = {r["priority"] for r in df.select("priority").distinct().collect()}
        invalidas = achadas - prioridades_validas
        record(
            CHECK_PRIORITY_DOMAIN,
            len(invalidas) == 0,
            f"inesperadas: {sorted(invalidas)}" if invalidas else "ok",
        )

    # Domínio de status: códigos canônicos (a silver já traduziu a origem).
    if not cfg.is_off(CHECK_STATUS_DOMAIN):
        status_achados = {r["status"] for r in df.select("status").distinct().collect()}
        status_invalidos = status_achados - set(STATUS_DOMAIN)
        record(
            CHECK_STATUS_DOMAIN,
            len(status_invalidos) == 0,
            f"inesperados: {sorted(status_invalidos)}" if status_invalidos else "ok",
        )

    # export_date presente em todas as linhas (identidade da carga).
    if not cfg.is_off(CHECK_EXPORT_DATE_PRESENT):
        sem_export = df.filter(F.col("export_date").isNull()).count()
        record(CHECK_EXPORT_DATE_PRESENT, sem_export == 0, f"{sem_export} sem export_date")

    # --- coerência de modelo (rebaixável) ---------------------------------
    # Aberto não tem encerramento nem duração.
    if not cfg.is_off(CHECK_OPEN_WITHOUT_CLOSURE):
        abertos_incoerentes = df.filter(
            F.col("status").isin(*OPEN_STATUSES)
            & (F.col("closed_at").isNotNull() | F.col("resolution_minutes").isNotNull())
        ).count()
        record(
            CHECK_OPEN_WITHOUT_CLOSURE,
            abertos_incoerentes == 0,
            f"{abertos_incoerentes} abertos com closed_at/duração",
        )

    # Resolvido sempre tem encerramento e duração.
    if not cfg.is_off(CHECK_RESOLVED_WITH_CLOSURE):
        resolvidos_incoerentes = df.filter(
            (F.col("status") == STATUS_RESOLVED)
            & (F.col("closed_at").isNull() | F.col("resolution_minutes").isNull())
        ).count()
        record(
            CHECK_RESOLVED_WITH_CLOSURE,
            resolvidos_incoerentes == 0,
            f"{resolvidos_incoerentes} resolvidos sem closed_at/duração",
        )

    # Cancelado: encerrado, mas sem resolução (ver GLOSSARY.md).
    if not cfg.is_off(CHECK_CANCELLED_WITHOUT_RESOLUTION):
        cancelados_incoerentes = df.filter(
            (F.col("status") == STATUS_CANCELLED)
            & (F.col("closed_at").isNull() | F.col("resolution_minutes").isNotNull())
        ).count()
        record(
            CHECK_CANCELLED_WITHOUT_RESOLUTION,
            cancelados_incoerentes == 0,
            f"{cancelados_incoerentes} cancelados incoerentes",
        )

    # satisfaction_score, quando presente, dentro da faixa CONFIGURADA.
    if not cfg.is_off(CHECK_SATISFACTION_IN_RANGE):
        fora_faixa = df.filter(
            F.col("satisfaction_score").isNotNull()
            & ~F.col("satisfaction_score").between(cfg.satisfaction_min, cfg.satisfaction_max)
        ).count()
        record(
            CHECK_SATISFACTION_IN_RANGE,
            fora_faixa == 0,
            f"{fora_faixa} fora de {cfg.satisfaction_min}..{cfg.satisfaction_max}",
        )

    return results


def assert_all(results: list[CheckResult]) -> None:
    """Loga cada checagem com nome, severidade e detalhe; para se preciso.

    Só severidade ``fail`` interrompe o pipeline. As em ``warn`` aparecem na
    saída mesmo quando falham — e mesmo quando passam, para que o operador veja
    o que passou raspando em vez de descobrir no relatório.
    """
    marcas = {
        (True, SEVERITY_FAIL): "OK    ",
        (True, SEVERITY_WARN): "OK    ",
        (False, SEVERITY_FAIL): "FALHOU",
        (False, SEVERITY_WARN): "AVISO ",
    }
    for r in results:
        marca = marcas.get((r.passed, r.severity), "OK    ")
        print(f"[quality] {marca} {r.name} ({r.severity}): {r.detail}")

    falhas = [r for r in results if not r.passed and r.severity == SEVERITY_FAIL]
    if falhas:
        nomes = ", ".join(r.name for r in falhas)
        raise DataQualityError(f"Checagens de qualidade falharam: {nomes}")
