"""Política de SLA — dona única da resolução de prazo de um chamado.

Antes deste módulo o SLA era um dicionário plano ``prioridade -> horas``.
Isso é verdade na nossa origem e falso em quase todas as outras: operações
reais resolvem prazo por prioridade **×** categoria ("Rede/Alta" e
"Software/Alta" não têm o mesmo prazo) ou por prioridade **×** site
(contratos distintos por unidade). Ver ADR 0005.

A política tem três partes:

  * **chave** — quais atributos do chamado decidem o prazo. Sempre começa por
    prioridade, podendo ser estendida por categoria ou site;
  * **regras** — uma lista de combinações da chave com o prazo em horas;
  * **fallback explícito** — o prazo de uma combinação não mapeada. É
    obrigatório: sem ele, uma combinação ausente viraria `sla_hours` nulo, o
    que tira o chamado do universo da métrica sem ninguém perceber.

Todo prazo aqui é contado em **HORAS CORRIDAS**. Um chamado crítico aberto
sexta às 18h com SLA de 4h está fora do prazo no sábado às 22h, mesmo sem
ninguém de plantão. É escolha registrada no ADR 0005, não defeito: contar em
horário comercial exigiria um subsistema de calendário (expediente, feriados,
fuso por site) contaminando silver, gold, backlog estourado e reconstrução de
edição.

A política também é a **fonte única do domínio de prioridades**, compartilhada
com o gate de qualidade: as prioridades válidas são as que aparecem nas regras.

Módulo interno: não tem teste próprio. É exercitado pela limpeza da silver e
pela construção da gold, as seams públicas (ver spec: issue #14).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from pyspark.sql import Column
from pyspark.sql import functions as F

# Atributos do chamado que podem compor a chave da política. A prioridade é
# obrigatória e vem sempre primeiro: é o eixo que toda operação de Service Desk
# usa, e é dela que o domínio de prioridades é derivado.
PRIORITY = "priority"
OPTIONAL_KEY_PARTS = ("category", "site")
ALLOWED_KEYS: tuple[tuple[str, ...], ...] = (
    (PRIORITY,),
    (PRIORITY, "category"),
    (PRIORITY, "site"),
)


class SlaPolicyError(ValueError):
    """Configuração de política de SLA inválida."""


@dataclass(frozen=True)
class SlaTarget:
    """Um prazo da política: as regras por chave mais o fallback."""

    rules: tuple[tuple[tuple[str, ...], int], ...]
    default_hours: int

    def hours_expr(self, key: Sequence[str]) -> Column:
        """Expressão Spark que resolve o prazo de cada linha, em horas.

        Uma cadeia de CASE WHEN sobre a chave, terminando no fallback — nunca
        em nulo. A ordem das regras não importa: as combinações são distintas.
        """
        chain: Column | None = None
        for values, hours in self.rules:
            cond = None
            for part, value in zip(key, values):
                test = F.col(part) == F.lit(value)
                cond = test if cond is None else (cond & test)
            assert cond is not None  # chave nunca é vazia (validado na carga)
            chain = F.when(cond, F.lit(hours)) if chain is None else chain.when(cond, F.lit(hours))
        if chain is None:
            return F.lit(self.default_hours)
        return chain.otherwise(F.lit(self.default_hours))


@dataclass(frozen=True)
class SlaPolicy:
    """A política de SLA resolvida a partir da configuração."""

    key: tuple[str, ...]
    resolution: SlaTarget

    @property
    def priorities(self) -> set[str]:
        """Domínio de prioridades válidas — as que aparecem nas regras.

        Fonte única compartilhada com o gate de qualidade: não existe lista
        paralela de prioridades em lugar nenhum do projeto.
        """
        return {values[0] for values, _ in self.resolution.rules}

    def resolution_hours_expr(self) -> Column:
        """Prazo de resolução de cada chamado, em horas corridas."""
        return self.resolution.hours_expr(self.key)


def _parse_key(raw: Any) -> tuple[str, ...]:
    if raw is None:
        return (PRIORITY,)
    if isinstance(raw, str):
        parts: tuple[str, ...] = tuple(p.strip() for p in raw.split("+") if p.strip())
    elif isinstance(raw, Sequence):
        parts = tuple(str(p).strip() for p in raw)
    else:
        raise SlaPolicyError(f"sla_policy.key inválida: {raw!r}")
    if parts not in ALLOWED_KEYS:
        aceitas = " | ".join("+".join(k) for k in ALLOWED_KEYS)
        raise SlaPolicyError(
            f"sla_policy.key inválida: {'+'.join(parts) or '(vazia)'}. Aceitas: {aceitas}."
        )
    return parts


def _parse_target(raw: Mapping[str, Any] | None, key: tuple[str, ...], name: str) -> SlaTarget:
    if not raw:
        raise SlaPolicyError(f"sla_policy.{name} ausente: a política precisa de um prazo.")
    if "default_hours" not in raw:
        raise SlaPolicyError(
            f"sla_policy.{name}.default_hours ausente. O fallback é obrigatório: sem ele, "
            "uma combinação não mapeada viraria prazo nulo e o chamado sairia silenciosamente "
            "do universo da métrica de SLA."
        )
    rules: list[tuple[tuple[str, ...], int]] = []
    seen: set[tuple[str, ...]] = set()
    for i, rule in enumerate(raw.get("rules") or []):
        if "hours" not in rule:
            raise SlaPolicyError(f"sla_policy.{name}.rules[{i}] sem 'hours'.")
        missing = [part for part in key if part not in rule]
        if missing:
            raise SlaPolicyError(
                f"sla_policy.{name}.rules[{i}] não cobre a chave {'+'.join(key)}: "
                f"faltam {', '.join(missing)}."
            )
        extra = [k for k in rule if k != "hours" and k not in key]
        if extra:
            raise SlaPolicyError(
                f"sla_policy.{name}.rules[{i}] traz {', '.join(extra)}, fora da chave "
                f"{'+'.join(key)}. Mude sla_policy.key ou remova o campo."
            )
        values = tuple(str(rule[part]) for part in key)
        if values in seen:
            raise SlaPolicyError(
                f"sla_policy.{name}.rules tem a combinação {'+'.join(values)} mais de uma vez."
            )
        seen.add(values)
        rules.append((values, int(rule["hours"])))
    if not rules:
        raise SlaPolicyError(
            f"sla_policy.{name}.rules vazia: a política ficaria com um prazo único para "
            "todos os chamados, o que esconde a intenção. Declare ao menos uma regra."
        )
    return SlaTarget(rules=tuple(rules), default_hours=int(raw["default_hours"]))


def load_policy(raw: Mapping[str, Any] | None) -> SlaPolicy:
    """Lê o bloco ``sla_policy`` da configuração e devolve a política resolvida."""
    if not raw:
        raise SlaPolicyError("sla_policy ausente na configuração.")
    key = _parse_key(raw.get("key"))
    return SlaPolicy(key=key, resolution=_parse_target(raw.get("resolution"), key, "resolution"))
