"""Política de SLA — dona única da resolução de prazo de um chamado.

Antes deste módulo o SLA era um dicionário plano ``prioridade -> horas``.
Isso é verdade na nossa origem e falso em quase todas as outras: operações
reais resolvem prazo por prioridade **×** categoria ("Rede/Alta" e
"Software/Alta" não têm o mesmo prazo) ou por prioridade **×** site
(contratos distintos por unidade). Ver ADR 0005.

A política resolve **dois prazos independentes** pela mesma chave: o de
**resolução** (até a solução) e o de **primeira resposta** (até o primeiro
contato do técnico com quem abriu o chamado). Separá-los importa porque em
boa parte dos contratos de Service Desk a primeira resposta é o indicador
mais cobrado, e ela acontece enquanto o chamado ainda está aberto.

Cada prazo tem três partes:

  * **chave** — quais atributos do chamado o decidem. Sempre começa por
    prioridade, podendo ser estendida por categoria ou site. É a mesma para os
    dois prazos: dois eixos de corte diferentes seriam dois conceitos;
  * **regras** — uma lista de combinações da chave com o prazo em horas;
  * **fallback explícito** — o prazo de uma combinação não mapeada. É
    obrigatório: sem ele, uma combinação ausente viraria `sla_hours` nulo, o
    que tira o chamado do universo da métrica sem ninguém perceber.

O prazo de resolução é obrigatório. O de **primeira resposta é opcional**:
origens que não registram o primeiro contato simplesmente não o declaram, e
aí a aderência de primeira resposta fica nula em todo o relatório — fora do
universo da métrica, como qualquer dado ausente. Exigi-lo seria barrar a
adoção de quem não tem o dado, pelo mesmo motivo do ADR 0003.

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
    # Opcional: ausente significa "esta origem não registra primeira resposta".
    first_response: SlaTarget | None = None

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

    def first_response_hours_expr(self) -> Column:
        """Prazo de primeira resposta de cada chamado, em horas corridas.

        Nulo quando a política não declara o prazo — o que tira a aderência de
        primeira resposta do universo da métrica, em vez de inventar um prazo.
        """
        if self.first_response is None:
            return F.lit(None).cast("int")
        return self.first_response.hours_expr(self.key)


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
    first_response = raw.get("first_response")
    return SlaPolicy(
        key=key,
        resolution=_parse_target(raw.get("resolution"), key, "resolution"),
        # Declarado pela metade é erro, não omissão: um bloco presente passa
        # pelas mesmas validações do prazo de resolução.
        first_response=(
            _parse_target(first_response, key, "first_response") if first_response else None
        ),
    )
