"""Validação da configuração — falha antes de o Spark subir.

A superfície de configuração triplicou com a generalização: mapa de valores da
origem, política de SLA com chave composta, âncora de competência, severidades
do gate, faixa de satisfação, adaptador. Antes disso, configuração errada
aparecia como ``KeyError`` dentro de um executor Spark, minutos depois do
start, com um stack trace que não dizia qual chave estava errada.

Esta validação roda **antes** de iniciar a SparkSession, e sobre os valores
**efetivos** — ou seja, já com os overrides de variável de ambiente aplicados,
que é onde os erros de produção costumam estar.

Divisão de trabalho, deliberada
-------------------------------
Pydantic valida **forma e tipo**: ``storage.backend`` é um dos dois valores
aceitos? ``spark.shuffle_partitions`` é inteiro positivo? A mensagem pronta do
pydantic para isso é melhor que a que escreveríamos.

Os módulos de domínio validam **regra de domínio**, e continuam donos disso:
``sla.load_policy`` explica por que o fallback é obrigatório,
``quality_checks.load_quality_config`` explica por que um invariante estrutural
não é rebaixável, ``domain.load_status_map`` explica por que os quatro códigos
precisam estar cobertos. Reescrever isso como validador pydantic trocaria
mensagens que ensinam por mensagens que só apontam.

O que esta camada acrescenta de fato é a **coerência entre seções**, que não
tinha dono nenhum: uma chave de política de SLA que referencia um atributo que
o contrato de entrada não tem, ou um adaptador que não importa.

O que ela deliberadamente **não** valida é o conteúdo de ``source.options``.
Opção de adaptador é do adaptador (ADR 0004), e validá-la aqui obrigaria esta
camada a conhecer todo adaptador que existe — inclusive os que ainda não foram
escritos. Em vez disso ela chama ``validate_options`` do adaptador resolvido:
a validação continua acontecendo antes do Spark, mas quem a faz é quem sabe.
"""
from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .adapters import REQUIRED_FIELDS, AdapterError, resolve_adapter
from .sla import PRIORITY


class ConfigurationError(ValueError):
    """Configuração inválida. A mensagem aponta a chave e o valor aceito."""


class _S3Schema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    bucket: str = Field(min_length=1)
    prefix: str
    region: str = Field(min_length=1)


class _StorageSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    backend: Literal["local", "s3"]
    table_format: Literal["delta", "parquet"]
    local_root: str = Field(min_length=1)
    s3: _S3Schema


class _SparkSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    app_name: str = Field(min_length=1)
    master: str = Field(min_length=1)
    shuffle_partitions: int = Field(gt=0)


class _PostgresSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool
    host: str = Field(min_length=1)
    port: int = Field(gt=0, lt=65536)
    database: str = Field(min_length=1)
    user: str = Field(min_length=1)
    password: str
    schema_: str = Field(min_length=1, alias="schema")


class _SourceSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    adapter: str = Field(min_length=1)
    # Repassadas ao adaptador sem interpretação: só se exige que sejam um mapa.
    # O CONTEÚDO é conferido pelo próprio adaptador, em `validate_options` —
    # ver `_check_cross_section`.
    options: dict[str, Any] = {}


class _PipelineSchema(BaseModel):
    """Forma e tipo das seções sem loader de domínio próprio."""

    model_config = ConfigDict(extra="forbid")

    storage: _StorageSchema
    spark: _SparkSchema
    source: _SourceSchema
    postgres: _PostgresSchema


def _raw_if_uncoercible(get, fallback):  # noqa: ANN001
    """O valor efetivo; ou o valor cru, se o acessor não conseguir convertê-lo.

    Os acessores de `Settings` coagem tipos (`int(...)`), e uma coerção que
    falha levanta um ValueError sem dizer QUAL chave estava errada. Devolvendo
    o valor cru, quem reporta é o pydantic — que sabe o nome da chave.
    """
    try:
        return get()
    except (ValueError, TypeError):
        return fallback()


def _effective(settings) -> dict[str, Any]:  # noqa: ANN001
    """Monta os valores EFETIVOS, com os overrides de ambiente já aplicados."""
    pg = _raw_if_uncoercible(lambda: settings.pg, lambda: settings.raw["serving"]["postgres"])
    return {
        "storage": {
            "backend": settings.backend,
            "table_format": settings.table_format,
            "local_root": settings.local_root,
            "s3": {
                "bucket": settings.s3_bucket,
                "prefix": settings.s3_prefix,
                "region": settings.s3_region,
            },
        },
        "spark": {
            "app_name": settings.app_name,
            "master": settings.spark_master,
            "shuffle_partitions": _raw_if_uncoercible(
                lambda: settings.shuffle_partitions,
                lambda: settings.raw["spark"]["shuffle_partitions"],
            ),
        },
        "source": {
            "adapter": settings.source_adapter,
            # `source_options` constrói um dict, e `options: "texto"` no YAML
            # faria isso levantar ValueError aqui — antes de o pydantic poder
            # dizer QUAL chave está errada. Devolvendo o valor cru, quem reporta
            # é quem sabe o nome dela.
            "options": _raw_if_uncoercible(
                lambda: settings.source_options,
                lambda: (settings.raw.get("source") or {}).get("options"),
            ),
        },
        "postgres": {
            "enabled": settings.pg_enabled,
            "host": pg["host"],
            "port": pg["port"],
            "database": pg["database"],
            "user": pg["user"],
            "password": pg["password"],
            "schema": pg["schema"],
        },
    }


# Chaves conhecidas de cada seção do YAML, para apontar erro de digitação.
# `_effective` lê por acessor e não enxergaria uma chave a mais; e uma chave a
# mais costuma ser uma chave a menos escrita errado.
KNOWN_KEYS: dict[str, set[str]] = {
    "storage": {"backend", "table_format", "local_root", "s3"},
    "spark": {"app_name", "master", "shuffle_partitions"},
    # `options` é conhecida, mas o conteúdo NÃO é validado aqui: cada
    # adaptador é dono das opções dele e recusa as que não entende.
    "source": {"adapter", "options"},
    "cycle": {"anchor"},
    "quality": {"severity", "satisfaction"},
    "sla_policy": {"key", "resolution", "first_response"},
    "serving": {"postgres"},
    "marts": {"extra"},
}
KNOWN_SECTIONS = {*KNOWN_KEYS, "project", "status_map"}


# Seções que existiram até a 1.x e saíram numa mudança de versão maior. Quem
# atravessa uma delas merece saber para onde a configuração foi, e não um
# "seção desconhecida" que o deixa procurando um erro de digitação que não
# cometeu.
REMOVED_SECTIONS: dict[str, str] = {
    "ingestion": (
        "ingestion: a seção saiu na 2.0.0. As três opções eram do ADAPTADOR DE "
        "REFERÊNCIA, de mais nenhum, e passaram para `source.options`, onde as "
        "de qualquer adaptador sempre estiveram (ADR 0004):\n"
        "\n"
        "      source:\n"
        "        adapter: reference\n"
        "        options:\n"
        "          raw_format: json\n"
        "          tickets_per_run: 20000\n"
        "          cycles: 6\n"
        "\n"
        "    Os overrides TICKETS_PER_RUN e CYCLES seguem funcionando. Se o seu "
        "`source.adapter` não é `reference`, pode apagar a seção: ela nunca teve "
        "efeito sobre outro adaptador."
    ),
}


def _check_removed_sections(raw: dict[str, Any]) -> list[str]:
    """Seções de uma versão maior anterior, com o caminho de migração."""
    return [msg for section, msg in REMOVED_SECTIONS.items() if section in raw]


def _check_unknown_keys(raw: dict[str, Any]) -> list[str]:
    """Chaves que o pipeline não conhece — quase sempre erro de digitação."""
    problemas: list[str] = []
    for section in set(raw) - KNOWN_SECTIONS - set(REMOVED_SECTIONS):
        problemas.append(
            f"{section}: seção desconhecida. Seções: {', '.join(sorted(KNOWN_SECTIONS))}."
        )
    for section, conhecidas in KNOWN_KEYS.items():
        bloco = raw.get(section)
        if not isinstance(bloco, dict):
            continue
        for chave in set(bloco) - conhecidas:
            problemas.append(
                f"{section}.{chave}: chave desconhecida. Em {section}: "
                f"{', '.join(sorted(conhecidas))}."
            )
    return problemas


def _format_pydantic(err: ValidationError) -> str:
    linhas = []
    for e in err.errors():
        chave = ".".join(str(p) for p in e["loc"]).replace("schema_", "schema")
        linhas.append(f"  {chave}: {e['msg']} (recebido: {e.get('input')!r})")
    return "\n".join(linhas)


def _check_cross_section(settings) -> list[str]:  # noqa: ANN001
    """Coerência ENTRE seções — o que nenhum loader isolado consegue ver."""
    problemas: list[str] = []

    # A chave da política de SLA referencia atributos do chamado. Se um deles
    # não está no contrato de entrada, nenhum adaptador vai entregá-lo e o
    # prazo cairia sempre no fallback, em silêncio.
    policy = settings.sla_policy
    for parte in policy.key:
        if parte != PRIORITY and parte not in REQUIRED_FIELDS:
            problemas.append(
                f"sla_policy.key referencia {parte!r}, que não existe no contrato de "
                f"entrada. Atributos disponíveis: {', '.join(sorted(REQUIRED_FIELDS))}."
            )

    # A âncora de competência também é uma coluna do contrato.
    anchor = settings.cycle_anchor_column
    if anchor not in REQUIRED_FIELDS:
        problemas.append(
            f"cycle.anchor resolve para a coluna {anchor!r}, que não existe no contrato "
            "de entrada."
        )

    # O adaptador precisa ser importável — erro de digitação aqui só apareceria
    # na primeira execução. E, importado, é ele quem conhece as próprias
    # opções: o núcleo não lê `source.options`, pergunta ao dono (ADR 0004).
    #
    # Perguntar AQUI, e não em `prepare`, é o que mantém a promessa de falhar
    # antes do Spark: `prepare` só roda se a etapa `source` estiver nas
    # `--steps`, e `--steps bronze silver` com uma opção errada descobriria o
    # problema depois da SparkSession.
    try:
        resolve_adapter(settings).validate_options(settings)
    except AdapterError as exc:
        problemas.append(str(exc))

    return problemas


def validate_settings(settings) -> None:  # noqa: ANN001
    """Valida a configuração inteira. Levanta ``ConfigurationError`` se inválida.

    Chamada pelo orquestrador antes de qualquer trabalho. Reúne os problemas
    de domínio e de coerência numa mensagem só, em vez de obrigar a descobrir
    um por execução.
    """
    # Primeiro o que tem explicação pronta: uma seção removida numa versão
    # maior não é erro de digitação, e tratá-la como tal manda o adotante
    # procurar o problema no lugar errado.
    removidas = _check_removed_sections(settings.raw)
    if removidas:
        raise ConfigurationError(
            "Configuração inválida:\n" + "\n".join(f"  - {p}" for p in removidas)
        )

    desconhecidas = _check_unknown_keys(settings.raw)
    if desconhecidas:
        raise ConfigurationError(
            "Configuração inválida:\n" + "\n".join(f"  - {p}" for p in desconhecidas)
        )

    try:
        efetivos = _effective(settings)
    except KeyError as exc:
        raise ConfigurationError(
            f"Configuração inválida: chave obrigatória ausente: {exc.args[0]!r}."
        ) from exc

    try:
        _PipelineSchema.model_validate(efetivos)
    except ValidationError as exc:
        raise ConfigurationError(
            "Configuração inválida (forma/tipo):\n" + _format_pydantic(exc)
        ) from exc

    problemas: list[str] = []

    # Loaders de domínio: cada um com a mensagem que ensina o porquê.
    for rotulo, acesso in (
        ("status_map", lambda: settings.status_map),
        ("cycle.anchor", lambda: settings.cycle_anchor_column),
        ("sla_policy", lambda: settings.sla_policy),
        ("quality", lambda: settings.quality),
        ("marts.extra", lambda: settings.extra_marts),
    ):
        try:
            acesso()
        except ValueError as exc:
            problemas.append(f"[{rotulo}] {exc}")

    # Coerência entre seções só faz sentido se os loaders passaram.
    if not problemas:
        problemas.extend(_check_cross_section(settings))

    if problemas:
        raise ConfigurationError(
            "Configuração inválida:\n" + "\n".join(f"  - {p}" for p in problemas)
        )
