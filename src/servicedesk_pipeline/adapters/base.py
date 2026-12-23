"""Fronteira de integração: o contrato que todo adaptador de origem cumpre.

Este é o **único** ponto do projeto que conhece a existência de origens. O
núcleo — limpeza, gate, fato, marts — não importa adaptador nenhum e não sabe
se o dado veio de um CSV, de uma API do Jira ou de uma tabela do ServiceNow.
Quem adota o projeto escreve **um adaptador** e **uma configuração**, e não
altera o núcleo (ADR 0004).

A alternativa considerada e rejeitada no ADR 0004 foi um ingestor configurável
por mapeamento declarativo de colunas. Origens reais exigem lógica — paginação
de API, junção de tabelas, derivação de ``closed_at`` a partir de um histórico
— e mapeamento declarativo viraria uma linguagem de programação pior que
Python. Aqui o adaptador é código, e é por isso que ele consegue ser pequeno.

O contrato de entrada
---------------------
Um adaptador entrega **exports**: lotes de chamados no estado em que estavam
num instante, com a data de referência explícita em cada linha
(``export_date``). Os campos obrigatórios estão em ``REQUIRED_FIELDS``.

Opções
------
Tudo o que um adaptador precisa saber para funcionar vem de ``source.options``,
e esse é o **único** lugar: o núcleo repassa o mapa sem interpretar, e o
adaptador recusa o que não entende (``validate_options``). Não há seção de
configuração por adaptador no topo do YAML — a de referência não é privilegiada
por ter vindo primeiro.

Capacidade
----------
Todo adaptador **declara** o que entrega:

  * ``full_export`` — toda a base a cada entrega;
  * ``incremental`` — apenas o que mudou.

A capacidade é propriedade da origem, não preferência do adotante, e por isso
é atributo da classe e não configuração. Funcionalidades exigem capacidades: a
reconstrução de edição só é correta sobre ``full_export``, porque o corte por
data de referência só reproduz o universo da época se a entrega for completa.
"""
from __future__ import annotations

import importlib
from abc import ABC, abstractmethod
from typing import ClassVar, Iterator, NamedTuple

from pyspark.sql import DataFrame, SparkSession

# --- capacidades -----------------------------------------------------------
CAPABILITY_FULL_EXPORT = "full_export"
CAPABILITY_INCREMENTAL = "incremental"
CAPABILITIES = (CAPABILITY_FULL_EXPORT, CAPABILITY_INCREMENTAL)

# --- contrato de entrada ---------------------------------------------------
# Campos que todo export precisa trazer, com o tipo esperado depois da
# tipagem da silver. O adaptador pode entregar tudo como string (um CSV
# entrega): a conversão é da silver. O que ele NÃO pode é omitir um campo.
REQUIRED_FIELDS: dict[str, str] = {
    "ticket_id": "string — identificador do chamado na origem, único por export",
    "opened_at": "timestamp — abertura do chamado",
    "closed_at": "timestamp ou nulo — encerramento (resolução ou cancelamento)",
    "status": "string — status na origem; traduzido pelo status_map da configuração",
    "priority": "string — prioridade na origem; precisa existir na política de SLA",
    "category": "string — categoria do chamado",
    "channel": "string — canal de abertura",
    "site": "string — unidade/localidade do chamado",
    "technician_id": "string — identificador do técnico responsável",
    "technician_name": "string — nome do técnico responsável",
    "requester_id": "string — identificador de quem abriu",
    "first_response_minutes": "inteiro ou nulo — minutos até o primeiro contato",
    "resolution_minutes": "inteiro ou nulo — minutos até a resolução",
    "satisfaction_score": "inteiro ou nulo — avaliação, na faixa configurada",
    "reopened": "booleano — se o chamado já foi reaberto alguma vez",
    "export_date": "timestamp — DATA DE REFERÊNCIA do export, igual em todas as linhas",
}


# Os mesmos campos, em forma legível por máquina: é o que o kit de teste de
# contrato (`contract_kit.py`) usa para verificar que os valores entregues são
# conversíveis. Fica junto de REQUIRED_FIELDS de propósito — um teste garante
# que os dois cobrem exatamente os mesmos campos.
FIELD_TYPES: dict[str, str] = {
    "ticket_id": "string",
    "opened_at": "timestamp",
    "closed_at": "timestamp",
    "status": "string",
    "priority": "string",
    "category": "string",
    "channel": "string",
    "site": "string",
    "technician_id": "string",
    "technician_name": "string",
    "requester_id": "string",
    "first_response_minutes": "int",
    "resolution_minutes": "int",
    "satisfaction_score": "int",
    "reopened": "boolean",
    "export_date": "timestamp",
}

# Campos que não podem ser nulos em entrega nenhuma. Os demais podem: um chamado
# aberto não tem encerramento, e nem toda origem registra primeira resposta.
NEVER_NULL_FIELDS: tuple[str, ...] = ("ticket_id", "opened_at", "export_date")

# Caracteres que o Delta recusa em nome de coluna. O conjunto é do motor, não
# nosso: ele aparece literalmente na mensagem do
# ``DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES``. Nome de coluna de ferramenta
# real quase sempre tem espaço ou parêntese ("Tempo de solução (minutos)"), e
# por isso o write da bronze é onde um export real morre primeiro.
FORBIDDEN_IN_COLUMN_NAMES: str = " ,;{}()\n\t="


class Export(NamedTuple):
    """Uma entrega da origem, pronta para a bronze."""

    frame: DataFrame
    # Identificador de proveniência: caminho de arquivo, endpoint, consulta.
    # Vai para a bronze como metadado, e é o que torna a carga auditável.
    source: str


# --- erros -----------------------------------------------------------------
class AdapterError(RuntimeError):
    """Problema na fronteira de origem."""


class UnknownAdapterError(AdapterError):
    """O adaptador pedido na configuração não existe."""


class AdapterCapabilityError(AdapterError):
    """A capacidade declarada é desconhecida, ou não atende a funcionalidade."""


class ExportContractError(AdapterError):
    """O export entregue não cumpre o contrato de entrada."""


class SourceAdapter(ABC):
    """O que um adaptador de origem precisa oferecer."""

    #: ``full_export`` ou ``incremental``. Declaração, não configuração.
    capability: ClassVar[str]

    def __init_subclass__(cls, **kwargs: object) -> None:
        super().__init_subclass__(**kwargs)
        declared = getattr(cls, "capability", None)
        if declared is None:
            raise AdapterCapabilityError(
                f"{cls.__name__} não declara `capability`. Todo adaptador precisa "
                f"declarar uma de: {', '.join(CAPABILITIES)}."
            )
        if declared not in CAPABILITIES:
            raise AdapterCapabilityError(
                f"{cls.__name__}.capability = {declared!r} é desconhecida. "
                f"Aceitas: {', '.join(CAPABILITIES)}."
            )

    def validate_options(self, settings) -> None:  # noqa: ANN001
        """Confere as opções de ``source.options``, antes de qualquer trabalho.

        O núcleo não interpreta opção de adaptador nenhuma (ADR 0004) — mas
        ele precisa que **alguém** as confira cedo, e o único que sabe o que
        ``directory`` ou ``raw_format`` significam é quem as lê. Então o núcleo
        não lê o mapa: ele pergunta ao dono.

        Sem este gancho, a validação de opção só aconteceria em ``prepare`` ou
        em ``fetch_exports``. ``prepare`` só roda se a etapa ``source`` estiver
        nas ``--steps``: quem rodasse ``--steps bronze silver`` com um
        ``directory`` errado descobriria depois de a SparkSession subir, que é
        exatamente o minuto perdido que a validação antecipada existe para
        evitar.

        Levante ``AdapterError`` nomeando a chave e o valor aceito. O padrão é
        não fazer nada: um adaptador sem opções não tem o que validar.
        """
        return None

    def prepare(self, settings) -> None:  # noqa: ANN001
        """Materializa o que a origem precisa antes de ser lida.

        Existe para adaptadores que **produzem** a própria carga — o de
        referência simula os exports e grava os arquivos raw. Um adaptador de
        API não tem o que preparar, e por isso o padrão é não fazer nada.
        """
        return None

    @abstractmethod
    def fetch_exports(self, spark: SparkSession, settings) -> Iterator[Export]:  # noqa: ANN001
        """Produz os exports da origem, em ordem cronológica.

        Cada export vira uma carga anexada à bronze (ADR 0002). Entregar nada
        é erro: o pipeline não tem o que publicar.
        """
        raise NotImplementedError


# Adaptadores que vêm no projeto. Terceiros não entram aqui: são resolvidos
# pelo caminho pontilhado da própria classe (ver `resolve_adapter`).
BUILT_IN_ADAPTERS: dict[str, str] = {
    "reference": "servicedesk_pipeline.adapters.reference:ReferenceAdapter",
    "csv_files": "servicedesk_pipeline.adapters.csv_files:CsvFilesAdapter",
}


def _import_adapter(path: str) -> type[SourceAdapter]:
    module_name, _, class_name = path.partition(":")
    if not class_name:
        raise UnknownAdapterError(
            f"source.adapter = {path!r}: use um nome embutido "
            f"({', '.join(sorted(BUILT_IN_ADAPTERS))}) ou o caminho da sua classe "
            "no formato 'pacote.modulo:Classe'."
        )
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise UnknownAdapterError(
            f"source.adapter = {path!r}: não consegui importar {module_name!r} ({exc})."
        ) from exc
    try:
        cls = getattr(module, class_name)
    except AttributeError as exc:
        raise UnknownAdapterError(
            f"source.adapter = {path!r}: {module_name!r} não define {class_name!r}."
        ) from exc
    if not (isinstance(cls, type) and issubclass(cls, SourceAdapter)):
        raise UnknownAdapterError(
            f"source.adapter = {path!r}: {class_name!r} não é um SourceAdapter."
        )
    return cls


def require_capability(settings, capability: str, feature: str, reason: str) -> SourceAdapter:  # noqa: ANN001
    """Garante que a origem configurada entrega o que `feature` precisa.

    Este é o padrão de "funcionalidade exige capacidade", e a mensagem é o
    produto dele: nomeia a capacidade **exigida**, a **declarada**, o adaptador
    que a declara e a **razão** — porque um erro genérico de validação deixaria
    o adotante achando que configurou errado, quando o que ele tem é uma origem
    que não suporta a funcionalidade.

    A verificação é barata (resolver o adaptador é importar e instanciar) e por
    isso pode vir antes de qualquer IO.
    """
    adapter = resolve_adapter(settings)
    if adapter.capability != capability:
        raise AdapterCapabilityError(
            f"{feature} exige origem de capacidade {capability!r}, e o adaptador "
            f"configurado ({type(adapter).__name__}) declara "
            f"{adapter.capability!r}.\n"
            f"  Por quê: {reason}\n"
            "  A capacidade é declarada pelo adaptador porque é propriedade da "
            "origem, não preferência de configuração (ADR 0004) — para usar esta "
            "funcionalidade é preciso uma origem que entregue "
            f"{capability!r}, não uma mudança de configuração."
        )
    return adapter


def resolve_adapter(settings) -> SourceAdapter:  # noqa: ANN001
    """Instancia o adaptador declarado na configuração.

    É a única função que o orquestrador chama para saber de onde vem o dado —
    e por isso trocar de origem é trocar uma linha de configuração.
    """
    name = settings.source_adapter
    path = BUILT_IN_ADAPTERS.get(name, name)
    return _import_adapter(path)()


# --- conferência do contrato ------------------------------------------------
def check_export_contract(columns, source: str) -> None:
    """Confere um export contra o contrato de entrada, antes de escrevê-lo.

    Quem chama é o **núcleo**, não o adaptador, e isso não fere a fronteira do
    ADR 0004: o contrato de entrada é o lado de cá dela. O núcleo segue sem
    saber de onde o dado veio — ele só confere que chegou na forma combinada.

    Sem esta conferência, um export de ferramenta real morre no write da bronze
    com ``DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES``, uma mensagem do motor de
    armazenamento que manda o adotante habilitar *column mapping* do Delta — e
    não diz nada sobre os 16 campos que o pipeline precisa. Trocar esse erro
    pelo nosso não torna o export real executável: ele **não é**, sem lógica de
    origem. O que muda é que o adotante passa a saber por quê.

    A recusa de nome de coluna não olha o formato de tabela, embora só o
    Delta recuse: o default é Delta, e um export aceito sob Parquet e
    recusado sob Delta seria uma armadilha pior que uma regra única — o
    adotante desenvolveria num formato e quebraria no outro.
    """
    presentes = set(columns)
    faltando = [campo for campo in REQUIRED_FIELDS if campo not in presentes]
    if faltando:
        raise ExportContractError(
            f"[{source}] o export não cumpre o contrato de entrada: "
            f"falta(m) {len(faltando)} de {len(REQUIRED_FIELDS)} campo(s) — "
            f"{', '.join(faltando)}.\n"
            "Export de ferramenta real quase nunca traz os 16: a data de "
            "referência do export, a reabertura e a primeira resposta costumam "
            "vir do histórico do chamado, e não de uma coluna. Derivar o que "
            "falta é trabalho do ADAPTADOR, e é exatamente para isso que ele "
            "existe (ADR 0004) — renomear coluna não resolve.\n"
            "Os 16 campos, com tipo e significado, estão em REQUIRED_FIELDS, "
            "em servicedesk_pipeline/adapters/base.py."
        )

    recusadas = sorted(
        coluna
        for coluna in columns
        if any(c in coluna for c in FORBIDDEN_IN_COLUMN_NAMES)
    )
    if recusadas:
        raise ExportContractError(
            f"[{source}] o export cumpre o contrato, mas traz coluna(s) cujo "
            f"nome o Delta recusa: {', '.join(repr(c) for c in recusadas)}.\n"
            "A bronze preserva os nomes da origem por design (ADR 0002), então "
            "quem descarta ou renomeia coluna extra é o adaptador. O motor "
            "recusa espaço, vírgula, ponto e vírgula, chave, parêntese, "
            "tabulação, quebra de linha e sinal de igual."
        )
