"""Kit de teste de contrato do adaptador de origem — para VOCÊ usar no seu CI.

Este módulo é o que separa "projeto que afirma ser extensível" de "projeto que
é extensível". Um documento com exemplos é complemento, não substituto: sem uma
suíte executável, quem escreve um adaptador descobre que errou no primeiro run
do pipeline, com dado meio ingerido, em vez de no CI dele.

Ele é **exportado pelo pacote instalado**: quem fez `pip install` do projeto
importa daqui, sem precisar do repositório.

Como usar
---------
No seu próprio arquivo de teste::

    from servicedesk_pipeline.adapters.contract_kit import SourceAdapterContract

    class TestMeuAdaptador(SourceAdapterContract):
        @pytest.fixture
        def adapter(self):
            return MeuAdaptador()

        @pytest.fixture
        def adapter_settings(self, meu_settings_de_teste):
            return meu_settings_de_teste

E pronto — você aponta a implementação e mais nada. A suíte verifica o contrato
de entrada inteiro.

Arquitetura, e por que ela é assim
----------------------------------
As verificações são **funções puras** (`check_*`), e a classe pytest é só a
casca que as chama. Isso existe para que o próprio kit possa ser testado contra
adaptadores propositalmente quebrados: um kit que não reprova o que deveria dá
garantia falsa, e é pior que kit nenhum.

O que se verifica, e o que NÃO se verifica
------------------------------------------
Verifica-se o **contrato**, não a implementação: quais campos chegam, se os
valores são conversíveis para os tipos do contrato, se a data de referência é
coerente, se a capacidade declarada bate com o comportamento observado, e se ler
duas vezes dá o mesmo resultado.

Não se verifica *de onde* o dado vem, nem em que formato, nem quantos exports
existem — isso é da sua origem, e é justamente o que a fronteira libera.
"""
from __future__ import annotations

from typing import Any, Iterable, NamedTuple

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .base import (
    CAPABILITY_FULL_EXPORT,
    FIELD_TYPES,
    NEVER_NULL_FIELDS,
    REQUIRED_FIELDS,
    SourceAdapter,
)

DOC = "adapters/base.py (REQUIRED_FIELDS) e docs/adr/0004-*.md"


class AdapterContractViolation(AssertionError):
    """O adaptador não cumpre o contrato de entrada.

    É `AssertionError` para que o pytest a apresente como falha de teste, e não
    como erro inesperado: quem está usando o kit está testando, não depurando.
    """


class ExportSample(NamedTuple):
    """Uma entrega trazida para memória, para as verificações olharem."""

    source: str
    columns: tuple[str, ...]
    rows: tuple[dict[str, Any], ...]

    @property
    def ticket_ids(self) -> set[str]:
        return {str(r.get("ticket_id")) for r in self.rows}


def collect_exports(
    adapter: SourceAdapter, spark: SparkSession, settings, limit: int = 20
) -> list[ExportSample]:  # noqa: ANN001
    """Materializa as entregas do adaptador para as verificações.

    Traz para memória de propósito: as checagens são sobre coerência entre
    linhas e entre entregas, e expressá-las em Python é muito mais legível que
    em SQL. `limit` existe para que uma origem com centenas de exports não
    transforme o teste de contrato num teste de carga.
    """
    amostras: list[ExportSample] = []
    for export in adapter.fetch_exports(spark, settings):
        frame = export.frame
        amostras.append(
            ExportSample(
                source=export.source,
                columns=tuple(frame.columns),
                rows=tuple(r.asDict() for r in frame.collect()),
            )
        )
        if len(amostras) >= limit:
            break
    return amostras


def _exigir(amostras: Iterable[ExportSample]) -> list[ExportSample]:
    amostras = list(amostras)
    if not amostras:
        raise AdapterContractViolation(
            "O contrato exige pelo menos UMA entrega: o pipeline não tem o que "
            "publicar sem carga, e publicar uma gold vazia é pior que falhar. "
            "`fetch_exports` não produziu export nenhum."
        )
    return amostras


# ---------------------------------------------------------------------------
# As verificações
# ---------------------------------------------------------------------------

def check_required_fields(amostras: Iterable[ExportSample]) -> None:
    """Toda entrega traz todos os campos obrigatórios."""
    for amostra in _exigir(amostras):
        faltando = sorted(set(REQUIRED_FIELDS) - set(amostra.columns))
        if faltando:
            raise AdapterContractViolation(
                f"O contrato exige os {len(REQUIRED_FIELDS)} campos de entrada em "
                f"TODA entrega, e a entrega {amostra.source!r} não traz: "
                f"{faltando}.\n"
                "  Campo ausente não é campo nulo: a silver precisa da coluna "
                "para poder convertê-la, e o gate precisa dela para poder "
                f"reprovar o dado. Veja {DOC}."
            )


def check_convertible_values(
    amostras: Iterable[ExportSample], spark: SparkSession
) -> None:
    """Os valores entregues são conversíveis para os tipos do contrato.

    O adaptador **pode** entregar tudo como texto — um CSV entrega — e a
    conversão é da silver. O que ele não pode é entregar texto que a silver não
    consegue converter.

    No Spark 4 (modo ANSI) uma conversão malformada **levanta**: a execução para
    com `DateTimeException` no meio da silver, sem dizer qual adaptador nem qual
    valor. Parar é o comportamento certo (ADR 0001) — o que este kit acrescenta
    é descobrir no SEU CI, com o campo e o valor nomeados, em vez de num run com
    dado meio ingerido.

    As verificações usam `try_cast`/`try_to_timestamp` justamente para que o kit
    consiga *reportar* o problema em vez de estourar junto.
    """
    for amostra in _exigir(amostras):
        if not amostra.rows:
            continue
        frame = spark.createDataFrame(
            [{c: _as_text(r.get(c)) for c in amostra.columns} for r in amostra.rows]
        )
        for campo, tipo in FIELD_TYPES.items():
            if campo not in amostra.columns:
                continue  # já reportado por check_required_fields
            convertido = (
                F.try_to_timestamp(campo)
                if tipo == "timestamp"
                else F.col(campo).try_cast(tipo)
            )
            perdidos = (
                frame.where(
                    F.col(campo).isNotNull()
                    & (F.trim(F.col(campo)) != "")
                    & convertido.isNull()
                )
                .select(F.col(campo).alias("valor"))
                .limit(3)
                .collect()
            )
            if perdidos:
                exemplos = [r["valor"] for r in perdidos]
                raise AdapterContractViolation(
                    f"O contrato exige que {campo!r} seja conversível para "
                    f"{tipo!r}, e na entrega {amostra.source!r} há valores que "
                    f"não convertem: {exemplos}.\n"
                    "  Na silver essa conversão LEVANTA e o pipeline para (modo "
                    "ANSI do Spark) — parar é o certo, mas o erro de lá não diz "
                    "qual adaptador nem qual valor. É isto que o kit antecipa. "
                    f"Veja {DOC}."
                )


def _as_text(valor: Any) -> str | None:
    """Normaliza para texto, que é o pior caso que o contrato permite entregar."""
    if valor is None:
        return None
    if isinstance(valor, bool):
        return "true" if valor else "false"
    return str(valor)


def check_reference_date(amostras: Iterable[ExportSample]) -> None:
    """A data de referência existe e é a MESMA em todas as linhas da entrega.

    É o que torna um export um retrato de um instante. Linhas com datas de
    referência diferentes não são uma entrega: são várias misturadas, e o corte
    da reconstrução de edição passa a cortar no meio de um retrato.
    """
    for amostra in _exigir(amostras):
        if "export_date" not in amostra.columns:
            continue  # já reportado por check_required_fields
        valores = {_as_text(r.get("export_date")) for r in amostra.rows}
        if None in valores:
            raise AdapterContractViolation(
                f"O contrato exige `export_date` em toda linha, e a entrega "
                f"{amostra.source!r} tem linha(s) sem ela.\n"
                "  Sem data de referência não há como saber de quando é o "
                f"retrato, e o backlog passa a ser medido contra o relógio de "
                f"quem roda o pipeline. Veja {DOC}."
            )
        if len(valores) > 1:
            raise AdapterContractViolation(
                f"O contrato exige que `export_date` seja IGUAL em todas as "
                f"linhas de uma entrega, e {amostra.source!r} tem "
                f"{len(valores)}: {sorted(valores)[:4]}.\n"
                "  Um export é o retrato da base num instante. Datas "
                "diferentes na mesma entrega são vários retratos misturados, e "
                "a reconstrução de edição passa a cortar no meio de um deles. "
                "Se a sua origem entrega lotes de instantes diferentes, produza "
                f"um Export por instante. Veja {DOC}."
            )


def check_declared_capability(
    adapter: SourceAdapter, amostras: Iterable[ExportSample]
) -> None:
    """A capacidade declarada bate com o comportamento observado.

    Esta é a verificação que mais justifica o kit existir. Um adaptador que
    declara ``full_export`` e entrega lotes parciais não dá erro nenhum: ele
    produz uma **edição reconstruída errada**, meses depois, e ninguém relaciona
    uma coisa à outra.
    """
    amostras = _exigir(amostras)
    if adapter.capability != CAPABILITY_FULL_EXPORT:
        return  # `incremental` não promete entrega completa: nada a verificar

    anterior = amostras[0]
    for atual in amostras[1:]:
        sumiram = sorted(anterior.ticket_ids - atual.ticket_ids)
        if sumiram:
            raise AdapterContractViolation(
                f"{type(adapter).__name__} declara {CAPABILITY_FULL_EXPORT!r}, "
                "que significa 'a base INTEIRA a cada entrega' — mas a entrega "
                f"{atual.source!r} não traz chamados que {anterior.source!r} "
                f"trazia: {sumiram[:5]}.\n"
                "  Isto não quebra o pipeline: ele produz uma edição "
                "reconstruída errada, meses depois, e ninguém relaciona uma "
                "coisa à outra. Se a sua origem entrega só o que mudou, declare "
                "`capability = CAPABILITY_INCREMENTAL` — a reconstrução de "
                "edição será recusada, que é o comportamento correto. Veja "
                f"{DOC}."
            )
        anterior = atual


def check_idempotent_read(
    adapter: SourceAdapter, spark: SparkSession, settings, limit: int = 20
) -> None:  # noqa: ANN001
    """Ler duas vezes a mesma origem dá o mesmo resultado.

    Normalizar é uma função do que está na origem, não de quando se leu. Um
    adaptador que carimba `now()`, embaralha a ordem ou consome um cursor
    quebra a reingestão — e a bronze é append-only justamente para permitir
    reingerir (ADR 0002).
    """
    primeira = _exigir(collect_exports(adapter, spark, settings, limit=limit))
    segunda = _exigir(collect_exports(adapter, spark, settings, limit=limit))

    if [a.source for a in primeira] != [a.source for a in segunda]:
        raise AdapterContractViolation(
            "O contrato exige leitura idempotente, e duas leituras seguidas "
            f"entregaram origens diferentes:\n  1ª: {[a.source for a in primeira]}"
            f"\n  2ª: {[a.source for a in segunda]}\n"
            "  A bronze é append-only para permitir reingerir a mesma carga "
            f"(ADR 0002); leitura não idempotente torna isso impossível."
        )

    for a, b in zip(primeira, segunda):
        if _normalizado(a) != _normalizado(b):
            diferentes = sorted(
                campo
                for campo in a.columns
                if {_as_text(r.get(campo)) for r in a.rows}
                != {_as_text(r.get(campo)) for r in b.rows}
            )
            raise AdapterContractViolation(
                "O contrato exige leitura idempotente, e duas leituras de "
                f"{a.source!r} deram resultados diferentes.\n"
                f"  Campos que mudaram entre as leituras: {diferentes}\n"
                "  Normalizar é função do que está na origem, não de quando se "
                "leu: carimbar `now()`, embaralhar a ordem ou consumir um "
                "cursor quebra a reingestão."
            )


def _normalizado(amostra: ExportSample) -> list[tuple]:
    """A entrega em forma comparável, insensível à ordem das linhas."""
    campos = sorted(amostra.columns)
    linhas = [tuple(_as_text(r.get(c)) for c in campos) for r in amostra.rows]
    # Chave que tolera nulo: comparar None com str levanta, e nulo é valor
    # legítimo em quase todo campo do contrato.
    return sorted(linhas, key=lambda linha: tuple("" if v is None else v for v in linha))


# ---------------------------------------------------------------------------
# A suíte pytest
# ---------------------------------------------------------------------------

class SourceAdapterContract:
    """Herde desta classe e aponte o seu adaptador. Nada mais.

    Sobrescreva `adapter` e `adapter_settings`. Opcionalmente `contract_spark`,
    se você já tem uma SparkSession de teste configurada — o padrão reaproveita
    a sessão ativa, quando há uma.
    """

    #: Quantas entregas no máximo inspecionar, para o teste de contrato não
    #: virar teste de carga numa origem com muitos exports.
    max_exports: int = 20

    @pytest.fixture
    def adapter(self) -> SourceAdapter:
        raise NotImplementedError(
            "Sobrescreva a fixture `adapter` devolvendo uma instância do seu "
            "adaptador de origem."
        )

    @pytest.fixture
    def adapter_settings(self):
        raise NotImplementedError(
            "Sobrescreva a fixture `adapter_settings` devolvendo um Settings que "
            "aponte o seu adaptador para dados de teste."
        )

    @pytest.fixture
    def contract_spark(self) -> SparkSession:
        return (
            SparkSession.builder.appName("contract-kit")
            .master("local[1]")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    @pytest.fixture
    def contract_exports(self, adapter, contract_spark, adapter_settings):
        return collect_exports(
            adapter, contract_spark, adapter_settings, limit=self.max_exports
        )

    # --- os testes ---------------------------------------------------------
    def test_entrega_pelo_menos_um_export(self, contract_exports):
        _exigir(contract_exports)

    def test_traz_todos_os_campos_obrigatorios(self, contract_exports):
        check_required_fields(contract_exports)

    def test_valores_conversiveis_para_os_tipos_do_contrato(
        self, contract_exports, contract_spark
    ):
        check_convertible_values(contract_exports, contract_spark)

    def test_data_de_referencia_presente_e_coerente(self, contract_exports):
        check_reference_date(contract_exports)

    def test_capacidade_declarada_bate_com_o_comportamento(
        self, adapter, contract_exports
    ):
        check_declared_capability(adapter, contract_exports)

    def test_leitura_e_idempotente(self, adapter, contract_spark, adapter_settings):
        check_idempotent_read(
            adapter, contract_spark, adapter_settings, limit=self.max_exports
        )
