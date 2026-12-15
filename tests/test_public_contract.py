"""Testes do contrato público de `fact_tickets` (issue #23, ADR 0006).

**Este arquivo é deliberadamente diferente de todos os outros do repositório.**
Os demais testam comportamento e não forma — forma é detalhe de implementação, e
prendê-la engessa o refactor. Aqui é o contrário: a forma *é* a promessa, porque
o adotante escreve SQL em cima dela.

Ele existe para **quebrar quando alguém renomeia**. A falha dele não é um bug a
contornar: é a pergunta "isso é mudança de versão maior?" sendo feita na hora
certa. Se a resposta for sim, atualize `contract.py`, o documento, e a versão.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

from servicedesk_pipeline.contract import (
    CONTRACT_DOC,
    CORE_MARTS,
    FACT_TICKETS_SCHEMA,
    INTERNAL_COLUMNS,
)
from servicedesk_pipeline.transform_gold import build_gold

DOC = Path(__file__).resolve().parents[1] / CONTRACT_DOC

MUDANCA_DE_CONTRATO = (
    "Isto é MUDANÇA DE CONTRATO PÚBLICO: `fact_tickets` é a interface que o "
    f"adotante consome por SQL. Veja {CONTRACT_DOC}. Renomear uma coluna, mudar "
    "seu tipo ou removê-la é mudança de versão MAIOR — não há caminho de "
    "depreciação: um rename silencioso entrega ao adotante um número errado no "
    "relatório, não um erro. Se a mudança é intencional e de versão maior, "
    "atualize FACT_TICKETS_SCHEMA em contract.py e o documento."
)


@pytest.fixture(scope="module")
def fato(silver_sample):
    return build_gold(silver_sample)["fact_tickets"]


# --------------------------------------------------------------------------
# O fato cumpre o que está declarado
# --------------------------------------------------------------------------

def test_nenhuma_coluna_do_contrato_sumiu_ou_foi_renomeada(fato):
    faltando = sorted(set(FACT_TICKETS_SCHEMA) - set(fato.columns))
    assert not faltando, (
        f"Colunas do contrato ausentes em fact_tickets: {faltando}.\n{MUDANCA_DE_CONTRATO}"
    )


def test_nenhuma_coluna_mudou_de_tipo(fato):
    real = {f.name: f.dataType.simpleString() for f in fato.schema.fields}
    divergentes = {
        nome: (esperado, real[nome])
        for nome, esperado in FACT_TICKETS_SCHEMA.items()
        if nome in real and real[nome] != esperado
    }
    assert not divergentes, (
        "Colunas com tipo diferente do contrato "
        f"(coluna: esperado -> encontrado): {divergentes}.\n{MUDANCA_DE_CONTRATO}"
    )


def test_coluna_nova_no_fato_precisa_entrar_no_contrato(fato):
    """Adicionar coluna é mudança menor e segura — mas tem que ser declarada,
    senão o documento mente por omissão e o adotante se apoia no não prometido."""
    nao_declaradas = sorted(set(fato.columns) - set(FACT_TICKETS_SCHEMA))
    assert not nao_declaradas, (
        f"Colunas em fact_tickets que o contrato não declara: {nao_declaradas}. "
        f"Adicionar coluna é mudança MENOR e permitida, mas declare-a em "
        f"FACT_TICKETS_SCHEMA e documente-a em {CONTRACT_DOC}."
    )


def test_nenhuma_coluna_interna_vazou_para_o_fato(fato):
    """O que é detalhe interno não pode aparecer na interface pública — uma vez
    visível, vira promessa de fato, mesmo sem estar documentada."""
    vazaram = sorted(set(INTERNAL_COLUMNS) & set(fato.columns))
    assert not vazaram, (
        f"Colunas internas expostas em fact_tickets: {vazaram}. Elas mudam sem "
        "aviso; expô-las no fato as torna promessa na prática."
    )


def test_as_marts_nucleo_existem_com_os_nomes_prometidos(silver_sample):
    models = build_gold(silver_sample)
    faltando = sorted(set(CORE_MARTS) - set(models))
    assert not faltando, (
        f"Marts núcleo ausentes: {faltando}. Os NOMES das marts núcleo são parte "
        f"do contrato (as colunas delas não). Veja {CONTRACT_DOC}."
    )


# --------------------------------------------------------------------------
# O teste de esquema realmente pega as três mudanças
# --------------------------------------------------------------------------
# O ticket pede que as três sejam verificadas, não assumidas. Um teste de
# esquema que não pega o que deveria é pior que nenhum: dá garantia falsa.

def _checar(fato) -> None:
    """A verificação do contrato, aplicada a um DataFrame qualquer."""
    real = {f.name: f.dataType.simpleString() for f in fato.schema.fields}
    assert not set(FACT_TICKETS_SCHEMA) - set(real), "coluna ausente"
    assert all(
        real[n] == t for n, t in FACT_TICKETS_SCHEMA.items() if n in real
    ), "tipo divergente"


def test_o_teste_pega_uma_coluna_renomeada(fato):
    with pytest.raises(AssertionError):
        _checar(fato.withColumnRenamed("within_sla", "dentro_do_sla"))


def test_o_teste_pega_uma_coluna_com_tipo_trocado(fato):
    with pytest.raises(AssertionError):
        _checar(fato.withColumn("sla_hours", fato["sla_hours"].cast("string")))


def test_o_teste_pega_uma_coluna_removida(fato):
    with pytest.raises(AssertionError):
        _checar(fato.drop("ticket_id"))


# --------------------------------------------------------------------------
# As duas metades não podem divergir
# --------------------------------------------------------------------------
# Documento e teste "não valem um sem o outro" (texto do ticket). Sem esta
# verificação, o contrato declarado em código e o documentado derivariam em
# silêncio — e o adotante lê o documento, não o código.

def _colunas_documentadas() -> set[str]:
    """Nomes em crase na primeira célula das tabelas de coluna do documento."""
    nomes: set[str] = set()
    for linha in DOC.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^\|\s*`(\w+)`\s*\|", linha)
        if m:
            nomes.add(m.group(1))
    return nomes


def test_o_documento_cobre_exatamente_as_colunas_do_contrato():
    documentadas = _colunas_documentadas()
    assert documentadas == set(FACT_TICKETS_SCHEMA), (
        f"Documento e contrato divergiram.\n"
        f"  declaradas e não documentadas: {sorted(set(FACT_TICKETS_SCHEMA) - documentadas)}\n"
        f"  documentadas e não declaradas: {sorted(documentadas - set(FACT_TICKETS_SCHEMA))}\n"
        f"O adotante lê {CONTRACT_DOC}, não contract.py."
    )


def test_o_documento_nao_documenta_coluna_interna():
    """Critério do ticket: coluna interna não entra no documento como se fosse
    contrato. Ela é NOMEADA na seção do que não é garantido — propositalmente —,
    mas não aparece nas tabelas de coluna."""
    vazaram = sorted(_colunas_documentadas() & set(INTERNAL_COLUMNS))
    assert not vazaram, f"Colunas internas documentadas como contrato: {vazaram}."


def test_o_documento_nomeia_as_marts_nucleo():
    texto = DOC.read_text(encoding="utf-8")
    faltando = [m for m in CORE_MARTS if m not in texto]
    assert not faltando, f"Marts núcleo não nomeadas no documento: {faltando}."


def test_o_documento_declara_rename_como_versao_maior():
    """Critério do ticket: a consequência aceita precisa estar escrita."""
    texto = DOC.read_text(encoding="utf-8").lower()
    assert "major version" in texto
    assert "renaming a column" in texto


def test_o_documento_separa_garantia_de_detalhe_interno():
    texto = DOC.read_text(encoding="utf-8")
    assert "## What is guaranteed, and what is not" in texto
    # as colunas internas são nomeadas como NÃO garantidas
    for col in ("_ingested_at", "cycle_year", "requester_id"):
        assert col in texto, col
