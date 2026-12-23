"""O contrato de entrada conferido em execução, e não só nos testes do adotante.

Até a 2.0.0 nada conferia, em execução, que um export cumpria o contrato. O
`contract_kit` valida um adaptador **nos testes dele**; o caminho real ia do
adaptador direto para o write da bronze. O resultado, medido na issue #47: um
export com nomes de coluna de ferramenta real morre no write com
`DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES` — mensagem do motor de
armazenamento, que manda habilitar *column mapping* do Delta e não diz nada
sobre os 16 campos do pipeline.

Estes testes não precisam de Spark: a conferência olha nomes de coluna, e é
justamente por olhar só isso que ela roda antes de qualquer trabalho.
"""
from __future__ import annotations

import io
from pathlib import Path

import pytest

from servicedesk_pipeline import ingest_bronze
from servicedesk_pipeline.adapters.base import (
    FORBIDDEN_IN_COLUMN_NAMES,
    REQUIRED_FIELDS,
    Export,
    ExportContractError,
    SourceAdapter,
    check_export_contract,
)

RAIZ = Path(__file__).resolve().parents[1]

# As colunas do export com cara de GLPI que a medição da #47 usou. É o caso que
# motivou este ticket, e o que prova que renomear não bastaria.
COLUNAS_GLPI = [
    "ID",
    "Título",
    "Status",
    "Prioridade",
    "Categoria",
    "Origem da requisição",
    "Localização",
    "Técnico",
    "Requerente",
    "Data de abertura",
    "Data de solução",
    "Tempo de solução (minutos)",
    "Pesquisa de satisfação",
]

# O mapeamento mais generoso possível do export acima para o contrato: 12 dos
# 16 campos. É o teto do que um `column_map` entregaria.
RENOMEADAS_DO_GLPI = [
    "ticket_id",
    "status",
    "priority",
    "category",
    "channel",
    "site",
    "technician_name",
    "requester_id",
    "opened_at",
    "closed_at",
    "resolution_minutes",
    "satisfaction_score",
]


def test_export_completo_passa():
    check_export_contract(list(REQUIRED_FIELDS), "origem_de_teste")


def test_colunas_extras_de_nome_limpo_passam():
    """A bronze preserva o que a origem manda (ADR 0002) — extra não é erro."""
    check_export_contract(
        [*REQUIRED_FIELDS, "titulo", "custo_estimado"], "origem_de_teste"
    )


def test_export_de_ferramenta_real_falha_nomeando_o_que_falta():
    with pytest.raises(ExportContractError) as erro:
        check_export_contract(COLUNAS_GLPI, "chamados_2026-01.csv")
    msg = str(erro.value)
    assert "chamados_2026-01.csv" in msg
    for campo in REQUIRED_FIELDS:
        assert campo in msg, f"{campo} deveria ser nomeado: nenhum dos 16 chegou"


def test_renomear_as_colunas_nao_basta():
    """O fato que decidiu a issue #54.

    Com o melhor mapeamento possível do export real, quatro campos continuam
    faltando — e três deles vêm do histórico do chamado, não de coluna
    nenhuma. Por isso um `column_map` compraria um erro renomeado, e não um
    caminho que funciona (ADR 0004).
    """
    with pytest.raises(ExportContractError) as erro:
        check_export_contract(RENOMEADAS_DO_GLPI, "renomeado.csv")
    msg = str(erro.value)
    assert "falta(m) 4 de 16" in msg
    for campo in (
        "technician_id",
        "first_response_minutes",
        "reopened",
        "export_date",
    ):
        assert campo in msg


def test_a_mensagem_manda_o_adotante_ao_contrato_e_nao_ao_delta():
    with pytest.raises(ExportContractError) as erro:
        check_export_contract(COLUNAS_GLPI, "qualquer.csv")
    msg = str(erro.value)
    assert "REQUIRED_FIELDS" in msg
    assert "adapters/base.py" in msg
    assert "ADR 0004" in msg
    assert "column mapping" not in msg.lower()


def test_coluna_extra_com_nome_que_o_delta_recusa_falha_com_a_nossa_mensagem():
    """O erro original, agora na nossa voz e antes do write."""
    with pytest.raises(ExportContractError) as erro:
        check_export_contract(
            [*REQUIRED_FIELDS, "Tempo de solução (minutos)"], "export.csv"
        )
    msg = str(erro.value)
    assert "Tempo de solução (minutos)" in msg
    assert "ADR 0002" in msg


@pytest.mark.parametrize("caractere", list(" ,;{}()\t\n="))
def test_todo_caractere_recusado_pelo_motor_e_pego(caractere):
    assert caractere in FORBIDDEN_IN_COLUMN_NAMES
    with pytest.raises(ExportContractError):
        check_export_contract([*REQUIRED_FIELDS, f"extra{caractere}x"], "export.csv")


# --- o portão no caminho da bronze -----------------------------------------
class _FrameFalso:
    """Só o suficiente para a conferência: ela olha nomes de coluna e mais nada."""

    def __init__(self, columns):
        self.columns = columns


class _SettingsFalso:
    def table_path(self, camada, tabela):  # noqa: ANN001
        return f"/nao/importa/{camada}/{tabela}"


class _AdaptadorFalso(SourceAdapter):
    capability = "full_export"

    def __init__(self, columns):
        self._columns = columns

    def fetch_exports(self, spark, settings):  # noqa: ANN001
        yield Export(frame=_FrameFalso(self._columns), source="export_falso")


def test_a_bronze_recusa_antes_de_escrever():
    """Se escrevesse primeiro, o erro seria do Delta — o caminho medido na #47."""
    with pytest.raises(ExportContractError):
        ingest_bronze.run(
            spark=None,
            settings=_SettingsFalso(),
            adapter=_AdaptadorFalso(COLUNAS_GLPI),
        )


# --- a promessa do README ---------------------------------------------------
def test_o_readme_condiciona_a_promessa_de_nao_escrever_codigo():
    """A frase era verdadeira só para CSV já no formato do contrato.

    A estrutura da jornada de adoção é decisão da issue #52; aqui corrige-se a
    afirmação, não o posicionamento.
    """
    readme = io.open(RAIZ / "README.md", encoding="utf-8").read()
    assert "you may not need to write anything at all" not in readme
    # A condição vive no bloco do caminho sem código (issue #52), que é onde o
    # leitor a encontra antes de decidir — e não numa ressalva solta.
    assert "already carries the contract's 16 field names" in readme


# --- o caminho sem código (issue #52) --------------------------------------
BLOCO_SEM_CODIGO = "### Before you write anything: does your source export CSV?"


def test_o_bloco_sem_codigo_vem_antes_de_escreva_seu_adaptador():
    """A posição É a decisão da issue #52.

    O caminho sem código já era mencionado antes — como terceiro item de uma
    lista dentro do passo "escreva seu adaptador", ou seja, depois da frase que
    mais assusta. Se numa reescrita futura o bloco escorregar para depois do
    passo 1, ele volta a ser o que este ticket existiu para consertar.
    """
    readme = io.open(RAIZ / "README.md", encoding="utf-8").read()
    bloco = readme.index(BLOCO_SEM_CODIGO)
    passo_1 = readme.index("### 1. Write your adapter")
    assert bloco < passo_1


def test_o_bloco_sem_codigo_nomeia_o_caminho_inteiro():
    """Prometer "sem código" sem dizer o que custa seria a mentira de novo."""
    readme = io.open(RAIZ / "README.md", encoding="utf-8").read()
    bloco = readme[readme.index(BLOCO_SEM_CODIGO) : readme.index("### 1. Write your adapter")]
    for exigencia in ("export_date", "technician_id", "first_response_minutes", "status_map"):
        assert exigencia in bloco, f"o bloco não diz o que fazer com {exigencia}"


def test_a_armadilha_do_reopened_esta_nos_tres_lugares():
    """README, adaptador e contrato público precisam concordar.

    Quem escreve SQL contra `fact_tickets` lê o contrato, não o README — e é
    quem mais precisa do aviso, porque recebe o dado sem saber como chegou.
    """
    lugares = {
        "README.md": RAIZ / "README.md",
        "csv_files.py": RAIZ / "src/servicedesk_pipeline/adapters/csv_files.py",
        "fact-tickets.md": RAIZ / "docs/contracts/fact-tickets.md",
    }
    for nome, caminho in lugares.items():
        texto = io.open(caminho, encoding="utf-8").read()
        assert "reopen_rate_pct" in texto, f"{nome} não nomeia a métrica afetada"
        assert "reopened" in texto, f"{nome} não nomeia o campo"


def test_o_contrato_publico_nao_mudou_de_forma():
    """A ressalva é sobre significado; a coluna continua booleana e não-nula."""
    contrato = io.open(RAIZ / "docs/contracts/fact-tickets.md", encoding="utf-8").read()
    linha = next(
        l for l in contrato.splitlines() if l.startswith("| `reopened` |")
    )
    assert "`boolean`" in linha
    assert linha.rstrip().endswith("| never |")
