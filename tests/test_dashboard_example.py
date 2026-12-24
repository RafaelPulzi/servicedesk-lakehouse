"""Testes do dashboard de exemplo (issue #26).

O dashboard não é testado por comportamento — ele é um exemplo descartável, e
prender o layout dele seria o oposto do que a issue quer. O que se testa aqui
são as duas promessas que o tornam descartável **de verdade**:

  1. ele consome apenas o contrato público, então não é mais um motivo para o
     núcleo não poder mudar;
  2. não há literal de interface no código dele, então trocar de idioma é
     trocar um arquivo.

Sem estes testes, as duas viram intenção: a primeira volta a quebrar no primeiro
`SELECT` conveniente de uma coluna interna, e a segunda no primeiro `st.metric`
escrito com pressa. São testes de **forma**, pelo mesmo motivo que os do contrato
público: aqui a forma é a promessa.
"""
from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from servicedesk_pipeline.contract import (
    CORE_MARTS,
    FACT_TICKETS_SCHEMA,
    INTERNAL_COLUMNS,
)

DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
APP = DASHBOARD / "app.py"
sys.path.insert(0, str(DASHBOARD))

from locale_pt_br import (  # noqa: E402
    COLUMN_LABELS,
    STATUS_LABELS,
    TEXT,
    MissingTextError,
    status_label,
    t,
)

# Funções do Streamlit que escrevem texto na tela. Uma string literal passada a
# qualquer uma delas é literal de interface.
DISPLAY_CALLS = frozenset({
    "title", "caption", "subheader", "header", "write", "markdown", "metric",
    "warning", "error", "success", "info", "selectbox", "radio", "checkbox",
    "text_input", "set_page_config",
})

# Argumentos nomeados que carregam TEXTO. Os demais são configuração — `layout`,
# `page_icon`, `use_container_width` não são texto de interface e não pertencem
# ao locale.
TEXT_KEYWORDS = frozenset({"help", "label", "page_title", "body", "text"})

APP_TREE = ast.parse(APP.read_text(encoding="utf-8"))


def _display_string_literals() -> list[tuple[int, str]]:
    """Strings literais passadas a chamadas de exibição do Streamlit."""
    achados: list[tuple[int, str]] = []
    for node in ast.walk(APP_TREE):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)):
            continue
        if node.func.attr not in DISPLAY_CALLS:
            continue
        candidatos = [*node.args]
        candidatos += [kw.value for kw in node.keywords if kw.arg in TEXT_KEYWORDS]
        for arg in candidatos:
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                achados.append((node.lineno, arg.value))
    return achados


def _text_keys_used() -> set[str]:
    """Chaves passadas a `t(...)` no código do dashboard."""
    chaves: set[str] = set()
    for node in ast.walk(APP_TREE):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "t"
            and node.args
            and isinstance(node.args[0], ast.Constant)
        ):
            chaves.add(node.args[0].value)
    # `t(cond and "a" or "b")` — a forma condicional usada na âncora
    for node in ast.walk(APP_TREE):
        if isinstance(node, ast.IfExp):
            for lado in (node.body, node.orelse):
                if isinstance(lado, ast.Constant) and isinstance(lado.value, str):
                    chaves.add(lado.value)
    return chaves


# --------------------------------------------------------------------------
# Promessa 1: só o contrato público
# --------------------------------------------------------------------------

def test_le_apenas_tabelas_do_contrato_publico():
    """`load_table` só pode ser chamada com nomes do contrato."""
    permitidos = {"fact_tickets", *CORE_MARTS}
    lidas: set[str] = set()
    for node in ast.walk(APP_TREE):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "load_table"
        ):
            arg = node.args[0]
            if isinstance(arg, ast.Constant):
                lidas.add(arg.value)
            # nomes vindos de constantes do contrato são resolvidos abaixo
    fora = sorted(lidas - permitidos)
    assert not fora, (
        f"O dashboard lê tabelas fora do contrato público: {fora}. Ele é o "
        "exemplo que demonstra que o contrato basta; ler outra coisa o torna "
        "mais um motivo para o núcleo não poder mudar."
    )


def test_nao_nomeia_nenhuma_coluna_interna():
    """Critério do ticket: nada da silver, nada marcado como detalhe interno."""
    fonte = APP.read_text(encoding="utf-8")
    vazaram = sorted(c for c in INTERNAL_COLUMNS if f'"{c}"' in fonte or f"'{c}'" in fonte)
    assert not vazaram, (
        f"O dashboard referencia colunas internas: {vazaram}. Elas mudam sem "
        "aviso (docs/contracts/fact-tickets.md)."
    )


def test_nao_le_a_camada_silver():
    fonte = APP.read_text(encoding="utf-8")
    for proibido in ("silver_tickets", '"silver"', "'silver'"):
        assert proibido not in fonte, f"O dashboard alcança a silver via {proibido!r}."


def test_colunas_exibidas_do_fato_existem_no_contrato():
    """Pega rótulo de coluna que ficou para trás num rename do fato."""
    do_fato = {
        "ticket_id", "opened_at", "status", "category", "priority",
        "technician_name", "sla_hours", "age_hours",
    }
    fora = sorted(do_fato - set(FACT_TICKETS_SCHEMA))
    assert not fora, f"Colunas exibidas que o contrato não declara: {fora}."


# --------------------------------------------------------------------------
# Promessa 2: nenhum literal de interface
# --------------------------------------------------------------------------

def test_nenhum_literal_de_interface_no_codigo():
    """Trocar de idioma tem que ser trocar UM arquivo."""
    literais = _display_string_literals()
    assert not literais, (
        "Literais de interface no código do dashboard (linha, texto): "
        f"{literais}. Todo texto exibido vem de locale_pt_br.py — senão quem "
        "adota em outro idioma precisa caçar strings no código."
    )


def test_toda_chave_de_texto_usada_existe_no_dicionario():
    """Chave inexistente mostraria `section.breached` ao usuário final."""
    faltando = sorted(_text_keys_used() - set(TEXT))
    assert not faltando, f"Chaves usadas que não existem no locale: {faltando}."


def test_nenhuma_chave_de_texto_sobrando():
    """Texto órfão é texto que ninguém revisa."""
    orfas = sorted(set(TEXT) - _text_keys_used())
    assert not orfas, (
        f"Chaves no locale que o dashboard não usa: {orfas}. Remova-as ou use-as."
    )


def test_chave_inexistente_falha_em_vez_de_mostrar_a_chave():
    with pytest.raises(MissingTextError) as err:
        t("secao.que.nao.existe")
    assert "locale_pt_br.py" in str(err.value)


# --------------------------------------------------------------------------
# Rótulos de domínio moram no locale, não no núcleo
# --------------------------------------------------------------------------

def test_os_quatro_codigos_canonicos_tem_rotulo():
    from servicedesk_pipeline.domain import STATUS_DOMAIN

    faltando = sorted(set(STATUS_DOMAIN) - set(STATUS_LABELS))
    assert not faltando, f"Códigos canônicos sem rótulo no locale: {faltando}."


def test_o_modulo_de_dominio_nao_tem_rotulo_de_exibicao():
    """Critério do ticket: os rótulos pt-BR saem de `domain.py`."""
    from servicedesk_pipeline import domain

    arvore = ast.parse(Path(domain.__file__).read_text(encoding="utf-8"))
    # A docstring do módulo cita os rótulos justamente para dizer que eles NÃO
    # moram ali; o que não pode existir é rótulo no código.
    arvore.body = [n for n in arvore.body if not (
        isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)
        and isinstance(n.value.value, str)
    )]
    fonte = ast.unparse(arvore)
    for rotulo in STATUS_LABELS.values():
        assert f'"{rotulo}"' not in fonte, (
            f"O rótulo {rotulo!r} voltou para domain.py. O domínio não tem idioma."
        )


def test_status_desconhecido_volta_como_veio():
    """Se um status inesperado chegou ao painel, o nome dele é a informação."""
    assert status_label("em_espera") == "em_espera"
    assert status_label(None) == "—"


def test_rotulo_de_coluna_so_nomeia_coluna_que_existe():
    """COLUMN_LABELS cobre colunas do fato e das marts núcleo; uma chave que não
    pertence a nenhuma é rótulo de algo que o painel não exibe mais."""
    das_marts = {
        "total_tickets", "resolved", "backlog", "breached_backlog",
        "avg_resolution_hours", "pct_within_sla", "pct_of_cycle_volume",
        "avg_satisfaction", "reopen_rate_pct", "rank_volume", "rank_sla",
        "technician_id", "moving_avg_7d", "opened_date",
    }
    orfas = sorted(set(COLUMN_LABELS) - set(FACT_TICKETS_SCHEMA) - das_marts)
    assert not orfas, f"Rótulos de coluna sem coluna correspondente: {orfas}."


# --------------------------------------------------------------------------
# Rotulado como exemplo
# --------------------------------------------------------------------------

def test_o_painel_se_declara_exemplo_na_propria_tela():
    """Não basta o README dizer: quem abre o painel precisa ler."""
    banner = TEXT["app.example_banner"]
    assert "exemplo" in banner.lower()
    assert "não um produto" in banner
    for node in ast.walk(APP_TREE):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "info"
        ):
            break
    else:  # pragma: no cover
        pytest.fail("O aviso de exemplo não é exibido na tela.")


def test_o_readme_declara_o_dashboard_como_exemplo():
    """Critério do ticket. Procura a declaração, não uma posição no arquivo."""
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    assert "The dashboard is an example, not a product" in readme, (
        "O README não rotula o dashboard como exemplo."
    )
    assert "no stability promise over it" in readme, (
        "O README não diz que não há promessa de estabilidade sobre o dashboard."
    )


# --------------------------------------------------------------------------
# Template repo (issue #27)
# --------------------------------------------------------------------------

def test_o_readme_avisa_cedo_sobre_horas_corridas():
    """Critério do ticket: a limitação mais surpreendente do projeto não pode
    estar em nota de rodapé. Escondê-la é desonestidade por omissão."""
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    posicao = readme.lower().index("calendar hours")
    assert posicao / len(readme) < 0.2, (
        "O aviso de horas corridas aparece tarde demais no README."
    )
    assert "will not match" in readme  # diz a consequência prática


def test_o_readme_explica_a_incompatibilidade_1x_para_2x():
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    assert "does not read artifacts written by 1.x" in readme
    assert "supported path is to recreate" in readme
    # e como isso convive com a bronze append-only
    assert "0002" in readme
    assert "within a major version" in readme


def test_o_readme_aponta_as_tres_portas_de_entrada():
    """Adaptador de referência, kit de contrato e contrato público."""
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    for caminho in (
        "adapters/reference.py",
        "adapters/contract_kit.py",
        "docs/contracts/fact-tickets.md",
    ):
        assert caminho in readme, caminho


def test_a_versao_maior_do_pacote_e_2():
    """O que importa fixar é o MAIOR, não o exato.

    `fact_tickets` é contrato público desde a 2.0.0: renomear uma coluna dele é
    por si só mudança de versão maior (ADR 0006). Então um salto para 3.x tem
    que ser decisão deliberada, e um teste que afirmasse a versão exata só
    mediria se alguém lembrou de editá-lo.
    """
    import tomllib

    raiz = Path(__file__).resolve().parents[1]
    cfg = tomllib.loads((raiz / "pyproject.toml").read_text(encoding="utf-8"))
    maior, menor, *_ = cfg["project"]["version"].split(".")

    assert maior == "2", "subir para 3.x quebra o contrato público — ver ADR 0006"
    assert menor.isdigit()


def test_o_readme_tem_o_passo_a_passo_de_execucao():
    """O README precisa dizer o que acontece quando se roda, e sobretudo ONDE
    PARA — saber onde o pipeline se recusa a continuar é mais útil que saber
    onde ele tem sucesso."""
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    assert "## What happens when you run it" in readme

    from servicedesk_pipeline.run_pipeline import ALL_STEPS

    faltando = [e for e in ALL_STEPS if f"`{e}` step" not in readme]
    assert not faltando, f"Etapas do pipeline ausentes do passo a passo: {faltando}."

    # os pontos de parada são o conteúdo, não enfeite
    assert readme.count("**Stops here**") >= 5


def test_o_passo_a_passo_nomeia_as_colunas_de_proveniencia_reais():
    """Se `to_bronze` mudar o que acrescenta, o passo a passo mente."""
    import inspect

    from servicedesk_pipeline import ingest_bronze

    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    fonte = inspect.getsource(ingest_bronze.to_bronze)
    for col in ("_ingested_at", "_source", "_source_file"):
        assert col in fonte and col in readme, col


# --------------------------------------------------------------------------
# Pré-requisitos: o que o adotante precisa ter ANTES dos dois comandos (#53)
# --------------------------------------------------------------------------

def test_o_readme_declara_os_pre_requisitos_antes_dos_dois_comandos():
    """Medido no #47: em Windows o pipeline morre no write da bronze, 51s
    adentro, com um stack trace de Java sobre `HADOOP_HOME`. Um pré-requisito
    que some volta a custar isso a cada visitante — então ele é afirmado aqui.

    O teste afirma a POSIÇÃO, não só a presença: um pré-requisito escrito
    depois do comando que ele condiciona não é pré-requisito, é errata.
    """
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")

    pre_requisitos = readme.find("### Prerequisites")
    comandos = readme.find("pip install -r requirements.txt")
    assert pre_requisitos != -1, "O README não tem seção de pré-requisitos."
    assert 0 < pre_requisitos < comandos, (
        "Os pré-requisitos aparecem depois do comando que eles condicionam."
    )

    # Java não é opcional e não é óbvio: o PySpark roda na JVM.
    assert "Java 17" in readme

    # A postura sobre Windows, e o caminho suportado junto dela — dizer que não
    # roda sem dizer o que fazer deixaria o avaliador sem saída.
    bloco = readme[pre_requisitos:comandos]
    assert "WSL" in bloco, "Os pré-requisitos não nomeiam WSL."
    assert "wsl --install" in bloco, "Falta o comando que resolve."


def test_o_readme_explica_por_que_windows_nao_serve():
    """Não basta mandar usar WSL: um engenheiro de dados quer saber por quê,
    e a razão é verificável (o PySpark 4.0 embute Hadoop 3.4.1)."""
    readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
    for termo in ("winutils", "HADOOP_HOME", "3.4.1"):
        assert termo in readme, f"A explicação sobre Windows não cita {termo!r}."


def test_a_postura_de_sistema_operacional_esta_no_pyproject():
    """A prosa pode ser contradita sem que ninguém perceba; o classificador não.

    Diz POSIX porque o caminho suportado em Windows é WSL, que é POSIX — a
    tensão está resolvida no metadado e explicada no README.
    """
    import tomllib

    raiz = Path(__file__).resolve().parents[1]
    cfg = tomllib.loads((raiz / "pyproject.toml").read_text(encoding="utf-8"))
    classifiers = cfg["project"]["classifiers"]

    assert "Operating System :: POSIX :: Linux" in classifiers
    assert "Operating System :: MacOS" in classifiers
    assert not any(
        "Windows" in c for c in classifiers
    ), "Declarar Windows contradiz a postura decidida no #53."


def test_a_descricao_do_pacote_esta_em_ingles_como_o_resto_da_superficie():
    """A 2.0.0 passou a superfície pública para inglês; esta era a última
    sobra. Um pacote que se descreve em português e um repositório que se
    descreve em inglês são o mesmo projeto contando duas histórias."""
    import tomllib

    raiz = Path(__file__).resolve().parents[1]
    cfg = tomllib.loads((raiz / "pyproject.toml").read_text(encoding="utf-8"))
    descricao = cfg["project"]["description"]

    assert "Service Desk lakehouse" in descricao
    for palavra in ("chamados", "dados", "para analytics"):
        assert palavra not in descricao, f"descrição voltou ao português: {palavra!r}"


def test_o_readme_descreve_a_saida_que_o_pipeline_de_fato_escreve():
    """A medição da issue #47 pegou a porta de entrada mentindo em três pontos:
    dizia Parquet (escreve Delta), dizia `./lakehouse/` (é `./data/lakehouse/`)
    e não avisava do download do Maven no primeiro run. Prometer o que não
    acontece é pior que prometer menos: custa a avaliação de 5 minutos."""
    raiz = Path(__file__).resolve().parents[1]
    readme = (raiz / "README.md").read_text(encoding="utf-8")
    inicio = readme.index("## Try it in two commands")
    secao = readme[inicio : readme.index("## Adopting it")]

    assert "./data/lakehouse/" in secao
    assert "writes Parquet under `./lakehouse/`" not in readme
    assert "Maven" in secao, "o download do primeiro run não está avisado"
    assert "71,000" in secao, "o volume gerado pelos defaults não está dito"


def test_o_teto_de_versao_do_python_esta_declarado():
    """PySpark 4.0 suporta até 3.13 mas declara `>=3.9` sem teto, então `pip`
    instala em 3.14 calado. O teto mora aqui para a recusa acontecer na
    resolução de dependência, e não num erro distante da causa."""
    import tomllib

    raiz = Path(__file__).resolve().parents[1]
    cfg = tomllib.loads((raiz / "pyproject.toml").read_text(encoding="utf-8"))
    requer = cfg["project"]["requires-python"]

    assert "<3.14" in requer
    assert ">=3.10" in requer


def test_o_readme_diz_o_que_foi_e_o_que_nao_foi_validado():
    """O projeto afirma ser adotável e nunca rodou sobre dado real — nem do
    autor. Dizer isso é declaração de maturidade, não aviso de limitação: o
    avaliador certo é respeitado por saber, e afastado por descobrir depois."""
    raiz = Path(__file__).resolve().parents[1]
    readme = (raiz / "README.md").read_text(encoding="utf-8")

    inicio = readme.index("## What is verified, and what is not")
    assert inicio < readme.index("## Adopting it"), (
        "a declaração precisa vir antes de pedir que o adotante escreva código"
    )
    secao = readme[inicio : readme.index("## Adopting it")]

    assert "**Not verified:**" in secao, "só o que foi validado não é honestidade"
    assert "NDA" in secao, "a origem real não é publicável, e isso se diz"
    assert "contract_kit.py" in secao, "falta o mecanismo que o adotante usa"
    for ferramenta in ("Jira", "ServiceNow", "GLPI"):
        assert ferramenta in secao


def test_a_contagem_de_testes_nao_diverge_entre_o_badge_e_a_declaracao():
    """Dois números sobre a mesma coisa divergem em silêncio."""
    import re

    raiz = Path(__file__).resolve().parents[1]
    readme = (raiz / "README.md").read_text(encoding="utf-8")

    do_badge = re.search(r"pytest-(\d+)%20tests", readme)
    da_secao = re.search(r"\*\*(\d+) tests\*\* on every push", readme)
    assert do_badge and da_secao, "um dos dois números sumiu do README"
    assert do_badge.group(1) == da_secao.group(1)
