"""Opções de adaptador: um lugar só, validadas pelo dono, antes do Spark (#44).

Até a 1.x havia dois mecanismos — `source.options`, que o ADR 0004 descreve, e
uma seção `ingestion` no topo do YAML com as opções do adaptador de referência,
herança de quando ele era o pipeline. A 2.0.0 deixa só o primeiro.

Nenhum teste daqui sobe Spark, de propósito: o que se afirma é que o erro
aparece **antes** disso.
"""
from __future__ import annotations

import copy

import pytest

from servicedesk_pipeline.adapters import AdapterError, resolve_adapter
from servicedesk_pipeline.adapters.base import CAPABILITY_INCREMENTAL, SourceAdapter
from servicedesk_pipeline.adapters.reference import OPTION_DEFAULTS, ReferenceAdapter
from servicedesk_pipeline.config import Settings, load_settings
from servicedesk_pipeline.settings_schema import ConfigurationError, validate_settings

CONFIG_ENV_VARS = ("CYCLES", "STORAGE_BACKEND", "TABLE_FORMAT", "TICKETS_PER_RUN")


class AdaptadorEspiao(SourceAdapter):
    """Adaptador "de terceiro": existe para provar que o núcleo pergunta.

    Mora no topo do módulo e não dentro do teste porque o núcleo o resolve pelo
    caminho pontilhado `modulo:Classe` — o mesmo caminho que o adaptador de um
    adotante percorre. Uma classe local não seria importável, e o teste estaria
    provando outra coisa.
    """

    capability = CAPABILITY_INCREMENTAL
    perguntas: list[dict] = []

    def validate_options(self, settings) -> None:
        self.perguntas.append(dict(settings.source_options))

    def fetch_exports(self, spark, settings):  # pragma: no cover - não roda
        raise NotImplementedError


class AdaptadorExigente(SourceAdapter):
    """Recusa as opções com a mensagem DELE, que o núcleo repassa intacta."""

    capability = CAPABILITY_INCREMENTAL

    def validate_options(self, settings) -> None:
        raise AdapterError("o adotante escreveu esta mensagem")

    def fetch_exports(self, spark, settings):  # pragma: no cover - não roda
        raise NotImplementedError


@pytest.fixture(autouse=True)
def _sem_overrides_de_ambiente(monkeypatch):
    for var in CONFIG_ENV_VARS:
        monkeypatch.delenv(var, raising=False)


@pytest.fixture()
def raw():
    return copy.deepcopy(load_settings().raw)


def _validar(raw: dict) -> None:
    validate_settings(Settings(raw=raw))


# --------------------------------------------------------------------------
# A seção `ingestion` saiu, e quem a tiver recebe o caminho de migração
# --------------------------------------------------------------------------

def test_a_configuracao_do_projeto_nao_tem_mais_secao_ingestion():
    assert "ingestion" not in load_settings().raw


def test_secao_ingestion_antiga_explica_para_onde_as_opcoes_foram(raw):
    """Quem atravessa a mudança de versão maior merece o caminho, não um
    'seção desconhecida' que o manda procurar um erro de digitação."""
    raw["ingestion"] = {"raw_format": "json", "tickets_per_run": 20000, "cycles": 6}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)

    assert "source.options" in msg
    # As três chaves aparecem nomeadas: quem está migrando precisa saber o que
    # mover, não só que algo mudou.
    for chave in ("raw_format", "tickets_per_run", "cycles"):
        assert chave in msg, chave
    # E por que mudou, não só que mudou.
    assert "ADR 0004" in msg
    # Os overrides de ambiente não foram embora junto.
    assert "TICKETS_PER_RUN" in msg
    # A mensagem genérica de digitação não aparece: ela mandaria procurar errado.
    assert "seção desconhecida" not in msg


def test_ingestion_antiga_nao_e_tratada_como_erro_de_digitacao(raw):
    raw["ingestion"] = {"cycles": 6}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "saiu na 2.0.0" in str(err.value)


# --------------------------------------------------------------------------
# O adaptador de referência é dono das opções dele
# --------------------------------------------------------------------------

def test_opcoes_do_adaptador_de_referencia_vivem_em_source_options(raw):
    raw["source"]["options"] = {"raw_format": "csv", "tickets_per_run": 7, "cycles": 2}
    opts = ReferenceAdapter().options(Settings(raw=raw))
    assert opts == {"raw_format": "csv", "tickets_per_run": 7, "cycles": 2}


def test_opcoes_omitidas_caem_nos_defaults(raw):
    raw["source"]["options"] = {}
    assert ReferenceAdapter().options(Settings(raw=raw)) == OPTION_DEFAULTS


def test_opcao_desconhecida_do_referencia_e_recusada_nomeando_as_aceitas(raw):
    raw["source"]["options"] = {"raw_formatt": "json"}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "raw_formatt" in msg
    assert "raw_format" in msg


def test_raw_format_invalido_lista_os_formatos_aceitos(raw):
    raw["source"]["options"]["raw_format"] = "parquet"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    msg = str(err.value)
    assert "source.options.raw_format" in msg
    assert "json" in msg and "csv" in msg


@pytest.mark.parametrize("valor", [0, -3])
def test_contagem_nao_positiva_e_recusada(raw, valor):
    raw["source"]["options"]["tickets_per_run"] = valor
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.options.tickets_per_run" in str(err.value)


def test_contagem_nao_inteira_nomeia_a_chave(raw):
    raw["source"]["options"]["cycles"] = "seis"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.options.cycles" in str(err.value)


# --------------------------------------------------------------------------
# Os overrides de ambiente da 1.x seguem funcionando (o CI usa o primeiro)
# --------------------------------------------------------------------------

def test_tickets_per_run_do_ambiente_sobrepoe_a_opcao(raw, monkeypatch):
    raw["source"]["options"]["tickets_per_run"] = 20000
    monkeypatch.setenv("TICKETS_PER_RUN", "2000")
    assert ReferenceAdapter().options(Settings(raw=raw))["tickets_per_run"] == 2000


def test_cycles_do_ambiente_sobrepoe_a_opcao(raw, monkeypatch):
    raw["source"]["options"]["cycles"] = 6
    monkeypatch.setenv("CYCLES", "2")
    assert ReferenceAdapter().options(Settings(raw=raw))["cycles"] == 2


def test_override_de_ambiente_invalido_falha_antes_do_spark(raw, monkeypatch):
    """A validação roda sobre os valores EFETIVOS: um override errado do
    agendador é exatamente o erro que ninguém vê no YAML."""
    monkeypatch.setenv("TICKETS_PER_RUN", "muitos")
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.options.tickets_per_run" in str(err.value)


# --------------------------------------------------------------------------
# O gancho do protocolo: a validação acontece sem passar por `prepare`
# --------------------------------------------------------------------------

def test_opcao_obrigatoria_do_csv_falha_na_validacao_e_nao_so_no_prepare(raw):
    """Esta é a regressão que motivou o gancho.

    `prepare` só roda se a etapa `source` estiver nas `--steps`. Quem rodasse
    `--steps bronze silver` com `directory` ausente descobriria o problema
    depois de a SparkSession subir — e a promessa do projeto é o contrário.
    """
    raw["source"]["adapter"] = "csv_files"
    raw["source"]["options"] = {}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.options.directory" in str(err.value)


def test_opcao_desconhecida_do_csv_tambem_falha_na_validacao(raw):
    raw["source"]["adapter"] = "csv_files"
    raw["source"]["options"] = {"directory": ".", "delimiterr": ";"}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "delimiterr" in str(err.value)


def test_validate_options_e_no_op_por_padrao(raw):
    """Um adaptador sem opções não precisa implementar nada: o núcleo pergunta,
    e a resposta padrão é 'não tenho o que validar'."""

    class SemOpcoes(SourceAdapter):
        capability = CAPABILITY_INCREMENTAL

        def fetch_exports(self, spark, settings):  # pragma: no cover - não roda
            raise NotImplementedError

    SemOpcoes().validate_options(Settings(raw=raw))  # não levanta


def test_o_nucleo_nao_le_as_opcoes_ele_pergunta_ao_adaptador(raw):
    """A validação do núcleo chama `validate_options` do adaptador resolvido.

    É o que permite ao núcleo não conhecer adaptador nenhum — inclusive os que
    ainda não foram escritos. O adaptador aqui é de terceiro, resolvido pelo
    caminho pontilhado, exatamente como o de um adotante seria.
    """
    AdaptadorEspiao.perguntas.clear()
    raw["source"]["adapter"] = f"{__name__}:AdaptadorEspiao"
    raw["source"]["options"] = {"qualquer": "coisa"}

    _validar(raw)  # não levanta: o espião aceita tudo

    assert AdaptadorEspiao.perguntas == [{"qualquer": "coisa"}]


def test_adaptador_de_terceiro_que_recusa_a_opcao_para_a_validacao(raw):
    raw["source"]["adapter"] = f"{__name__}:AdaptadorExigente"
    raw["source"]["options"] = {}
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "o adotante escreveu esta mensagem" in str(err.value)


# --------------------------------------------------------------------------
# O núcleo deixou de conhecer as opções
# --------------------------------------------------------------------------

@pytest.mark.parametrize("atributo", ["raw_format", "tickets_per_run", "cycles"])
def test_settings_nao_expoe_mais_opcao_de_adaptador(atributo):
    """Se voltar a existir, voltou a haver um segundo lugar para a mesma coisa."""
    assert not hasattr(Settings(raw={}), atributo)


def test_adaptador_resolvido_e_o_de_referencia_na_configuracao_do_projeto():
    assert isinstance(resolve_adapter(load_settings()), ReferenceAdapter)


def test_erro_de_opcao_e_um_adapter_error(raw):
    """O núcleo captura `AdapterError` — um adaptador que levantasse outra
    coisa derrubaria a validação com stack trace em vez de mensagem."""
    raw["source"]["options"] = {"nada_a_ver": 1}
    with pytest.raises(AdapterError):
        ReferenceAdapter().validate_options(Settings(raw=raw))


def test_options_que_nao_e_mapa_e_apontado_pela_chave(raw):
    """`options: um-texto` no YAML não pode escapar como ValueError cru: a
    validação existe para nomear a chave."""
    raw["source"]["options"] = "./data/exports"
    with pytest.raises(ConfigurationError) as err:
        _validar(raw)
    assert "source.options" in str(err.value)
