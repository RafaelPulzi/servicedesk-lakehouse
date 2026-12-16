"""Testes da superfície de linha de comando (issue #27).

A 2.0.0 passa a superfície pública para inglês, e `--reconstruir-ciclo` era a
última flag em pt-BR. Renomeá-la quebraria quem já automatizou o comando, então
o nome antigo continua funcionando — e é isso que estes testes garantem.
"""
from __future__ import annotations

from servicedesk_pipeline.run_pipeline import ALL_STEPS, build_parser


def test_o_nome_novo_funciona():
    assert build_parser().parse_args(["--rebuild-cycle", "2026-01"]).rebuild_cycle == "2026-01"


def test_o_nome_antigo_continua_funcionando():
    """Quem automatizou `--reconstruir-ciclo` não pode ser quebrado em silêncio."""
    args = build_parser().parse_args(["--reconstruir-ciclo", "2026-01"])
    assert args.rebuild_cycle == "2026-01"


def test_os_dois_nomes_escrevem_no_mesmo_destino():
    parser = build_parser()
    novo = parser.parse_args(["--rebuild-cycle", "2026-01"])
    antigo = parser.parse_args(["--reconstruir-ciclo", "2026-01"])
    assert vars(novo) == vars(antigo)


def test_nenhuma_flag_publica_em_portugues_alem_do_alias():
    """A superfície pública é em inglês a partir da 2.0.0. O alias depreciado é
    a única exceção, e é exceção justamente por ser alias."""
    acoes = [
        opcao
        for acao in build_parser()._actions
        for opcao in acao.option_strings
        if opcao.startswith("--")
    ]
    assert set(acoes) == {
        "--help", "--steps", "--no-postgres", "--config",
        "--rebuild-cycle", "--reconstruir-ciclo",
    }


def test_as_etapas_estao_em_ingles():
    assert ALL_STEPS == ["source", "bronze", "silver", "quality", "gold", "postgres"]
