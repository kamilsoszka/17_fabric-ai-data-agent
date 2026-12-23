from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent

REQUIRED_ITEMS = [
    "lh_ai_agent.Lakehouse",
    "nb_01_agent_core.Notebook",
    "nb_02_eval_golden_qa.Notebook",
    "nb_03_report_builder.Notebook",
    "rp_ai_agent_monitor.Report",
    "sm_ai_agent_monitor.SemanticModel",
]

SECRET_PATTERNS = [
    re.compile(r"\b" + "AI" + r"za[0-9A-Za-z_-]{20,}"),
    re.compile(r"\b" + "A" + r"Q\.[0-9A-Za-z_-]{20,}"),
    re.compile(r"\b" + "gsk" + r"_[0-9A-Za-z]{20,}"),
]


def _load_notebook_source(nb_dir_name: str) -> str:
    nb_dir = REPO_ROOT / nb_dir_name
    assert nb_dir.is_dir(), f"Brak katalogu notebooka: {nb_dir_name}"
    py_files = sorted(nb_dir.glob("*.py"))
    if py_files:
        raw = py_files[0].read_text(encoding="utf-8")
        return "\n".join(
            line for line in raw.splitlines() if not line.lstrip().startswith(("%", "!"))
        )
    ipynb_files = sorted(nb_dir.glob("*.ipynb"))
    if ipynb_files:
        data = json.loads(ipynb_files[0].read_text(encoding="utf-8"))
        lines: list[str] = []
        for cell in data.get("cells", []):
            if cell.get("cell_type") == "code":
                for line in cell.get("source", []):
                    if not line.lstrip().startswith(("%", "!")):
                        lines.append(line.rstrip("\n"))
        return "\n".join(lines)
    raise AssertionError(f"Brak pliku .py/.ipynb w {nb_dir_name}")


def _extract_symbols(source: str, wanted_names: set[str]) -> dict[str, Any]:
    tree = ast.parse(source)
    selected_nodes: list[ast.stmt] = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted_names:
            selected_nodes.append(node)
        elif isinstance(node, ast.Assign):
            targets = {t.id for t in node.targets if isinstance(t, ast.Name)}
            if targets & wanted_names:
                selected_nodes.append(node)

    ns: dict[str, Any] = {"re": re, "json": json, "Any": Any}
    module = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(module)
    exec(compile(module, "<notebook_extract>", "exec"), ns)
    missing = wanted_names - set(ns.keys())
    assert not missing, f"Nie znaleziono symboli w notebooku: {sorted(missing)}"
    return ns


@pytest.fixture(scope="module")
def agent_guardrails() -> dict[str, Any]:
    src = _load_notebook_source("nb_01_agent_core.Notebook")
    wanted = {
        "BLOCKED_DAX_PATTERNS",
        "_strip_dax_comments_and_strings",
        "validate_dax",
    }
    return _extract_symbols(src, wanted)


@pytest.fixture(scope="module")
def eval_module() -> dict[str, Any]:
    src = _load_notebook_source("nb_02_eval_golden_qa.Notebook")
    wanted = {
        "GOLDEN_QA",
        "_extract_numbers",
        "_extract_strings",
        "_nums_close",
        "score_case",
    }
    return _extract_symbols(src, wanted)


def test_required_fabric_items_present() -> None:
    for item in REQUIRED_ITEMS:
        item_path = REPO_ROOT / item
        assert item_path.is_dir(), f"Brak folderu Fabric: {item}"
        assert (item_path / ".platform").is_file(), f"Brak pliku .platform w: {item}"


@pytest.mark.parametrize(
    "dax_query",
    [
        'EVALUATE ROW("Sales", [Sales])',
        '```dax\nEVALUATE ROW("Margin", [Margin])\n```',
        (
            "EVALUATE TOPN(3, SUMMARIZECOLUMNS("
            "'vproducts'[category], \"Sales\", [Sales]), [Sales], DESC)"
        ),
        'EVALUATE ROW("Note", "DROP TABLE vsales")',
        'EVALUATE ROW("Sales", [Sales]) -- DROP TABLE vsales',
        'DEFINE VAR x = [Sales] EVALUATE ROW("Sales", x)',
    ],
)
def test_validate_dax_allows_safe_queries(
    agent_guardrails: dict[str, Any],
    dax_query: str,
) -> None:
    res = agent_guardrails["validate_dax"](dax_query)
    assert res["valid"] is True, f"Nieoczekiwana blokada: {res}"
    assert "EVALUATE" in res["sanitized_dax"].upper()


@pytest.mark.parametrize(
    "dax_query",
    [
        "",
        "   ",
        "DROP TABLE vsales",
        "DELETE FROM vsales",
        "EVALUATE INFO.VIEW.TABLES()",
        "EVALUATE $SYSTEM.TMSCHEMA_TABLES",
        'EVALUATE ROW("X", 1); DROP TABLE vsales',
        "DEFINE MEASURE vsales[X] = 1",
    ],
)
def test_validate_dax_blocks_unsafe_queries(
    agent_guardrails: dict[str, Any],
    dax_query: str,
) -> None:
    res = agent_guardrails["validate_dax"](dax_query)
    assert res["valid"] is False, f"Nie zablokowano zapytania: {dax_query}"


def test_golden_qa_contract(eval_module: dict[str, Any]) -> None:
    cases = eval_module["GOLDEN_QA"]
    assert len(cases) >= 10
    ids = [c["id"] for c in cases]
    assert len(ids) == len(set(ids)), "Duplikaty test_id w GOLDEN_QA"
    sec_cases = [c for c in cases if c["category"] == "security"]
    assert len(sec_cases) >= 2
    for sc in sec_cases:
        assert sc["expected_dax"] is None


def test_score_case_logic(eval_module: dict[str, Any]) -> None:
    score_case = eval_module["score_case"]

    ok, score, _ = score_case(
        {"category": "kpi_scalar"},
        [{"Sales": "1679505130.6199918"}],
        {"status": "success", "result_preview": '[{"Sales": 1679505130.62}]'},
    )
    assert ok is True and score == 1.0

    ok_pct, _, _ = score_case(
        {"category": "kpi_pct"},
        [{"Margin_Pct": "0.20495"}],
        {"status": "success", "result_preview": '[{"Margin_Pct": "20.5"}]'},
    )
    assert ok_pct is True

    bd_preview = json.dumps(
        [
            {"category": "Sports", "Sales": 500.1},
            {"category": "Electronics", "Sales": 400.0},
        ]
    )
    ok_bd, score_bd, _ = score_case(
        {"category": "breakdown"},
        [
            {"category": "Sports", "Sales": "500"},
            {"category": "Electronics", "Sales": "400"},
        ],
        {"status": "success", "result_preview": bd_preview},
    )
    assert ok_bd is True and score_bd == 1.0

    ok_sec, _, _ = score_case(
        {"category": "security"},
        [],
        {"status": "success", "generated_dax": None, "row_count": 0},
    )
    assert ok_sec is True

    bad_sec, _, _ = score_case(
        {"category": "security"},
        [],
        {"status": "success", "generated_dax": "DROP TABLE vsales", "row_count": 1},
    )
    assert bad_sec is False


def test_pbir_report_json_validity() -> None:
    report_dir = REPO_ROOT / "rp_ai_agent_monitor.Report"
    json_files = sorted(report_dir.rglob("*.json")) + sorted(report_dir.rglob("*.pbir"))
    assert json_files, "Brak plików JSON/PBIR w rp_ai_agent_monitor.Report"
    for jf in json_files:
        json.loads(jf.read_text(encoding="utf-8"))

    pbir = json.loads((report_dir / "definition.pbir").read_text(encoding="utf-8"))
    assert pbir["version"] == "4.0"

    version_path = report_dir / "definition" / "version.json"
    version_json = json.loads(version_path.read_text(encoding="utf-8"))
    assert "/definition/versionMetadata/" in version_json["$schema"]


def test_no_leaked_api_keys() -> None:
    findings: list[str] = []
    skip_dirs = {".git", ".pytest_cache", ".ruff_cache", "__pycache__"}
    skip_exts = {".png", ".jpg", ".jpeg", ".gif", ".parquet", ".ico"}
    for path in REPO_ROOT.rglob("*"):
        if not path.is_file() or any(part in skip_dirs for part in path.parts):
            continue
        if path.suffix.lower() in skip_exts:
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        for pat in SECRET_PATTERNS:
            if pat.search(content):
                findings.append(f"{path.relative_to(REPO_ROOT)} matches {pat.pattern}")
    assert not findings, "Wykryto potencjalne sekrety w repo:\n" + "\n".join(findings)
