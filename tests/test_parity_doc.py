"""docs/parity.md against this repository.

The doc cites this repository's tests and code as evidence. These tests fail when a cited test,
file or symbol no longer exists, when a reference to this repository's code carries a line number,
which goes stale with every change, or when a row's status is not one of the four the doc defines.
They also fail when a difference that tests/parity/expected.py says the doc records is not the
TypeScript column of a DIVERGENCE row. References into Rivet's TypeScript, napi and core sources point at release 3.1.4 and are not
checked here.
"""

from __future__ import annotations

import ast
import re
import runpy
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOC = (ROOT / "docs" / "parity.md").read_text(encoding="utf-8")
STATUSES = {"PARITY", "DIVERGENCE", "EXCLUDED", "NOT DONE"}
LOCAL = r"(?:python|src|tests|examples|\.github)/[\w./-]*"

TESTS = sorted(set(re.findall(rf"`({LOCAL}\.py)::(\w+)`", DOC)))
PATHS = sorted(set(re.findall(rf"`({LOCAL})(?:::\w+|:\d+)?`", DOC)))
LINE_REFS = sorted(set(re.findall(rf"`({LOCAL}:\d+)`", DOC)))
SYMBOLS = sorted(set(re.findall(rf"`({LOCAL}\.\w+)` `([\w.-]+)`", DOC)))


def rows() -> list[list[str]]:
    found = []
    for line in DOC.splitlines():
        if line.startswith("| ") and not line.startswith("| ---"):
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            if len(cells) == 5 and cells[0] != "TypeScript":
                found.append(cells)
    return found


def python_names(path: Path) -> set[str]:
    names: set[str] = set()

    def visit(node: ast.AST, prefix: str, cls: str | None, in_function: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                names.add(prefix + child.name)
                visit(child, f"{prefix}{child.name}.", prefix + child.name, False)
                continue
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if not in_function:
                    names.add(prefix + child.name)
                visit(child, f"{prefix}{child.name}.", cls, True)
                continue
            targets: list[ast.expr] = []
            if isinstance(child, ast.Assign):
                targets = child.targets
            elif isinstance(child, ast.AnnAssign):
                targets = [child.target]
            for target in targets:
                if isinstance(target, ast.Name) and not in_function:
                    names.add(prefix + target.id)
                elif (
                    cls is not None
                    and isinstance(target, ast.Attribute)
                    and isinstance(target.value, ast.Name)
                    and target.value.id == "self"
                ):
                    names.add(f"{cls}.{target.attr}")
            visit(child, prefix, cls, in_function)

    visit(ast.parse(path.read_text(encoding="utf-8")), "", None, False)
    return names


def test_the_doc_has_rows_and_cites_this_repository():
    assert len(rows()) > 200
    assert TESTS and PATHS and SYMBOLS


@pytest.mark.parametrize("cells", rows(), ids=lambda cells: cells[0][:60])
def test_each_row_has_one_of_the_four_statuses(cells):
    assert cells[2] in STATUSES


@pytest.mark.parametrize("cells", rows(), ids=lambda cells: cells[0][:60])
def test_a_row_that_is_not_parity_gives_its_reason(cells):
    assert cells[2] == "PARITY" or cells[3]


@pytest.mark.parametrize(("path", "name"), TESTS, ids=lambda part: part)
def test_each_cited_test_exists(path, name):
    assert name in python_names(ROOT / path), f"{path} has no test {name}"


@pytest.mark.parametrize("path", PATHS)
def test_each_cited_path_exists(path):
    assert (ROOT / path).exists()


def test_no_reference_to_this_repository_has_a_line_number():
    assert LINE_REFS == []


@pytest.mark.parametrize(("path", "symbol"), SYMBOLS, ids=lambda part: part)
def test_each_cited_symbol_exists_in_its_file(path, symbol):
    file = ROOT / path
    if file.suffix == ".py":
        assert symbol in python_names(file), f"{path} defines no {symbol}"
    else:
        last = symbol.rsplit(".", 1)[-1]
        assert re.search(rf"\b{re.escape(last)}\b", file.read_text(encoding="utf-8"))


def expected_rows() -> list[str]:
    documented = runpy.run_path(str(ROOT / "tests/parity/expected.py"))["DOCUMENTED"]
    return sorted({row.typescript for paths in documented.values() for row in paths.values()})


@pytest.mark.parametrize("typescript", expected_rows())
def test_each_documented_difference_of_the_differential_tests_is_a_divergence_row(typescript):
    assert [cells for cells in rows() if cells[:1] == [typescript] and cells[2] == "DIVERGENCE"]
