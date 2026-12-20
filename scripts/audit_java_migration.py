#!/usr/bin/env python3
"""Inventory Python modules and Java source sites for migration review."""

import ast
import io
import json
import tokenize
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
CALLBACK = re.compile(r"\b(?:bridge|nativeBridge)\.invoke\s*\(")
DYNAMIC_MAP = re.compile(r"\bMap<String,\s*Object>")
STEP = re.compile(r"\benum\s+Step\b")


def python_lines(source, tree):
    """Physical lines containing tokens other than comments, whitespace or docstrings."""
    docstrings = {item.body[0].lineno for item in ast.walk(tree)
                  if isinstance(item, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
                  and ast.get_docstring(item, clean=False) is not None}
    lines = set()
    skip = {tokenize.COMMENT, tokenize.ENDMARKER, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT}
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in skip or token.type == tokenize.STRING and token.start[0] in docstrings:
            continue
        lines.update(range(token.start[0], token.end[0] + 1))
    return len(lines)


def java_lines(source):
    # Preserve string literals such as "https://..." while dropping Java comments.
    pattern = r'"(?:\\.|[^"\\\n])*"|/\*[\s\S]*?\*/|//[^\n]*'
    code = re.sub(pattern, lambda m: m.group() if m.group().startswith('"') else ' ', source)
    return sum(bool(line.strip()) for line in code.splitlines())


def counts(root, production, java):
    python = root / "pyproject.toml"
    pom = root / "backend/pom.xml"
    return {
        "python_files": len(production), "python_sloc": sum(m["sloc"] for m in production),
        "java_files": len(java), "java_sloc": sum(java_lines(p.read_text(encoding="utf-8")) for p in java),
        "python_dependencies": len(tomllib.loads(python.read_text(encoding="utf-8"))["project"]["dependencies"])
        if python.exists() else None,
        "java_dependencies": sum(d.findtext("{*}scope") != "test" for d in
                                 ET.parse(pom).findall("{*}dependencies/{*}dependency")) if pom.exists() else None,
    }


def inventory(root=ROOT):
    java_root = root / "backend/src/main/java"
    modules = []
    production = []
    support = []
    scripts = [root / "setup.py"] if (root / "setup.py").is_file() else []
    for directory in ("python/src", "libtorrent/fqdb_bt", "tests", "scripts", "examples"):
        scripts.extend(p for p in (root / directory).rglob("*.py")
                       if not set(p.relative_to(root).parts).intersection({"node_modules", "build", "_jvm"}))
    for path in sorted(scripts):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        imports = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imports.add("." * node.level + (node.module or ""))
        module = {
            "path": path.relative_to(root).as_posix(),
            "lines": len(source.splitlines()),
            "imports": sorted(imports),
            "definitions": sorted(node.name for node in tree.body
                                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))),
        }
        if module["path"].startswith("python/src/fqdb/"):
            modules.append(module)
        collection = production if module["path"].startswith(("python/src/", "libtorrent/fqdb_bt/")) else support
        collection.append(module | {"sloc": python_lines(source, tree)})
    callbacks, maps, steps = [], [], []
    java_files = sorted(java_root.rglob("*.java"))
    for path in java_files:
        relative = path.relative_to(root).as_posix()
        source = path.read_text(encoding="utf-8")
        # Lexical review locations, not a quota. Keep duplicate uses on the same line.
        for line, text in enumerate(source.splitlines(), 1):
            if occurrences := len(DYNAMIC_MAP.findall(text)):
                maps.append({"path": relative, "line": line, "occurrences": occurrences})
            if STEP.search(text):
                steps.append({"path": relative, "line": line})
            if CALLBACK.search(text):
                callbacks.append({"path": relative, "line": line, "code": text.strip()})
    return {"python_modules": modules, "java_production_files": len(java_files), "java_callback_sites": callbacks,
            "java_map_sites": maps, "java_step_declarations": steps,
            "python_production": production, "support_and_tests": support, "counts": counts(root, production, java_files)}


if __name__ == "__main__":
    print(json.dumps(inventory(), ensure_ascii=False, indent=2))
