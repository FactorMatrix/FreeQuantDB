#!/usr/bin/env python3
"""Inventory production Python and Java callback sites for the Java migration."""

import ast
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
CALLBACK = re.compile(r"\b(?:bridge|nativeBridge)\.invoke\s*\(")


def inventory(root=ROOT):
    python_root = root / "python/src/fqdb"
    java_root = root / "backend/src/main/java"
    modules = []
    for path in sorted(python_root.rglob("*.py")):
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        imports = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imports.update(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                imports.add("." * node.level + (node.module or ""))
        modules.append({
            "path": path.relative_to(root).as_posix(),
            "lines": len(source.splitlines()),
            "imports": sorted(imports),
            "definitions": sorted(node.name for node in tree.body
                                  if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))),
        })
    callbacks = []
    java_files = sorted(java_root.rglob("*.java"))
    for path in java_files:
        for line, text in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if CALLBACK.search(text):
                callbacks.append({"path": path.relative_to(root).as_posix(), "line": line, "code": text.strip()})
    return {"python_modules": modules, "java_production_files": len(java_files), "java_callback_sites": callbacks}


if __name__ == "__main__":
    print(json.dumps(inventory(), ensure_ascii=False, indent=2))
