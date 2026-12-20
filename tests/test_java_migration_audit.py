"""The inventory must inspect nested production modules and report callback locations."""

import importlib.util
from pathlib import Path


def test_inventory_covers_nested_python_and_java_callback(tmp_path):
    script = Path(__file__).resolve().parents[1] / "scripts/audit_java_migration.py"
    spec = importlib.util.spec_from_file_location("java_migration_audit", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    python = tmp_path / "python/src/fqdb/backend/jobs.py"
    java = tmp_path / "backend/src/main/java/Test.java"
    python.parent.mkdir(parents=True)
    java.parent.mkdir(parents=True)
    python.write_text("from ..service import daemon\n\ndef run():\n    pass\n")
    java.write_text('class Test {\n  void go() { bridge.invoke("job.execute", args); }\n'
                    '  Map<String,Object> go(Map<String, Object> input) { return input; }\n'
                    '  private enum Step { SEND }\n}\n')
    report = module.inventory(tmp_path)
    assert report["python_modules"] == [{
        "path": "python/src/fqdb/backend/jobs.py", "lines": 4,
        "imports": ["..service"], "definitions": ["run"],
    }]
    assert report["java_production_files"] == 1
    assert report["java_callback_sites"][0]["line"] == 2
    assert report["java_map_sites"] == [{"path": "backend/src/main/java/Test.java", "line": 3, "occurrences": 2}]
    assert report["java_step_declarations"] == [{"path": "backend/src/main/java/Test.java", "line": 4}]
