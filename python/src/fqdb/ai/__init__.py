"""Packaged AI integrations (Agent Skill assets and MCP stdio server)."""

from pathlib import Path
import shutil

SKILL_FILE = Path(__file__).with_name("SKILL.md")
if not SKILL_FILE.is_file() and Path(__file__).resolve().parents[2].name == "src":
    SKILL_FILE = Path(__file__).resolve().parents[4] / "skills" / "fqdb" / "SKILL.md"


def read_skill():
    """Return the bundled FreeQuantDB Agent Skill markdown text."""
    return SKILL_FILE.read_text(encoding="utf-8")


def install_skill(directory, *, overwrite=False):
    """Copy SKILL.md into <directory>/fqdb/SKILL.md and return the installed path."""
    target = Path(directory).expanduser().resolve() / "fqdb" / "SKILL.md"
    if target.exists() and not overwrite:
        raise FileExistsError(f"Skill already exists at {target}; pass --overwrite to replace it")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(SKILL_FILE, target)
    return target
