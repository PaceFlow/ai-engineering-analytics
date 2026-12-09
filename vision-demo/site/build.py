"""Build the proposal page: embed the draft files into template.html (HTML-escaped)."""
import html
from pathlib import Path

here = Path(__file__).resolve().parent
drafts = here.parent / "drafts"
parts = {
    "{{AGENTS}}": drafts / "AGENTS-section.md",
    "{{YML}}": drafts / ".github" / "workflows" / "naming.yml",
    "{{PY}}": drafts / "scripts" / "check_naming.py",
    "{{HOOK}}": drafts / ".githooks" / "commit-msg",
}
page = (here / "template.html").read_text(encoding="utf-8")
for marker, path in parts.items():
    text = path.read_text(encoding="utf-8").rstrip("\n")
    if marker == "{{AGENTS}}":
        text = text.split("-->", 1)[1].lstrip("\n")  # drop the draft note
    page = page.replace(marker, html.escape(text, quote=False))
out = here / "dist"
out.mkdir(exist_ok=True)
(out / "index.html").write_text(page, encoding="utf-8")
print(out / "index.html")
