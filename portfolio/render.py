"""Create the only file approved for the public site."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE.parent / "work" / "portfolio"


def render():
    report = json.loads((OUT / "latest.json").read_text(encoding="utf-8"))
    history = OUT / "history" / "runs.json"
    history.parent.mkdir(exist_ok=True)
    runs = json.loads(history.read_text()) if history.exists() else []
    summary = {k: report[k] for k in ("at", "events", "duration")}
    success = report["counts"][0] - report["issues"].get("Failed", 0)
    summary["rate"] = f"{100 * report['issues'].get('Matched', 0) / success:.1f}%" if success else None
    summary["p95"] = report["p95"]
    report["history"] = [summary] + [r for r in runs if r["at"] != report["at"]][:6]
    history.write_text(json.dumps(report["history"]))
    site = OUT / "site"
    site.mkdir(exist_ok=True)
    template = (HERE / "index.html").read_text(encoding="utf-8")
    template = template.replace("__STYLE__", (HERE / "dashboard.css").read_text(encoding="utf-8"))
    template = template.replace("__SCRIPT__", (HERE / "dashboard.js").read_text(encoding="utf-8") + "\n" + (HERE / "analytics.js").read_text(encoding="utf-8"))
    data = json.dumps(report, separators=(",", ":")).replace("<", "\\u003c")
    (site / "index.html").write_text(template.replace("__REPORT__", data), encoding="utf-8")


if __name__ == "__main__":
    render()
