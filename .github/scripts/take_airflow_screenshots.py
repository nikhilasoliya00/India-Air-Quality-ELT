"""Log in to the local Airflow UI and save screenshots into images/ (used by screenshots.yml)."""

import os
import re
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

BASE = "http://localhost:8080"
DAG_ID = "india_air_quality_elt"
OUT = Path("images")


def admin_password() -> str:
    pw_file = Path(os.environ["AIRFLOW_HOME"]) / "standalone_admin_password.txt"
    if pw_file.exists():
        return pw_file.read_text().strip()
    log = Path(os.environ["AIRFLOW_LOG"]).read_text()
    match = re.search(r"password:\s*(\S+)", log)
    if not match:
        raise SystemExit("could not find the Airflow admin password")
    return match.group(1)


def main() -> None:
    OUT.mkdir(exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch()
        context = browser.new_context(viewport={"width": 1500, "height": 820}, device_scale_factor=1.5)
        page = context.new_page()

        page.goto(f"{BASE}/login/")
        page.fill("input[name=username]", "admin")
        page.fill("input[name=password]", admin_password())
        page.click("input[type=submit], button[type=submit]")
        page.wait_for_load_state("networkidle")

        page.goto(f"{BASE}/home")
        page.wait_for_load_state("networkidle")
        time.sleep(4)
        page.screenshot(path=str(OUT / "airflow_dags_list.png"))

        page.goto(f"{BASE}/dags/{DAG_ID}/grid")
        page.wait_for_load_state("networkidle")
        time.sleep(5)
        page.screenshot(path=str(OUT / "airflow_grid_view.png"))

        page.goto(f"{BASE}/dags/{DAG_ID}/grid?tab=graph")
        page.wait_for_load_state("networkidle")
        time.sleep(6)
        page.screenshot(path=str(OUT / "airflow_graph_view.png"))

        browser.close()


if __name__ == "__main__":
    main()
