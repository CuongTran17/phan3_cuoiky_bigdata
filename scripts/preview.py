"""Local REST + SQLite preview for machines without Docker access."""
from collections import defaultdict, deque
from pathlib import Path
from statistics import fmean
import os
import sys
import threading

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))
os.environ["SQLITE_PATH"] = str(PROJECT_ROOT / "preview.db")
os.environ["LOCAL_PREVIEW"] = "1"
from producer import stream
from store import connect, save


def preview():
    db = connect()
    history = defaultdict(lambda: deque(maxlen=50))
    pending = 0

    def write(row):
        nonlocal pending
        if row["confirmed"]:
            prices = history[row["symbol"], row["bucket"]]
            prices.append(row["cl"])
            for count in (20, 50):
                row[f"sma{count}"] = fmean(list(prices)[-count:]) if len(prices) >= count else None
        save(db, row)
        pending += 1
        if pending >= 500:
            db.commit()
            pending = 0
    stream(write, db.commit)


if __name__ == "__main__":
    from streamlit.web import cli
    threading.Thread(target=preview, daemon=True).start()
    os.chdir(PROJECT_ROOT)
    sys.argv = ["streamlit", "run", str(PROJECT_ROOT / "src" / "dashboard.py"), "--server.address=127.0.0.1",
                "--server.port=8513", "--server.headless=true", "--browser.gatherUsageStats=false"]
    sys.exit(cli.main())
