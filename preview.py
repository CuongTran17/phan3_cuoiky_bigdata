"""Local REST + SQLite preview for machines without Docker access."""
from collections import defaultdict, deque
from statistics import fmean
import os
import sys
import threading

os.environ["SQLITE_PATH"] = "preview.db"
os.environ["LOCAL_PREVIEW"] = "1"
from producer import stream
from store import connect, save


def preview():
    db = connect()
    history = defaultdict(lambda: deque(maxlen=50))
    pending = 0

    def write(row):
        nonlocal pending
        if row["bucket"]:
            prices = history[row["symbol"], row["bucket"]]
            prices.append(row["cl"])
            for count in (20, 50):
                row[f"sma{count}"] = fmean(list(prices)[-count:]) if len(prices) >= count else None
        save(db, row)
        pending += 1
        if pending >= 500 or not row["bucket"]:
            db.commit()
            pending = 0
    stream(write, db.commit)


if __name__ == "__main__":
    from streamlit.web import cli
    threading.Thread(target=preview, daemon=True).start()
    sys.argv = ["streamlit", "run", "dashboard.py", "--server.address=127.0.0.1",
                "--server.port=8512", "--server.headless=true", "--browser.gatherUsageStats=false"]
    sys.exit(cli.main())
