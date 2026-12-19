import subprocess,sys
from pathlib import Path
base=Path(__file__).resolve().parent
for name in ("test_pipeline.py","test_audit.py","test_reconciliation.py","test_backfill.py","test_cleaning.py"):
    subprocess.run([sys.executable,str(base/name)],check=True)
print("PASS: all five local acceptance suites (Spark/Delta cloud runtime not included).")
