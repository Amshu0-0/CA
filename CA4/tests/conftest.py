# Lets the tests import the programs of this repository (each lives in its own folder and is not a package).
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

for folder in ("scripts", "restapi", "processor", "producer"):
    sys.path.insert(0, str(ROOT / folder))
