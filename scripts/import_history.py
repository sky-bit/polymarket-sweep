import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "python"))
from data import import_history

if __name__ == "__main__":
    n = import_history.import_activity_files()
    print(f"inserted {n} rows (0 = already imported)")
