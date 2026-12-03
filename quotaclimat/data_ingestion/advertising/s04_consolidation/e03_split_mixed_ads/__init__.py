from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[5]

# For the manual runs: the speech-to-text endpoint (ASR_*) of the classification, before any module of the
# package reads os.environ. A variable already set (shell, Scaleway job) wins over the file.
load_dotenv(ROOT / ".advertising.env")
