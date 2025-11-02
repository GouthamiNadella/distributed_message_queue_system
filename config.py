import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
STORAGE_PATH = os.path.join(BASE_DIR, "storage")
NODES = ["localhost:5000", "localhost:5001"]  # Node addresses
REPLICATION_FACTOR = 2  # Number of copies per message