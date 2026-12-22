"""Paths, names and settings. Every machine-specific value can be set from the environment (docs/configuration.md)."""
import os
import shutil

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NAMESPACE = "sba-bench"
DEPLOYMENT = {"A": "api-a", "B": "pu"}
DATABASE = {"A": "sba_a", "B": "sba_b"}
LOAD_JS = f"{ROOT}/bench/k6/load.js"


def env_int(name, default):
    return int(os.environ.get(name, default))


def env_ints(name, default):
    return [int(x) for x in os.environ.get(name, default).split(",")]


def tool(name, env_name, *fallbacks):
    """$env_name, else the tool on PATH, else the first fallback path that exists."""
    found = os.environ.get(env_name) or shutil.which(name) or next((p for p in fallbacks if os.path.exists(p)), None)
    return found or name


K6 = tool("k6", "K6_BIN", "/workspace/tools/k6/k6")

# A: total DB connections stay the same at every size. B: "on" = split-brain protection with a majority (3+ members).
A_POOL_TOTAL = env_int("A_POOL_TOTAL", 32)
QUORUM = os.environ.get("QUORUM", "on")
