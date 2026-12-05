"""
Bootstrap script: installs requirements and runs pytest,
writing all output to setup_and_test.log in the same directory.
Run with: python setup_and_test.py
"""
import subprocess
import sys
import os

LOG = os.path.join(os.path.dirname(__file__), "setup_and_test.log")
PYTHON = sys.executable
BASE = os.path.dirname(__file__)
REQ = os.path.join(BASE, "requirements.txt")

def run(label, args, cwd=None):
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(f"\n{'='*60}\n{label}\n{'='*60}\n")
        f.flush()
        result = subprocess.run(
            args,
            cwd=cwd or BASE,
            stdout=f,
            stderr=subprocess.STDOUT,
            text=True,
        )
        f.write(f"\n--- exit code: {result.returncode} ---\n")
    return result.returncode

# Clear log
with open(LOG, "w", encoding="utf-8") as f:
    f.write("Sentinel backend setup log\n")

print("Installing requirements...")
rc = run("pip install", [PYTHON, "-m", "pip", "install", "-r", REQ])
print(f"pip exit code: {rc}")

print("Running pytest...")
rc = run("pytest", [PYTHON, "-m", "pytest", "tests/", "-v", "--tb=short"], cwd=BASE)
print(f"pytest exit code: {rc}")

print(f"\nFull log written to: {LOG}")
