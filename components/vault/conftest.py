"""Pytest configuration for vault tests."""
import sys
from pathlib import Path

# Add vault root to sys.path so tests can import vault modules
sys.path.insert(0, str(Path(__file__).resolve().parent))
