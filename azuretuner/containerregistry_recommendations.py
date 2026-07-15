#!/usr/bin/env python3
"""Service wrapper: bridge azure-tuner 'containerregistry' engine(s) into finops_recommendations.py."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bridge import run_service

if __name__ == "__main__":
    sys.exit(run_service("containerregistry"))
