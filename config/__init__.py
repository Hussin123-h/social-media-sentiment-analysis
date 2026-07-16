"""
Configuration Package
=====================

Provides centralized configuration management for the entire project.

Usage:
    from config.config import get_settings
    settings = get_settings()
"""

from config.config import get_settings, get_project_root

__all__ = ["get_settings", "get_project_root"]
