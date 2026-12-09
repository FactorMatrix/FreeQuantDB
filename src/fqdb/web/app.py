"""Public factory for constructing the FreeQuantDB HTTP application."""

from ..backend.controllers.app import create_app

__all__ = ["create_app"]
