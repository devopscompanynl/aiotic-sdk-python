"""Mock AIOTIC tenant for local development and CI.

    python -m aiotic.mock            # or: aiotic mock
    → http://localhost:8080, keys: mock-integration-key (all endpoints), mock-sync-key (master data)

Implements the public endpoints with realistic behaviour: uploads move QUEUED → PROCESSING →
PROCESSED/ATTENTION after a few seconds (ATTENTION, with a review note per line, when a line's article is not in
/product; a file name with ``attention`` adds such a line),
``/erp/send`` really POSTs to the configured ERP URL with the documented contract and answers with the documented
codes, and the master-data endpoints enforce the same keys and reference checks as the real API.
"""

from .app import create_mock_app

__all__ = ["create_mock_app"]
