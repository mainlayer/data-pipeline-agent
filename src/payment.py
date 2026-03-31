"""
Mainlayer per-run payment verification for the Data Pipeline Agent.
Each pipeline execution is gated behind a payment check.
"""
from __future__ import annotations

import logging
import os
from typing import Optional

from mainlayer import MainlayerClient

logger = logging.getLogger(__name__)

_client: Optional[MainlayerClient] = None


def get_client() -> MainlayerClient:
    """Return a singleton MainlayerClient."""
    global _client
    if _client is None:
        api_key = os.environ.get("MAINLAYER_API_KEY")
        if not api_key:
            raise RuntimeError(
                "MAINLAYER_API_KEY is not set. Get your key at https://mainlayer.fr"
            )
        _client = MainlayerClient(api_key=api_key)
    return _client


async def verify_payment(resource_id: str, payment_token: str) -> bool:
    """
    Verify the user has a valid payment for a single pipeline run.

    Args:
        resource_id:   Mainlayer resource ID representing one pipeline execution.
        payment_token: The user's Mainlayer payment token.

    Returns:
        True if the payment is valid and the run is authorized.
    """
    if not resource_id or not payment_token:
        logger.warning("verify_payment called with empty resource_id or payment_token")
        return False

    try:
        client = get_client()
        result = await client.resources.verify_access(resource_id, payment_token)
        authorized: bool = result.authorized
        logger.info(
            f"Payment check resource={resource_id} authorized={authorized}"
        )
        return authorized
    except Exception as exc:
        logger.error(f"Mainlayer payment verification failed: {exc}")
        return False


class PaymentError(Exception):
    """Raised when a pipeline run is attempted without valid payment."""

    def __init__(self, resource_id: str):
        super().__init__(
            f"Payment required for resource '{resource_id}'. "
            "Visit https://mainlayer.fr to purchase a run."
        )
        self.resource_id = resource_id
