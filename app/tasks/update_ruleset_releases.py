"""Scheduled refresh of custom ruleset release manifests.

Periodically fetches the custom ruleset repository's release manifests and
merges newly published ruleset versions into the in-memory ruleset registry.
"""

from app.config import settings
from app.dependencies.scheduler import get_scheduler
from app.log import task_logger
from app.service.ruleset_releases import ruleset_release_service

logger = task_logger("RulesetReleases")

if settings.ruleset_release_refresh_seconds > 0:

    @get_scheduler().scheduled_job(
        "interval",
        id="update_ruleset_releases",
        seconds=settings.ruleset_release_refresh_seconds,
        max_instances=1,
    )
    async def update_ruleset_releases() -> None:
        """Refresh custom ruleset version metadata from published GitHub releases."""
        logger.info("Refreshing custom ruleset releases...")
        await ruleset_release_service.refresh()
