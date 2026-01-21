"""Scheduled job component for flexible asset scheduling.

This component allows you to create schedules using asset key patterns
or explicit lists, making schedules maintainable and scalable.
"""

from typing import Sequence
import dagster as dg


class ScheduledJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Component for scheduling assets.

    Adds a Dagster schedule for a set of assets based on their keys.

    The asset_keys should be a list of asset key paths (e.g., ["raw/sales_ingested", "export/sales_output"]).
    """

    job_name: str
    cron_schedule: str
    asset_keys: Sequence[str]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build a scheduled job for the specified asset keys."""

        # Convert string paths to AssetKey objects
        keys = [dg.AssetKey(key.split("/")) for key in self.asset_keys]

        # Create asset selection from keys
        selection = dg.AssetSelection.assets(*keys)

        job = dg.define_asset_job(
            name=self.job_name,
            selection=selection,
        )

        schedule = dg.ScheduleDefinition(
            job=job,
            cron_schedule=self.cron_schedule,
        )

        return dg.Definitions(
            schedules=[schedule],
            jobs=[job],
        )
