#!/usr/bin/env python3
"""
Script to reset pipeline run status for the ObsidiMax dataset
This fixes the "Dataset is already being processed" issue
"""

import asyncio
from uuid import UUID
from sqlalchemy import select, update
from cognee.infrastructure.databases.relational import get_relational_engine
from cognee.modules.pipelines.models.PipelineRun import PipelineRun, PipelineRunStatus


async def reset_pipeline_status():
    db_engine = get_relational_engine()

    async with db_engine.get_async_session() as session:
        # Get all pipeline runs with DATASET_PROCESSING_STARTED status
        query = select(PipelineRun).where(
            PipelineRun.status == PipelineRunStatus.DATASET_PROCESSING_STARTED
        )

        runs = (await session.execute(query)).scalars().all()

        if runs:
            print(
                f"Found {len(runs)} pipeline run(s) with DATASET_PROCESSING_STARTED status"
            )

            for run in runs:
                print(f"Resetting pipeline run {run.id} for dataset {run.dataset_id}")

                # Update status to COMPLETED (or you could set to ERRORED if you prefer)
                stmt = (
                    update(PipelineRun)
                    .where(PipelineRun.id == run.id)
                    .values(status=PipelineRunStatus.DATASET_PROCESSING_COMPLETED)
                )

                await session.execute(stmt)

        await session.commit()
        print("Pipeline statuses updated successfully")


if __name__ == "__main__":
    asyncio.run(reset_pipeline_status())
