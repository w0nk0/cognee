#!/usr/bin/env python3
"""
Script to delete pipeline run status for the ObsidiMax dataset
This fixes the "Dataset is already processed" issue and allows Cognify to start fresh
"""

import asyncio
from uuid import UUID
from sqlalchemy import select, delete
from cognee.infrastructure.databases.relational import get_relational_engine
from cognee.modules.pipelines.models.PipelineRun import PipelineRun, PipelineRunStatus


async def delete_pipeline_status():
    db_engine = get_relational_engine()

    async with db_engine.get_async_session() as session:
        # Get all pipeline runs for the dataset
        query = select(PipelineRun)

        runs = (await session.execute(query)).scalars().all()

        if runs:
            print(f"Found {len(runs)} pipeline run(s)")

            # Delete all pipeline runs
            stmt = delete(PipelineRun)
            await session.execute(stmt)

        await session.commit()
        print("Pipeline statuses deleted successfully")


if __name__ == "__main__":
    asyncio.run(delete_pipeline_status())
