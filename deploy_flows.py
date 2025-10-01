from pathlib import Path
import os
import sys 
from prefect import flow, task


file_dir = Path(__file__).resolve().parent
sys.path.append(str(file_dir.parent))

pipeline_dir = file_dir / "pipelines"
pipeline_work_pool_name = "prod-local-pool"
python_path = file_dir / ".venv" / "Scripts" / "python.exe"


job_variables = {
    "PREFECT_PYTHON_PATH": str(python_path)
}

from pipelines.pipeline_bidask import bidask_daily_update_flow 
from pipelines.pipeline_tickmatch import tickmatch_daily_update_flow 
from pipelines.pipeline_report import report_daily_update_flow
from pipelines.pipeline_index import index_daily_update_flow

def deploy_bidask_daily_update_flow():
    file_name = pipeline_dir / "pipeline_bidask.py"
    entry_point = f"{file_name}:bidask_daily_update_flow"
    source = bidask_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    cron = "0 12 * * MON-FRI"  # Every weekday at 12:00 UTC
    source.deploy(
        name="bidask_daily_update_flow",
        work_pool_name=pipeline_work_pool_name,
        cron=cron,
        tags=["bidask", "daily", "ideatrade"],
        job_variables=job_variables
    )

def deploy_tickmatch_daily_update_flow():
    file_name = pipeline_dir / "pipeline_tickmatch.py"
    entry_point = f"{file_name}:tickmatch_daily_update_flow"
    source = tickmatch_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    cron = "0 17 * * MON-FRI"  # Every weekday at 17:00 UTC
    source.deploy(
        name="tickmatch_daily_update_flow",
        work_pool_name=pipeline_work_pool_name,
        cron=cron,
        tags=["tickmatch", "daily", "ideatrade"],
        job_variables= job_variables
    )
    
def deploy_report_daily_update_flow():
    file_name = pipeline_dir / "pipeline_report.py"
    entry_point = f"{file_name}:report_daily_update_flow"
    source = report_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    cron = "30 1 * * MON-FRI"  # Every weekday at 01:30 UTC
    source.deploy(
        name="report_daily_update_flow",
        work_pool_name=pipeline_work_pool_name,
        cron=cron,
        tags=["report", "daily", "ideatrade"],
        job_variables=job_variables
    )
    
def deploy_index_daily_update_flow():
    file_name = pipeline_dir / "pipeline_index.py"
    entry_point = f"{file_name}:index_daily_update_flow"
    source = index_daily_update_flow.from_source(
        source = str(Path(__file__).parent),
        entrypoint = entry_point
    )
    cron = "30 1 * * MON-FRI"  # Every weekday at 01:30 UTC
    source.deploy(
        name="index_daily_update_flow",
        work_pool_name=pipeline_work_pool_name,
        cron=cron,
        tags=["index", "daily", "ideatrade"],
        job_variables=job_variables
    )

def deploy_all_flows():
    deploy_bidask_daily_update_flow()
    deploy_tickmatch_daily_update_flow()
    deploy_report_daily_update_flow()
    deploy_index_daily_update_flow()
    
if __name__ == "__main__":
    deploy_all_flows()