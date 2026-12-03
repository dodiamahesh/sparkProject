"""
dmj-dwh: ONE Airflow DAG per pipeline, generated from dmj_dwh_pipelines.yaml (same folder).

Every DAG has one task that runs the shared jar in batch mode:

    java -jar dmj-dwh-1.0.0.jar --spring.profiles.active=prod --run-pipeline=<pipeline>

Start of a DAG:
    schedule    -> on a cron (own value, or defaults.schedule, e.g. every 4 hours)
    depends_on  -> after ALL listed pipelines succeeded since this DAG's last run (Airflow assets / datasets)

Works with Airflow 2.4+ (Dataset) and Airflow 3 (Asset).
"""
from __future__ import annotations

import os
import re
from datetime import timedelta

import pendulum
import yaml

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG, Asset
except ImportError:  # Airflow 2.4+
    from airflow import DAG
    from airflow.datasets import Dataset as Asset
    from airflow.operators.bash import BashOperator

CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dmj_dwh_pipelines.yaml")

# same rule as the application (MetaPipelineRepository): the name is also the DAG id
VALID_NAME = re.compile(r"^[A-Za-z0-9._-]{1,30}$")
MANUAL = "manual"   # schedule: manual = only started by hand or by the API


def dag_id_of(pipeline: str) -> str:
    """DAG id = pipeline name (the application stores the same value in meta.meta_pipeline.airflow_dag_id)."""
    return pipeline


def asset_of(pipeline: str) -> Asset:
    """Published only when the pipeline's run succeeded; dependent DAGs are scheduled on it."""
    return Asset(f"dmjdwh://pipeline/{pipeline}")


def setting(settings: dict, defaults: dict, key: str, fallback=None):
    """The pipeline's own value, else the default, else the fallback."""
    if key in settings:
        return settings[key]
    return defaults.get(key, fallback)


# ---------------------------------------------------------------- validation

def enabled_pipelines(pipelines: dict) -> dict:
    return {name: (settings or {}) for name, settings in pipelines.items()
            if (settings or {}).get("enabled", True)}


def check_config(pipelines: dict, enabled: dict) -> None:
    """Fails the DAG file parse with a clear message, instead of DAGs that silently never start."""
    for name, settings in enabled.items():
        if not VALID_NAME.match(name):
            raise ValueError(f"{name}: pipeline name must be 1-30 characters of A-Z a-z 0-9 . _ -")
        upstream = settings.get("depends_on") or []
        unknown = [u for u in upstream if u not in pipelines]
        if unknown:
            raise ValueError(f"{name}: depends_on unknown pipeline(s) {unknown}")
        disabled = [u for u in upstream if u not in enabled]
        if disabled:
            raise ValueError(f"{name}: depends_on disabled pipeline(s) {disabled}; it would never start")
        if name in upstream:
            raise ValueError(f"{name}: a pipeline cannot depend on itself")
        if upstream and "schedule" in settings:
            raise ValueError(f"{name}: use either schedule or depends_on, not both")
    check_no_cycle(enabled)


def check_no_cycle(enabled: dict) -> None:
    """A -> B -> A would make both DAGs wait for each other forever."""
    state = {}   # name -> "visiting" | "done"

    def visit(name: str, path: list[str]) -> None:
        if state.get(name) == "done":
            return
        if state.get(name) == "visiting":
            raise ValueError("depends_on cycle: " + " -> ".join(path + [name]))
        state[name] = "visiting"
        for upstream in enabled[name].get("depends_on") or []:
            visit(upstream, path + [name])
        state[name] = "done"

    for pipeline in enabled:
        visit(pipeline, [])


# ---------------------------------------------------------------- DAG building

def schedule_of(settings: dict, defaults: dict):
    upstream = settings.get("depends_on") or []
    if upstream:
        return [asset_of(name) for name in upstream]
    schedule = setting(settings, defaults, "schedule")
    return None if schedule in (None, MANUAL) else schedule


def command_of(pipeline: str, settings: dict, defaults: dict) -> str:
    return " ".join([
        setting(settings, defaults, "java", "java"),
        setting(settings, defaults, "java_options", ""),
        "-jar", setting(settings, defaults, "jar"),
        f"--spring.profiles.active={setting(settings, defaults, 'spring_profile', 'prod')}",
        f"--run-pipeline={pipeline}",
    ])


def default_args_of(settings: dict, defaults: dict) -> dict:
    args = {
        "owner": setting(settings, defaults, "owner", "airflow"),
        "retries": setting(settings, defaults, "retries", 1),
        "retry_delay": timedelta(minutes=setting(settings, defaults, "retry_delay_minutes", 10)),
    }
    email = setting(settings, defaults, "alert_emails") or []
    if email:   # needs SMTP configured in Airflow
        args.update({"email": email, "email_on_failure": True, "email_on_retry": False})
    return args


def doc_of(pipeline: str, settings: dict, schedule) -> str:
    upstream = settings.get("depends_on") or []
    if upstream:
        start = "Starts after **all** of these succeeded: " + ", ".join(upstream) + "."
    elif schedule is None:
        start = "Manual only (no schedule)."
    else:
        start = f"Schedule: `{schedule}`."
    return f"Runs **{pipeline}** of dmj-dwh (`--run-pipeline={pipeline}`). {start}"


def build_dag(pipeline: str, settings: dict, defaults: dict) -> DAG:
    timezone = setting(settings, defaults, "timezone", "UTC")
    start_date = pendulum.parse(str(setting(settings, defaults, "start_date", "2026-11-01")), tz=timezone)
    schedule = schedule_of(settings, defaults)
    timeout = timedelta(minutes=setting(settings, defaults, "execution_timeout_minutes", 180))
    env = {**defaults.get("env", {}), **settings.get("env", {})}

    with DAG(
        dag_id=dag_id_of(pipeline),
        description=settings.get("description", f"dmj-dwh pipeline {pipeline}"),
        schedule=schedule,
        start_date=start_date,               # its time zone is the time zone of the cron
        catchup=False,                       # never runs the missed 4-hour slots after a pause
        max_active_runs=1,                   # a pipeline never runs twice at the same time (the jar also locks it)
        is_paused_upon_creation=setting(settings, defaults, "paused_on_create", True),
        tags=list(defaults.get("tags", [])) + list(settings.get("tags", [])) + [pipeline],
        default_args=default_args_of(settings, defaults),
        doc_md=doc_of(pipeline, settings, schedule),
    ) as dag:
        BashOperator(
            task_id="run_pipeline",
            bash_command=command_of(pipeline, settings, defaults),
            env=env,
            append_env=True,                 # keep PATH, JAVA_HOME ... of the worker
            outlets=[asset_of(pipeline)],    # published only on success -> starts the dependent DAGs
            execution_timeout=timeout,
            pool=setting(settings, defaults, "pool", "default_pool"),   # limits parallel JVMs on the workers
        )
    return dag


def build_dags(config: dict) -> dict[str, DAG]:
    defaults = config.get("defaults") or {}
    pipelines = config.get("pipelines") or {}
    enabled = enabled_pipelines(pipelines)
    check_config(pipelines, enabled)
    return {dag_id_of(name): build_dag(name, settings, defaults) for name, settings in enabled.items()}


with open(CONFIG_FILE, encoding="utf-8") as config_file:
    for _dag_id, _dag in build_dags(yaml.safe_load(config_file)).items():
        globals()[_dag_id] = _dag
