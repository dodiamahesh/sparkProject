# Running dmj-dwh from Airflow

One jar holds every pipeline (today only `vat-return-pipeline`). Each pipeline has its **own DAG**. A DAG task
starts the jar in **batch mode**:

```bash
java -jar dmj-dwh-1.0.0.jar --spring.profiles.active=prod --run-pipeline=vat-return-pipeline
```

- Only `vat-return-pipeline` runs. There is no web server, and the process exits when the run ends.
- The run is recorded in `meta.meta_pipeline_run` exactly like a REST run.

| Exit code | When | In Airflow |
|---|---|---|
| `0` | `SUCCESS`, or `SUCCESS_WITH_FAILED` (rejected rows are in `meta.meta_rejected_record`) | task succeeds, dependent DAGs start |
| `1` | `FAILED`, unknown pipeline, pipeline already running, database down | task fails, Airflow retries, dependent DAGs wait |

To make `SUCCESS_WITH_FAILED` fail the task as well, set `DWH_FAIL_ON_REJECTED_RECORDS=true` in the pipeline's `env`.
Then a downstream pipeline only starts when its upstream had **no** rejected rows.

The last line of every task log is easy to search for:

```
DWH_RESULT pipeline=vat-return-pipeline pipelineRunId=42 status=SUCCESS_WITH_FAILED total=21 success=14 failed=7 errorCode=null exitCode=0
```

## Files

| File | What |
|---|---|
| `dags/dmj_dwh_dags.py` | Generates one DAG per enabled entry of the YAML file and checks the YAML. Copy it to the Airflow `dags/` folder. |
| `dags/dmj_dwh_pipelines.yaml` | The pipelines: schedule **or** `depends_on`, java / jar / env. Copy it next to the `.py` file. |

All scheduling is in the YAML. Changing a schedule or a dependency needs **no** new jar.

## When does a DAG start?

Each pipeline uses **one** of these:

| YAML | Starts |
|---|---|
| nothing | on `defaults.schedule`: `0 */4 * * *` = every 4 hours (00, 04, 08, 12, 16, 20 h) |
| `schedule: "15 */4 * * *"` | on its own cron |
| `schedule: manual` | only by hand (UI "Trigger DAG") |
| `depends_on: [a, b]` | after `a` **and** `b` both succeeded since this DAG's last run |

Crons use `defaults.timezone` (`Asia/Kolkata`). `catchup` is off: after a pause, the missed 4-hour slots are not run
again. That is safe because the next run reads everything since `last_run_time` anyway.

## Dependencies between pipelines

Example (in the YAML, `enabled: false` until those pipelines exist in the jar):

```yaml
vat-return-pipeline:                                   # every 4 h (default)
refund-pipeline:
  schedule: "15 */4 * * *"                             # every 4 h, 15 min later
purchase-pipeline:
  depends_on: [vat-return-pipeline, refund-pipeline]   # after BOTH succeeded
tax-summary-pipeline:
  depends_on: [purchase-pipeline]                      # after purchase succeeded
```

```text
 00:00 vat-return ──✔──┐
                       ├──► purchase ──✔──► tax-summary
 00:15 refund ─────✔───┘
```

How it works:
- Every task publishes the asset (dataset) `dmjdwh://pipeline/<name>`, but **only when it succeeds**.
- A DAG with `depends_on` is scheduled on those assets. It starts once **every** upstream has published at least once since the DAG's own last run.
- A failed upstream run publishes nothing. The downstream DAG waits, and starts after the upstream's next successful run (its retry, or the next 4-hour slot).
- Airflow shows the whole chain in the **Assets** page (Airflow 3) or **Datasets** page (Airflow 2).

Rules to keep in mind:

| Case | What happens |
|---|---|
| Upstreams on **different** schedules (vat every 4 h, a master pipeline daily) | The downstream runs at most as often as the **slowest** upstream (here: once a day) |
| An upstream succeeds twice before the other one finishes | The downstream still runs **once** |
| A downstream needs only one of its upstreams | Give it a single `depends_on`, or split it into two pipelines |
| A pipeline needs a cron **and** an upstream | Not allowed (Airflow would run it on either, not both). Use `depends_on` only |

The DAG file **refuses to load** (shown under "Import errors" in the Airflow UI) when:
- a `depends_on` names an unknown or disabled pipeline,
- there is a dependency cycle (`a → b → a`),
- a pipeline has both `schedule` and `depends_on`,
- a pipeline name is invalid.

So a mistake is visible at once, instead of a DAG that silently never starts.

**DAG id = pipeline name**, exactly the same: the pipeline `vat-return-pipeline` has the DAG `vat-return-pipeline`. The application stores it in `meta.meta_pipeline.airflow_dag_id` (equal to `pipeline_name`). A pipeline name may only contain letters, digits, `-`, `_` and `.` (Airflow rule) and at most 30 characters.

## Setup (once)

1. **Build** the jar with `mvn clean package`. This produces `target/dmj-dwh-1.0.0.jar`.
2. **Copy** the jar to every Airflow worker, at the path given in `defaults.jar` (default `/opt/dmj-dwh/dmj-dwh-1.0.0.jar`). The worker needs Java 17. The jar sets the Spark `--add-opens` flags itself.
3. **Copy** the 2 files of `dags/` to the Airflow `dags/` folder.
4. **Create** the Airflow Connection `dmj_dwh_postgres`:
   - type Postgres
   - host, port, schema = database name, login, password
5. **Create** the Airflow Variable `dmj_dwh_mongo_uri`, for example `mongodb://user:pass@mongo-host:27017`.
6. **Create the PostgreSQL tables** once by running `sample-data/vat-return-pipeline/03_postgres_tables.sql`. The application never creates tables itself.
7. **Switch the DAG on** in the Airflow UI. New DAGs start paused (`paused_on_create: true`).
8. (Optional) **Create the pool** `dmj_dwh` (Admin > Pools, e.g. 2 slots) and uncomment `pool: dmj_dwh`.

The `env` values in the YAML are Jinja templates. `{{ conn.<id>.<field> }}` reads an Airflow Connection and `{{ var.value.<key> }}` reads an Airflow Variable, so no password is written in a file.

## Adding a pipeline

1. Write the pipeline in the code (a `@Component` that extends `AbstractEtlPipeline`). Build and copy the jar.
2. Add one entry to `dmj_dwh_pipelines.yaml` (or set `enabled: true` on its example entry), with a schedule or `depends_on`.
3. Airflow shows the new DAG, paused, on its next parse of the folder. Switch it on.

## Safety

- **Same pipeline, two processes:** the jar takes a PostgreSQL advisory lock per pipeline for the whole run. A second process of the same pipeline exits with `1` ("already running"). This also applies between the REST service and Airflow. Different pipelines run in parallel.
- **Airflow setting:** `max_active_runs=1` is set on every DAG. A run that takes longer than 4 hours delays the next slot; it never overlaps it.
- **A process that dies** (killed, out of memory, worker lost):
  - PostgreSQL drops its connection, which releases the lock.
  - Its run row stays `RUNNING` until the next start of that pipeline, which marks it `FAILED` / `INTERRUPTED`.
  - `last_run_time` did not move, so the next run reads the same data again.

**Several pipelines at the same time:** each Airflow task is its own JVM, so one job's `exit` never stops another.
CPU and RAM of the worker are shared. Spread the crons (`0 */4`, `15 */4`, ...) or use a pool: see
[../docs/airflow-execution-jar-running-on-multiple-jvm.md](../docs/airflow-execution-jar-running-on-multiple-jvm.md)
(`SPARK_MASTER`, `java_options`, Airflow pool).
