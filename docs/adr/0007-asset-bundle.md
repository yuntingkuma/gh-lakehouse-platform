# 7. Manage the bronze and silver job with an Asset Bundle and deploy it from main

Status: Accepted
Date: 2026-12-23

## Context

I made the Databricks Job `gh-lakehouse-bronze-silver` in the UI. It has two tasks, bronze and then silver. Each task has 2 retries, 10 minutes apart, and a 30-minute timeout. The job pulled both notebooks from `main` on GitHub at every run. None of these settings were in the repo. If someone changed a setting, I could not see it. If the job was deleted, I had to make it again by hand.

Airflow finds the job by its name (ADR 0004). So the job must keep the name `gh-lakehouse-bronze-silver`, and there must never be two jobs with this name.

The notebooks had hard-coded paths: `workspace.bronze.events`, `workspace.silver.events` and the two checkpoint volumes. A dev copy of the job would write to the prod tables and move the prod checkpoints, even with a different job name.

## Options

### What to do with the existing job

A. Deploy a new job from the bundle and delete the old job. For a short time there are two jobs with the same name, and the Airflow lookup fails, so I have to pause the DAG. The new job also has no run history.

B. Bind the bundle to the existing job with `bundle deployment bind`. The job id and the run history stay. There is never a second job.

### Where the notebooks come from

A. Keep `git_source`. The bundle defines the job, but the job still pulls the notebooks from `main` at run time. A merge changes prod immediately, without a deploy.

B. The bundle uploads the notebooks to its folder in the workspace. The job settings and the notebooks always come from the same deploy. Prod changes only when a deploy runs.

### How to test the job outside prod

A. The notebooks take the schemas as job parameters. The defaults are the prod values, and the dev target passes its own schemas.

B. Use the dev target only to check that the bundle deploys. Never run the dev job.

## Decision

I define the job as a bundle in `databricks/`. The prod target is bound to the existing job, and the bundle uploads the notebooks. (B, B and A in the options above.)

- The bundle root is `databricks/`. A deploy uploads only this folder, not `airflow/` or `dbt/`.
- The notebooks read `bronze_schema`, `silver_schema` and `raw_files` from widgets. The defaults are `bronze`, `silver` and `*.json.gz`. A run without parameters does the same thing as before.
- The dev target uses `dev_bronze`, `dev_silver` and only the files of 2026-12-19. Without `raw_files`, the first dev run would read every file in the raw volume.
- Dev reads the same raw volume as prod. Auto Loader only lists and reads these files. Dev writes its tables and checkpoints to its own schemas.
- The prod target uses `mode: production`. This mode needs `workspace.root_path`. I use `${workspace.current_user.userName}` in the path instead of my email, because the repo is public.
- `.github/workflows/deploy.yml` runs on a push to `main` that changes `databricks/` or the workflow file. I can also start it by hand. It runs `bundle validate`, `bundle deploy` and `bundle plan`. The job fails if the plan does not show 0 changes.
- The deploy job uses the GitHub Environment `prod`. It needs my approval, only `main` can use it, and admins cannot bypass it. The environment secrets have the same names as the repo secrets, so they replace the repo secrets only in this job. The token is a new one, `github_deploy`, for 90 days.
- A new deploy never cancels a running deploy. It waits.
- `bundle deploy` runs without `--auto-approve`. If a change deletes or recreates the job, the CLI asks for confirmation. Nobody can answer in CI, so the deploy fails.
- The CLI version is v1.32.0 in CI (`databricks/setup-cli@v1.32.0`) and on my laptop. Both write the bundle state in the workspace, so they use the same version.

## Consequences

- I ran the dev job on 2026-12-21. It read the 24 files of 2026-12-19. `dev_bronze.events` and `dev_silver.events` both had 94,679 rows, the same as prod for these files. `DESCRIBE HISTORY` showed no new version of the prod bronze and silver tables.
- On 2026-12-22 I bound the job and did the first prod deploy from my laptop, on a feature branch. `bundle plan` showed 0 to add and 1 to change, so the deploy updated the job and did not make a second one. Then I ran the job by hand. It used the notebooks in `.bundle/gh-lakehouse/prod/files/` and wrote nothing, because there were no new files. The job id is still 170822881069741, and the old runs are still there. This first deploy should have come from `main`. From now on, CI does it.
- PR #18 was the first deploy from CI. It waited for my approval, deployed with 0 changes, and the plan check passed.
- The Airflow run on 2026-12-23 was the first run of the bundle job from Airflow. It succeeded. 2026-12-22 has 194,434 rows in the manifest, bronze, silver and `gold.fct_events`.
- The job is `UI_LOCKED` now. Every change goes through the YAML and a deploy.
- Do not run `bundle destroy -t prod`. After the bind, it deletes the real job and its run history.
- I found an unexpected behavior when Airflow ran the job. In provider 7.25.0, `DatabricksRunNowOperator` sends the DAG params to the job by default (`forward_dag_params=True`). The run on 2026-12-22 got `dbt_target` and `silver_schema`. Before, the notebooks did not read any parameters, so this had no effect. Now it has an effect. In a failure drill I set `silver_schema = silver_drill` for dbt. The silver notebook would also write to `silver_drill`, from an empty checkpoint, and prod silver would miss that day. PR #16 sets `forward_dag_params=False`. The run on 2026-12-23 had only the bundle parameters. My DAG code did not change, but the provider default did.
- `bundle generate` wrote a `parent_path` with my email. I deleted it, but then every plan showed 1 change, because the API does not clear this field. I added it back as `/Workspace/Users/${workspace.current_user.userName}`, and now the plan shows 0 changes. Without this, the plan check in CI would always fail.
- `root_path` depends on the user who deploys. My laptop and CI both use my account, so they share one state. If a service principal deploys in the future, it gets a new path and a new state, and I have to bind the job again.
- A merge to `main` does not change prod anymore. Until I approve the deploy, `main` and prod can be different, and Airflow does not know this. If a deploy fails, prod keeps the last good version.
- `github_ci` and `github_deploy` are both my personal tokens, with the same permissions. The environment only controls which jobs get the deploy token. Real separation needs a service principal that can only deploy. I have not checked if Free Edition supports this.
- The schemas and volumes are not in the bundle yet. The notebooks still create them with `IF NOT EXISTS`. I plan to manage them with Terraform, the last part of v0.2.
- The bronze task has no `environment_key`, and the silver task uses `Default`. This came from the UI. I kept it, so the bind did not change how bronze runs. I will test the same setting for both tasks on dev.
- The dev job and the `dev_bronze` and `dev_silver` schemas still exist. Nothing runs them on a schedule. To remove them, run `bundle destroy -t dev` and drop the two schemas.
