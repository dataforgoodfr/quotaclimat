# Ephemeral Windmill workers on Scaleway Serverless Jobs (docs/windmill_flows.md, "Heavy steps on Scaleway Serverless
# Jobs").
#
# A flow step tagged `highmem` is served by no worker of the orchestrator. The step before it (f/shared/
# scaleway_worker_start) starts the job definition below: the official Windmill image, in worker mode, joins the
# instance through its database, takes one job of its tag and exits (EXIT_AFTER_N_JOBS=1). The step stays a Windmill
# job (code, secrets, logs in Windmill): nothing is added here for a new heavy step.
#
# The only Scaleway secret is the worker's DATABASE_URL, in Secret Manager: the API returns the environment variables
# of a job run in clear text, never put it in `env`. It gives the same access as the workers of the orchestrator (the
# whole Windmill database). The worker reaches the managed Postgres on its public endpoint: its ACL must allow the
# IP ranges of Scaleway (Serverless Jobs have no Private Network).

locals {
  windmill_worker_image = "ghcr.io/windmill-labs/windmill:${var.windmill_version}"
}

resource "scaleway_secret" "windmill_worker_database_url" {
  name        = "windmill-worker-database-url"
  description = "DATABASE_URL of the ephemeral Windmill workers (Serverless Jobs), managed by OpenTofu"
  project_id  = scaleway_account_project.project.id
  region      = "fr-par"
}

resource "scaleway_secret_version" "windmill_worker_database_url" {
  secret_id = scaleway_secret.windmill_worker_database_url.id
  region    = "fr-par"
  # Same URL as the workers of the orchestrator (compose/windmill/docker-compose.yml.j2), on the public endpoint
  # (load_balancer: endpoint_ip/endpoint_port are gone from recent providers)
  data = "postgres://${scaleway_rdb_user.windmill.name}:${urlencode(var.postgres_password_windmill)}@${data.scaleway_rdb_instance.shared.load_balancer[0].ip}:${data.scaleway_rdb_instance.shared.load_balancer[0].port}/windmill"
}

resource "scaleway_job_definition" "windmill_worker" {
  for_each = var.windmill_ephemeral_workers

  name         = "windmill-worker-${each.key}"
  description  = "Ephemeral Windmill worker of the tag ${each.key}: takes one job, then exits. Started by f/shared/scaleway_worker_start."
  project_id   = scaleway_account_project.project.id
  region       = "fr-par"
  image_uri    = local.windmill_worker_image
  cpu_limit    = each.value.cpu_limit
  memory_limit = each.value.memory_limit
  # Windmill's own job timeout (TIMEOUT below) plus the start of the worker: Scaleway stops the run after it
  timeout                = each.value.timeout
  local_storage_capacity = each.value.local_storage_capacity

  env = {
    MODE         = "worker"
    WORKER_GROUP = each.key
    WORKER_TAGS  = each.key
    NUM_WORKERS  = "1"
    # One job, then the process exits and the run ends. If no job comes (the flow failed between the start of the
    # worker and its step), the worker exits after EXIT_AFTER_NO_JOB_FOR_SECS.
    EXIT_AFTER_N_JOBS          = "1"
    EXIT_AFTER_NO_JOB_FOR_SECS = tostring(each.value.idle_exit_secs)
    BASE_URL                   = "https://${var.windmill_domain}"
    RUST_LOG                   = "info"
    TIMEOUT                    = tostring(var.windmill_timeout_secs)
  }

  secret_reference {
    secret_id   = scaleway_secret.windmill_worker_database_url.id
    environment = "DATABASE_URL"
  }

  depends_on = [scaleway_secret_version.windmill_worker_database_url]
}

# API key of Windmill (secret f/secrets/WINDMILL_SCW_JOBS_SECRET), used by f/shared/scaleway_worker_start to start
# the workers. Limited to the Serverless Jobs of this project.
resource "scaleway_iam_application" "windmill_jobs" {
  name        = "windmill-scaleway-jobs"
  description = "Windmill: starts the ephemeral workers (Serverless Jobs of the orchestrator project)."
}

resource "scaleway_iam_policy" "windmill_jobs" {
  name           = "windmill-scaleway-jobs-policy"
  application_id = scaleway_iam_application.windmill_jobs.id

  rule {
    project_ids          = [scaleway_account_project.project.id]
    permission_set_names = ["ServerlessJobsFullAccess"]
  }
}

resource "scaleway_iam_api_key" "windmill_jobs" {
  application_id     = scaleway_iam_application.windmill_jobs.id
  description        = "Windmill: starts the ephemeral workers (f/secrets/WINDMILL_SCW_JOBS_SECRET)."
  default_project_id = scaleway_account_project.project.id
}
