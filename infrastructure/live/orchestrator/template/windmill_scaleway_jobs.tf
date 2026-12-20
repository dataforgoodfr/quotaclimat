# Heavy Windmill steps on Scaleway Serverless Jobs (f/shared/scaleway_run, docs/windmill_flows.md "Heavy steps on
# Scaleway Serverless Jobs").
#
# For each run, scaleway_run creates a job definition (image, size, command, environment with the secrets read from
# Windmill), starts it, reads its logs from Cockpit and deletes it: nothing is declared here per job. This file only
# gives Windmill its access, written to the Windmill secret f/secrets/WINDMILL_SCALEWAY_JOBS (output
# windmill_scaleway_jobs, copied to .env.secrets, then make tags=windmill ansible):
# - an API key limited to the Serverless Jobs of the jobs project (the project of the pipeline images' registry,
#   so that the jobs can pull them);
# - a Cockpit token that can only read the logs of that project, and the URL of its Scaleway logs.

data "scaleway_account_project" "jobs" {
  name = var.jobs_project_name
}

resource "scaleway_iam_application" "windmill_jobs" {
  name        = "windmill-scaleway-jobs"
  description = "Windmill: runs heavy steps on Serverless Jobs (f/shared/scaleway_run)."
}

resource "scaleway_iam_policy" "windmill_jobs" {
  name           = "windmill-scaleway-jobs-policy"
  application_id = scaleway_iam_application.windmill_jobs.id

  rule {
    project_ids          = [data.scaleway_account_project.jobs.id]
    permission_set_names = ["ServerlessJobsFullAccess"]
  }
}

resource "scaleway_iam_api_key" "windmill_jobs" {
  application_id     = scaleway_iam_application.windmill_jobs.id
  description        = "Windmill: runs heavy steps on Serverless Jobs (f/secrets/WINDMILL_SCALEWAY_JOBS)."
  default_project_id = data.scaleway_account_project.jobs.id
}

resource "scaleway_cockpit_token" "windmill_jobs_logs" {
  name       = "windmill-scaleway-jobs-logs"
  project_id = data.scaleway_account_project.jobs.id
  region     = "fr-par"

  scopes {
    query_logs = true
  }
}

# Logs of the Scaleway products of the project, Serverless Jobs included
data "scaleway_cockpit_source" "jobs_logs" {
  project_id = data.scaleway_account_project.jobs.id
  region     = "fr-par"
  type       = "logs"
  origin     = "scaleway"
}
