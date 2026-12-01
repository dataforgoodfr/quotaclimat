# Dedicated Scaleway project of the Corlab radios (separate from the other projects). It holds the
# corlab bucket and the IAM application used by the pipeline (Windmill/Kestra flow corlab/pipeline).
resource "scaleway_account_project" "project" {
  name = "corlab"
}

# Scaleway sometimes returns 403 immediately after project creation before it has fully propagated.
resource "time_sleep" "wait_for_project" {
  create_duration = "10s"
  depends_on      = [scaleway_account_project.project]
}
