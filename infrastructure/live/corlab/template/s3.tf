# Bucket of the Mediatree transcripts of the Corlab radios (country=corlab/...), written by the
# ingest_data_to_s3 step of the corlab/pipeline flow.
# Access is granted to the corlab IAM application in iam.tf.
resource "scaleway_object_bucket" "mediatree" {
  name       = "mediatree-corlab-${var.environment}"
  region     = "fr-par"
  project_id = scaleway_account_project.project.id

  depends_on = [time_sleep.wait_for_project]
}

# Bucket of the misinformation extracts (label-misinformation-input/...), written by the
# detect_misinformation step of the corlab/pipeline flow.
# Access is granted to the corlab IAM application in iam.tf.
resource "scaleway_object_bucket" "misinformation" {
  name       = "misinformation-corlab-${var.environment}"
  region     = "fr-par"
  project_id = scaleway_account_project.project.id

  depends_on = [time_sleep.wait_for_project]
}
