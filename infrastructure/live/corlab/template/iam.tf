# Application whose API key (output access_key / secret_key) is used by the pipeline to read and write the
# two corlab buckets: CORLAB_SCW_ACCESS / CORLAB_SCW_SECRET in infrastructure/.env.secrets.
resource "scaleway_iam_application" "corlab" {
  name        = "corlab-${var.environment}"
  description = "Corlab ${var.environment}: read/write access to the corlab buckets."
}

# The permissions are scoped to the corlab project, which only holds the two corlab buckets, so the key cannot
# reach any other bucket of the organization. (A bucket policy would also lock out every principal it does
# not name, the people running OpenTofu included, see the glitchtip bucket in live/orchestrator.)
resource "scaleway_iam_policy" "corlab" {
  name           = "corlab-${var.environment}-policy"
  application_id = scaleway_iam_application.corlab.id

  rule {
    project_ids = [scaleway_account_project.project.id]
    permission_set_names = [
      "ObjectStorageObjectsRead",
      "ObjectStorageObjectsWrite",
      "ObjectStorageObjectsDelete",
      "ObjectStorageBucketsRead",
    ]
  }
}

resource "scaleway_iam_api_key" "corlab" {
  application_id     = scaleway_iam_application.corlab.id
  description        = "Corlab ${var.environment}: access key to the corlab buckets."
  default_project_id = scaleway_account_project.project.id
}
