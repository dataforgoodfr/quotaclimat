# S3 bucket for storing Mediatree video files.
resource "scaleway_object_bucket" "mediatree_videos" {
  name       = "mediatree-videos-${var.environment}"
  region     = "fr-par"
  project_id = scaleway_account_project.project.id
}

# Dedicated IAM application/API key scoped to the advertising project.
# Scaleway IAM policies can only scope by project (not by bucket), so
# this key technically covers any bucket in the project, not just
# mediatree-videos — there is only one bucket in this project today.
resource "scaleway_iam_application" "mediatree_videos_application" {
  name        = "app-${var.environment}-mediatree-videos"
  description = "Application with read/write access to the mediatree-videos bucket"
}

resource "scaleway_iam_policy" "mediatree_videos_policy" {
  name           = "app-${var.environment}-mediatree-videos-policy"
  application_id = scaleway_iam_application.mediatree_videos_application.id

  rule {
    project_ids = [
      scaleway_account_project.project.id,
    ]
    permission_set_names = [
      "ObjectStorageObjectsRead",
      "ObjectStorageObjectsWrite",
      "ObjectStorageBucketsRead",
      "ObjectStorageBucketsWrite",
    ]
  }
}

resource "scaleway_iam_api_key" "mediatree_videos_api_key" {
  application_id     = scaleway_iam_application.mediatree_videos_application.id
  description        = "API key for app-${var.environment}-mediatree-videos"
  default_project_id = scaleway_account_project.project.id
}

# Dedicated key of the retention flow (Windmill f/quotaclimat/mediatree_bucket_retention): it moves old
# day folders to GLACIER and deletes the oldest, so it needs the Delete permission, which the key above
# (also used to write the videos) is not given.
resource "scaleway_iam_application" "mediatree_videos_retention_application" {
  name        = "app-${var.environment}-mediatree-videos-retention"
  description = "Retention of the mediatree-videos bucket: moves old days to GLACIER, deletes the oldest"
}

resource "scaleway_iam_policy" "mediatree_videos_retention_policy" {
  name           = "app-${var.environment}-mediatree-videos-retention-policy"
  application_id = scaleway_iam_application.mediatree_videos_retention_application.id

  rule {
    project_ids = [
      scaleway_account_project.project.id,
    ]
    permission_set_names = [
      "ObjectStorageObjectsRead",
      "ObjectStorageObjectsWrite",
      "ObjectStorageObjectsDelete",
      "ObjectStorageBucketsRead",
    ]
  }
}

resource "scaleway_iam_api_key" "mediatree_videos_retention_api_key" {
  application_id     = scaleway_iam_application.mediatree_videos_retention_application.id
  description        = "API key for app-${var.environment}-mediatree-videos-retention"
  default_project_id = scaleway_account_project.project.id
}
