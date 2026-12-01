output "project_id" {
  value       = scaleway_account_project.project.id
  description = "Id of the corlab Scaleway project."
}

output "mediatree_bucket_name" {
  value       = scaleway_object_bucket.mediatree.name
  description = "Name of the Mediatree transcripts bucket."
}

output "misinformation_bucket_name" {
  value       = scaleway_object_bucket.misinformation.name
  description = "Name of the misinformation extracts bucket."
}

output "access_key" {
  value       = scaleway_iam_api_key.corlab.access_key
  description = "Access key to the corlab buckets - CORLAB_SCW_ACCESS in infrastructure/.env.secrets."
}

output "secret_key" {
  value       = scaleway_iam_api_key.corlab.secret_key
  sensitive   = true
  description = "Secret key to the corlab buckets - CORLAB_SCW_SECRET in infrastructure/.env.secrets (make env=prod target=corlab tg-output name=secret_key)."
}
