output "instance_ip" {
  value = scaleway_baremetal_server.orchestrator.ipv4[0].address
}

output "postgres_host" {
  value = data.scaleway_rdb_instance.shared.endpoint_ip
}

output "postgres_port" {
  value = data.scaleway_rdb_instance.shared.endpoint_port
}

output "kestra_db_name" {
  value = scaleway_rdb_database.kestra.name
}

output "kestra_db_user" {
  value = scaleway_rdb_user.kestra.name
}

output "glitchtip_db_name" {
  value = scaleway_rdb_database.glitchtip.name
}

output "glitchtip_db_user" {
  value = scaleway_rdb_user.glitchtip.name
}

output "glitchtip_s3_bucket" {
  value = scaleway_object_bucket.glitchtip.name
}

output "glitchtip_s3_access_key" {
  value = scaleway_iam_api_key.glitchtip_s3.access_key
}

output "glitchtip_s3_secret_key" {
  value     = scaleway_iam_api_key.glitchtip_s3.secret_key
  sensitive = true
}

# Created by the windmill user itself (grants.tf), not by a Scaleway resource
output "windmill_db_name" {
  value = "windmill"
}

output "windmill_db_user" {
  value = scaleway_rdb_user.windmill.name
}

# Value of WINDMILL_SCALEWAY_JOBS in .env.secrets (Windmill secret f/secrets/WINDMILL_SCALEWAY_JOBS, read by
# f/shared/scaleway_run): make target=orchestrator env=prod tg-output name=windmill_scaleway_jobs
output "windmill_scaleway_jobs" {
  sensitive = true
  value = jsonencode({
    secret_key = scaleway_iam_api_key.windmill_jobs.secret_key
    project_id = data.scaleway_account_project.jobs.id
    region     = "fr-par"
    logs_url   = data.scaleway_cockpit_source.jobs_logs.url
    logs_token = scaleway_cockpit_token.windmill_jobs_logs.secret_key
  })
}
