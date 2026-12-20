# --- Bare-metal server (Elastic Metal) ---

variable "zone" {
  type        = string
  default     = "fr-par-2"
  description = "Scaleway zone for the Elastic Metal server (must stock the offer)."
}

variable "offer_name" {
  type        = string
  default     = "EM-A610R-NVMe"
  description = "Elastic Metal offer name (data.scaleway_baremetal_offer)."
}

variable "os_name" {
  type        = string
  default     = "Ubuntu"
  description = "Elastic Metal OS name (data.scaleway_baremetal_os)."
}

variable "os_version" {
  type        = string
  default     = "24.04 LTS (Noble Numbat)"
  description = "Elastic Metal OS version string, must match the Scaleway catalog exactly."
}

# --- Managed Postgres ---

variable "pg_instance_name" {
  type        = string
  description = "Name of the existing Scaleway managed PostgreSQL instance to create databases in."
}

variable "pg_project_name" {
  type        = string
  description = "Name of the Scaleway project that owns the managed PG instance."
}

variable "postgres_password_kestra" {
  type      = string
  sensitive = true
}

variable "postgres_password_glitchtip" {
  type      = string
  sensitive = true
}


variable "postgres_password_windmill" {
  type      = string
  sensitive = true
}

variable "windmill_bootstrap" {
  type        = bool
  default     = false
  description = "Makes the windmill user a Scaleway admin (CREATEDB + CREATEROLE), to create its database and roles (grants.tf) or drop them on destroy. Set it for those applies only, then apply again without it."
}

variable "glitchtip_bucket_admin_user_ids" {
  type        = list(string)
  description = "IAM user IDs allowed to administer the GlitchTip bucket (everyone running OpenTofu on this target). Without them the bucket policy locks them out of the bucket."

  validation {
    condition     = length(var.glitchtip_bucket_admin_user_ids) > 0
    error_message = "At least one admin user ID is required, otherwise OpenTofu loses access to the bucket."
  }
}

# --- Windmill ephemeral workers (windmill_workers.tf) ---

variable "windmill_version" {
  type        = string
  description = "Windmill image tag of the ephemeral workers: the server's, read from ansible/roles/windmill/defaults/main.yml by terragrunt.hcl."
}

variable "windmill_domain" {
  type        = string
  description = "Domain of the Windmill server (WINDMILL_DOMAIN), for BASE_URL of the ephemeral workers."
}

variable "windmill_timeout_secs" {
  type        = number
  default     = 21600
  description = "Maximum duration of a Windmill job, as windmill_timeout_secs in ansible/roles/windmill/defaults/main.yml."
}

variable "windmill_ephemeral_workers" {
  description = "Ephemeral Windmill workers on Serverless Jobs, by worker tag (= worker group). cpu_limit in mvCPU (max 6000), memory_limit in MiB (max 16384), timeout of the Scaleway run, local_storage_capacity in MiB (counted in the memory), idle_exit_secs: exit when no job came."
  type = map(object({
    cpu_limit              = number
    memory_limit           = number
    timeout                = string
    local_storage_capacity = number
    idle_exit_secs         = number
  }))
  default = {
    highmem = {
      cpu_limit              = 4000
      memory_limit           = 16384
      timeout                = "6h30m"
      local_storage_capacity = 4096
      idle_exit_secs         = 600
    }
  }
}
