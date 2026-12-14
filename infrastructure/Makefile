env    ?= dev
target ?= advertising
tags   ?=

SHELL := $(shell which bash)
.SHELLFLAGS := -euo pipefail -c

# --- Setup ---

.PHONY: setup
setup:
	@$$SHELL ./bin/setup.sh

# --- Secrets ---

.PHONY: sync-secrets
sync-secrets:
	@source ./bin/lib/common.sh && refresh_vaultwarden_secrets

# --- Terraform / Terragrunt ---

# The env files are optional, but an error while loading one is shown and stops the
# command (e.g. a "$" in a double-quoted value: bash expands it, and -u then exits
# with code 127). Hiding it used to leave a bare "Error 127".
define TG_CMD
	@{ [ ! -f .env ] || source .env; } && \
	{ [ ! -f .env.secrets ] || source .env.secrets; } && \
	{ [ ! -f live/$(target)/$(env)/.env.secrets ] || source live/$(target)/$(env)/.env.secrets; } && \
	mise exec -- terragrunt $(1) --terragrunt-working-dir live/$(target)/$(env)
endef

.PHONY: tg-init tg-plan tg-apply tg-fmt tg-state-pull tg-state-list tg-state-rm tg-import tg-destroy tg-output

tg-init:
	$(call TG_CMD,init)

tg-plan:
	$(call TG_CMD,plan)

tg-apply:
	$(call TG_CMD,apply)

tg-fmt:
	$(call TG_CMD,hclfmt)

tg-state-pull:
	$(call TG_CMD,state pull)

tg-state-list:
	$(call TG_CMD,state list)

# Forgets resources in the state only: nothing is deleted in the cloud, the next
# apply would create them again. addr takes one or more resource addresses, e.g.
#   make target=orchestrator env=prod tg-state-rm addr="scaleway_object_bucket_policy.glitchtip scaleway_object_bucket.glitchtip"
tg-state-rm:
	@test -n "$(addr)" || { echo "usage: make target=<t> env=<e> tg-state-rm addr=\"<resource address> [...]\""; exit 1; }
	$(call TG_CMD,state rm $(addr))

# Imports an existing cloud resource into the state (nothing is created or changed in the cloud). addr is the
# resource address, id its import id, e.g.
#   make target=barometre env=prod tg-import addr=scaleway_container.metabase id=fr-par/<container-id>
tg-import:
	@test -n "$(addr)" -a -n "$(id)" || { echo "usage: make target=<t> env=<e> tg-import addr=<resource address> id=<import id>"; exit 1; }
	$(call TG_CMD,import $(addr) $(id))

tg-destroy:
	$(call TG_CMD,destroy)

# Prints all outputs as JSON, including sensitive values in clear text.
# With name=<output>, prints that one output raw (no quotes), e.g.
#   make target=orchestrator env=prod tg-output name=glitchtip_s3_secret_key
tg-output:
	$(call TG_CMD,output $(if $(name),-raw $(name),-json))

# --- Ansible ---

define ANSIBLE_CMD
	@{ [ ! -f .env.secrets ] || source .env.secrets; } && \
	cd ansible && \
	mise exec -- ansible-playbook playbook.yml $(1)
endef

.PHONY: ansible keycloak-groups

# Creates the Keycloak groups of the Metabase SSO (names in compose/sso/groups.txt, or SSO_GROUPS); idempotent.
# dry=1 only lists what would be created.
keycloak-groups:
	@source .env.secrets 2>/dev/null || true && \
	bin/keycloak_create_groups.sh $(if $(dry),--dry-run,)

ansible:
ifdef tags
	$(call ANSIBLE_CMD,--tags $(tags))
else
	$(call ANSIBLE_CMD,)
endif
