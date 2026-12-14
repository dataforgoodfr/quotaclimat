#!/usr/bin/env bash
# Pushes the client secret of .env.secrets into the running Keycloak. Run by the sso role inside the Keycloak
# container (docker exec -i -e ... keycloak bash -s), after Keycloak is healthy.
#
# Why: the realm file (realm.json.j2) is imported on Keycloak's FIRST start only. A secret that was empty or
# different at that moment stays so, and redeploying does not change it. This brings Keycloak back in line with the
# secret at every deploy: idempotent, and it only sets the value below (nothing else of the realm is touched).
#
# Environment (never in the arguments, so they stay out of process lists and logs): KC_ADMIN_USER,
# KC_ADMIN_PASSWORD, KC_REALM, SSO_CLIENT_SECRET.
set -euo pipefail

kcadm=/opt/keycloak/bin/kcadm.sh

# The server listens on localhost inside the container: no Traefik, no admin IP allow-list in the way
"$kcadm" config credentials --server http://localhost:8080 --realm master \
  --user "$KC_ADMIN_USER" --password "$KC_ADMIN_PASSWORD"

# Secret of the client the adapter signs in with
client_id=metabase-sso
id=$("$kcadm" get clients -r "$KC_REALM" -q "clientId=$client_id" --fields id --format csv --noquotes)
[ -n "$id" ] || { echo "client $client_id not found in realm $KC_REALM" >&2; exit 1; }
"$kcadm" update "clients/$id" -r "$KC_REALM" -s "secret=$SSO_CLIENT_SECRET"
echo "client $client_id: secret set"
