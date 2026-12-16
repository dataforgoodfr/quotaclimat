# Metabase SSO (the adapter and an external Keycloak)

Metabase Community has no OIDC or SAML login. This stack puts one in front of it: users sign in on **Keycloak**, run on a separate cluster outside this repo, and a small **adapter** turns that login into a Metabase session. The adapter runs on the orchestrator host behind the shared Traefik, and Metabase stays what it was, a Scaleway serverless container. Deployment, and what Keycloak's administrator has to set up: `infrastructure/Readme.md`, "Metabase SSO (adapter + external Keycloak)"; this page explains how it works.

**Diagrams** (open the HTML files in a browser; each node and each participant lists the code lines it was drawn from):

| Diagram | Shows |
|---|---|
| [`login.html`](diagrams/metabase-sso/login.html) | Signing in, from the first visit to the Metabase session cookie. |
| [`page-guard.html`](diagrams/metabase-sso/page-guard.html) | The check Traefik makes before every page load, with a valid session and with a stale one. |
| [`sign-out.html`](diagrams/metabase-sso/sign-out.html) | Metabase's "Sign out" ending the Keycloak session too. |

## Components

| Component | What it is | Where |
|---|---|---|
| Traefik | The shared reverse proxy: TLS, routing, and the page guard (forwardAuth). | `infrastructure/compose/traefik/`, route file `dynamic/metabase.yml.j2` |
| Keycloak | Identity provider: users, passwords, sessions. Runs on a separate cluster; the adapter is one of its clients. | outside this repo |
| SSO adapter | FastAPI service that turns a Keycloak login into a Metabase session. Single replica: its tokens and cache are in memory. | `infrastructure/compose/sso/adapter/app.py` |
| Metabase | Serverless container on Scaleway, outside the host. The adapter and Traefik reach it at `METABASE_UPSTREAM_URL`. | `infrastructure/live/barometre/template/metabase.tf` |

The adapter is on its own Docker network, `sso-adapter`, shared with Traefik only. It reads Keycloak on its public URL (`OIDC_DISCOVERY_URL`) and does not need it at startup.

Users are created and managed in Keycloak, by its administrator.

## Which service answers a request on the Metabase address

All routers match the host `METABASE_DOMAIN`; Traefik picks the highest priority that matches.

| Priority | Router | Matches | Goes to |
|---|---|---|---|
| 110 | `sso-logout` | `DELETE /api/session` (Metabase's "Sign out") | adapter |
| 100 | `sso` | `/sso/*`, `/auth/login`, and `/` without a `metabase.SESSION` cookie | adapter |
| 50 | `metabase-pages` | page navigations (`Sec-Fetch-Mode: navigate`), except `/public` and `/embed` | adapter's check first, then Metabase |
| 10 | `metabase` | everything else: API calls, scripts, images, other clients | Metabase |

The adapter must share the Metabase hostname: the `metabase.SESSION` cookie is scoped to the host, so a separate SSO domain could not set it. Traefik sends Metabase the container's own `Host` header (`passHostHeader: false`), because Scaleway routes a serverless container by it.

## Signing in

See [`login.html`](diagrams/metabase-sso/login.html).

1. The browser asks for a page with no session. The adapter redirects it to `/sso/login/keycloak`, and from there to Keycloak's sign-in page (authorization code flow with PKCE S256, client `metabase-sso` by default).
2. The user enters their password on Keycloak and comes back to `/sso/callback/keycloak` with a one-time code.
3. The adapter exchanges the code for an ID token (on Keycloak's public URL, authenticating with the client secret) and checks it:
   - the email domain must be in `SSO_ALLOWED_EMAIL_DOMAINS` (default `dataforgood.fr,quotaclimat.org`), unless `SSO_ALLOW_ANY_DOMAIN=true`;
   - the email must be verified in Keycloak (`email_verified`);
   - the address must not be the reserved break-glass admin (`SSO_METABASE_ADMIN_EMAIL`).
4. Using that admin account, the adapter finds the Metabase user by email (or creates it), sets a **random password it never shows**, adds the user to their Metabase groups (below), and opens a session with `POST /api/session`.
5. It answers with a redirect to `/` and the cookie `metabase.SESSION` (secure, HTTP-only, valid `SESSION_MAX_AGE`, 14 days by default).

Because the password is replaced at each login, a person who had a local Metabase password loses it, and accounts are matched by email. Keep a break-glass admin that never signs in through SSO.

## Keycloak is always the way in: the page guard

See [`page-guard.html`](diagrams/metabase-sso/page-guard.html).

Metabase is a single-page app: when it finds no valid session it shows its own login form from inside the browser, where no request exists for Traefik to redirect. Traefik only sees whether a session cookie **exists**, so a stale or expired one would let the page load and show that form.

So every page navigation first goes through Traefik's forwardAuth to `/sso/auth-check`. The adapter asks Metabase (`GET /api/user/current`) whether the session is still valid, and remembers a valid answer for 30 seconds:

- **valid**: the adapter answers 200 and Traefik forwards the page request to Metabase;
- **stale or missing**: the adapter redirects to Keycloak, including on deep links such as `/dashboard/1`;
- **Metabase refuses a session the adapter created less than 15 seconds ago**: a 502 with an explanation, instead of an endless loop through Keycloak.

Not guarded, on purpose: API calls and assets (an API call must get its 401, not an HTML redirect), `/public` and `/embed` links (meant for visitors without an account), and clients that are not browsers (no `Sec-Fetch-Mode` header). If the adapter is down, page navigations fail instead of reaching Metabase. A session that expires while a page is already open is only caught at the next page load.

## Signing out

See [`sign-out.html`](diagrams/metabase-sso/sign-out.html).

Metabase's "Sign out" ends only the Metabase session, and the reload that follows would sign the user straight back in through the still-open Keycloak session. Traefik therefore sends `DELETE /api/session` (and only that call) to the adapter. It deletes the session in Metabase, clears the cookie and sets a short-lived logout cookie (5 minutes, random value). On the next page load the adapter redirects to Keycloak's end-session address with the user's ID token as hint (kept in memory since the sign-in), Keycloak ends its session and returns to `/sso/`, and the user is asked for the password again.

After an adapter restart the ID token of a session already open is unknown, and Keycloak then asks the user to confirm the sign-out. The client `metabase-sso` must list `https://<METABASE_DOMAIN>/sso/` as a post-logout redirect URI, set in Keycloak by its administrator.

## Groups: who can see what

The adapter only assigns **memberships**; what a group lets people see is set in Metabase (Admin, Permissions).

| Setting | Default | Meaning |
|---|---|---|
| `SSO_DEFAULT_GROUPS` (`DEFAULT_GROUPS`) | `Droit à l'info - publique` | Groups every sign-in adds the user to, whatever Keycloak says. |
| `SSO_GROUPS` (`ALLOWED_GROUPS`) | lines of `infrastructure/compose/sso/groups.txt` (the same single group) | Groups Keycloak may grant: a Keycloak group is used only if its name is in this list. Any other group Keycloak sends is ignored. |

Rules that always hold: the group must already exist in Metabase with exactly that name (otherwise the adapter logs a warning and the user only has the built-in *All Users*); memberships are only added, never removed, so accounts that already exist keep their groups; groups are never created or renamed in Metabase. Everyone is also in *All Users*, so keep that group's permissions at the minimum.

The adapter code also supports copying a user's Metabase groups into Keycloak at their first sign-in, through a Keycloak admin client (`KC_ADMIN_CLIENT_SECRET`, `KC_URL`, `KC_REALM`). That feature is **off**: the adapter has no admin access to Keycloak, and groups are maintained there.

## Configuration

Set in `infrastructure/.env.secrets` (template: `.env.secrets.dist`), read by `infrastructure/ansible/playbook.yml`; the `sso` role stops with the variable's name if a required one is empty.

| Variable | Role |
|---|---|
| `METABASE_DOMAIN`, `METABASE_UPSTREAM_URL` | Public address of Metabase, and the Metabase container's URL (no trailing slash). |
| `SSO_OIDC_DISCOVERY_URL` | Discovery document of the Keycloak realm. |
| `SSO_CLIENT_ID`, `SSO_CLIENT_SECRET` | The adapter's client in that realm (`metabase-sso` by default) and its secret. |
| `SSO_SESSION_SECRET` | Signs the adapter's own cookie. |
| `SSO_METABASE_ADMIN_EMAIL`, `SSO_METABASE_ADMIN_PASSWORD` | Metabase admin the adapter uses to create users and open sessions; also the reserved address. |
| `SSO_ALLOWED_EMAIL_DOMAINS`, `SSO_ALLOW_ANY_DOMAIN` | Email domain check. |
| `SSO_GROUPS`, `SSO_DEFAULT_GROUPS` | Groups (above). Optional: the defaults are in `playbook.yml`. |

## Operating it

| Task | How |
|---|---|
| Deploy or update | `make tags=traefik,sso ansible` (from `infrastructure/`). |
| Create the groups | In Keycloak, by its administrator, with the names of `SSO_GROUPS`. |
| Onboard a user | Keycloak's administrator creates them, with a verified email. They then open the Metabase address. |
| Remove a user | Disable them in Keycloak (no new sign-in); an open Metabase session stays valid until it expires, so deactivate them in Metabase too if it is urgent. |

## When something goes wrong

| What the user sees | Cause |
|---|---|
| "... is not an allowed address for Keycloak" | The email domain is not in `SSO_ALLOWED_EMAIL_DOMAINS`. Check the running value with `docker exec sso-adapter env` and look at the `ALLOWED_EMAIL_DOMAINS` and `ALLOW_ANY_DOMAIN` lines. |
| "Email address is not verified at the identity provider" | **Email verified** is off for the user in Keycloak. |
| Page loops between the error page and Keycloak | The user still has a Keycloak session while the adapter refuses them: fix the cause above. |
| 502 "Metabase did not accept the session" | Metabase refused a session just created: check the Metabase container and `SSO_METABASE_ADMIN_*`. |
| 502 "Metabase API error" | The adapter cannot reach Metabase: check `METABASE_UPSTREAM_URL` and that the container is awake. |
| Keycloak page that never ends | A required action is pending on the user (for example "Verify email" with no email arriving): Keycloak's administrator clears it. |
| Keycloak shows "Invalid parameter: redirect_uri" | The client's redirect or post-logout URI does not match `METABASE_DOMAIN`. |
| "OIDC error" after signing in | `SSO_CLIENT_ID` or `SSO_CLIENT_SECRET` does not match the client. |

Logs: `docker logs sso-adapter` shows each sign-in (`login ok: <email>`), refusals and warnings.

## Regenerating the diagrams

The diagrams are drawn with [Archify](https://github.com/tt-a1i/archify) from the JSON sources next to them, in English, from the code at the commit pinned in `meta.repository` of each file (each node lists the lines it comes from). After a change to the code they describe, update the pinned commit and the line ranges, then render from the repo root (type `sequence`):

```bash
node <archify>/bin/archify.mjs finalize <type> docs/diagrams/metabase-sso/<diagram>.archify.json docs/diagrams/metabase-sso/<diagram>.html --repo-root . --quality showcase --json
```

Keep only the `.archify.json` and `.html` files: delete the receipts (`*.finalize*.json`, `*.delivery*.json`, `*.browser-check.json`) the command writes next to them.
