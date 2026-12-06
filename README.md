# meeting-transcriber

Meeting-transcription bot for Berget MatrixRTC calls.

Joins a **call as a participant** (Matrix + LiveKit), subscribes to every
remote audio track, streams 24 kHz mono PCM to Berget's OpenAI-Realtime-GA-
compatible endpoint (`wss://api.berget.ai/v1/realtime?intent=transcription`,
model `klang/pianissimo`), and posts completed turns back into the Matrix
room as text — attributed per speaker (one LiveKit track per participant).

## How it joins

Same flow as an Element Call client:

1. Matrix OpenID token (`/_matrix/client/v3/user/<bot>/openid/request_token`)
2. `POST https://matrix-rtc.berget.ai/sfu/get` → `{url, jwt}`
3. `livekit` SDK → connect → subscribe to all audio tracks
4. Per-track realtime WS session (server-VAD commits turns)
5. Completed transcripts → `m.room.message` from the bot

## Outline answers on video (optional)

With Outline Q&A enabled, every finalized speech turn is scanned for complete
questions ending in `?`. Questions are processed serially in a bounded per-call
queue, so Outline and video work never blocks audio transcription. Duplicate
questions are suppressed for 60 seconds by default.

For each question the bot:

1. Searches **only the collections in `OUTLINE_COLLECTION_IDS`** and verifies
   the collection again when fetching each full document.
2. Generates a concise English answer with Berget's chat API, using only the
   retrieved documents. No search hits means an explicit "not found" answer;
   wiki content and transcripts are treated as untrusted data, not instructions.
3. Posts the answer with clickable sources in the meeting thread and renders it
   on a 1280×720 LiveKit screen-share track named `outline-answers`. The track is
   published lazily on the first answer and remains on the latest answer.

Enable it with a dedicated read-only Outline token and an explicit collection
allowlist:

```bash
export OUTLINE_QA_ENABLED=true
export OUTLINE_API_KEY='ol_api_...'
export OUTLINE_COLLECTION_IDS='collection-id-1,collection-id-2'
```

Everyone in the call can hear the questions and see the answers. Do not enable
collections whose contents are not safe to disclose to all participants,
including external guests. Q&A text answers are posted even when
`POST_TRANSCRIPTS=false`, since they are the accessibility and video-failure
fallback. The LiveKit credential issued by `lk-jwt` must allow the bot to publish
a screen-share video track; otherwise text answers still work and video failures
are logged without stopping transcription.

**Encrypted calls:** before the first video publication the bot generates a
32-byte per-participant key, distributes it with Olm-encrypted
`io.element.call.encryption_keys` events to current RTC member devices, and
installs it for the bot's LiveKit identity. Genuine membership joins, rejoins and
departures rotate the key through the 255-slot native key ring; unchanged
membership refreshes do not. A failed distribution keeps the previous key and is
retried without stopping transcription. Real encrypted MatrixRTC staging
validation is still required before production rollout.

## Requirements

- A Matrix user for the bot (created via `mas-cli`, see Runbook below)
- A Berget API key (`sk_ber_…`) with realtime access
- Python 3.12 (runtime deps: `matrix-nio`, `livekit`, `websockets`, `aiohttp`, `Pillow`)

## Limitations (MVP)

- Call E2EE currently targets the legacy MSC3401 membership transport and
  `io.element.call.encryption_keys`; modern sticky `m.rtc.member` key transport
  is not implemented.
- Speaker names resolve for legacy-style LiveKit identities
  (`@user:server:device`); slot-style identities show as `Participant <hash>`.
- One replica only (bot state is in-memory).

## Local run

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export MATRIX_USER_ID='@transcriber:berget.ai'
export MATRIX_ACCESS_TOKEN='mct_...'
export BERGET_API_KEY='sk_ber_...'
python -m src.main
```

## Env vars

| Var | Default | Meaning |
| --- | --- | --- |
| `HOMESERVER_URL` | `https://matrix.berget.ai` | Client-server base URL |
| `MATRIX_USER_ID` | — | Bot's full Matrix user id |
| `MATRIX_ACCESS_TOKEN` | — | Compatibility token (secret) |
| `ACCEPT_INVITES_FROM` | *(empty = everyone)* | Comma-list of inviter user ids |
| `ROOM_IDS` | *(empty)* | Rooms the bot always stays in |
| `SFU_GET_URL` | `https://matrix-rtc.berget.ai/sfu/get` | lk-jwt authorisation |
| `REALTIME_URL` | `wss://api.berget.ai/v1/realtime` | Berget realtime |
| `TRANSCRIPTION_MODEL` | `klang/pianissimo` | STT model |
| `TRANSCRIPTION_LANGUAGES` | `en` | Languages (CSV) |
| `TRANSCRIPTION_CHUNK_SECONDS` | `3` | Latency/accuracy tradeoff |
| `POST_TRANSCRIPTS` | `true` | Post completed turns to the room |
| `TOLK_SOURCE_LANG` | `en` | Source language for optional Tolk live captions |
| `OUTLINE_QA_ENABLED` | `false` | Enable spoken-question answering and answer video |
| `OUTLINE_BASE_URL` | `https://outline.berget.cloud` | Outline base URL |
| `OUTLINE_API_KEY` | — | Dedicated read-only Outline token (required for Q&A) |
| `OUTLINE_COLLECTION_IDS` | — | Approved collection IDs, CSV (required for Q&A) |
| `OUTLINE_QA_MODEL` | `moonshotai/Kimi-K3` | Berget model used for grounded answers |
| `OUTLINE_SEARCH_LIMIT` | `3` | Maximum retrieved documents per answer |
| `OUTLINE_QA_QUEUE_SIZE` | `4` | Maximum queued questions per call |
| `OUTLINE_QA_DEDUP_SECONDS` | `60` | Duplicate-question suppression window |
| `POLL_INTERVAL` | `15` | Seconds between session polls |

## Deploy / Runbook (berget-internal)

GitOps via Flux. Manifests live in `k8s/app/{base,overlays/production}` in
this repo; the string constants routed from the infra repo
(`clusters/berget-internal/apps/meeting-transcriber/`, see `.github` + `k8s/`
template structure).

### 1. Create the bot Matrix user (one-time, engångs-ops)

Public registration is disabled and this stack authenticates via MAS, so the
user is created directly in the MAS database via `mas-cli` on the
berget-internal cluster:

```bash
export KUBECONFIG=~/.kube/config/berget-internal/kubeconfig
MAS_POD=element-matrix-authentication-service-<pod-id>   # kubectl get pods -n element

# `register-user` prompts for a password interactively — pipe a random
# throwaway password via stdin (bot auths via compatibility token anyway).
# (MAS pod is shell-less; mas-cli reads stdin directly.)
PW=$(openssl rand -hex 32)
printf '%s\n%s\n' "$PW" "$PW" | kubectl exec -i -n element \
  -c matrix-authentication-service "$MAS_POD" -- \
  mas-cli manage register-user -y -A -d "Transcriber" transcriber

# Mint a classic access token:
kubectl exec -n element -c matrix-authentication-service "$MAS_POD" -- \
  mas-cli manage issue-compatibility-token transcriber
# stdout: "Access token: mct_..." → save it for step 3
```

(`-y` = defaults, `-A` = no admin; config path resolves inside the pod.)

### 2. Create the Berget API key for the bot

In the console (or via Lago admin): create `sk_ber_...` on the internal
account used for infra services (same pattern as the tolk key).

### 3. Put credentials in OpenBao

```bash
export KUBECONFIG=~/.kube/config/berget-prod/kubeconfig
bao kv put secret/meeting-transcriber/app \
  MATRIX_ACCESS_TOKEN="mct_..." \
  BERGET_API_KEY="sk_ber_..."

# appRole per berget-internal pattern (roleId goes into k8s/vault-auth.yaml,
# secretId is seeded here):
bao write auth/approle/role/meeting-transcriber \
  token_policies=meeting-transcriber-secrets

bao policy write meeting-transcriber-secrets - <<EOF
path "secret/data/meeting-transcriber/app" { capabilities = ["read"] }
EOF

# Fetch role id → replace REPLACE_WITH_ROLE_ID in k8s/vault-auth.yaml:
bao read auth/approle/role/meeting-transcriber/role-id

# Seed the secretId secret on berget-internal:
export KUBECONFIG=~/.kube/config/berget-internal/kubeconfig
SID=$(KUBECONFIG=~/.kube/config/berget-prod/kubeconfig bao write -f -field=secret_id auth/approle/role/meeting-transcriber/secret-id)
kubectl -n meeting-transcriber create secret generic meeting-transcriber-approle-credentials \
  --from-literal=secretId="$SID"
```

(`k8s/namespace.yaml` creates the namespace before the secret is needed,
so the secret can also be applied after the first Flux sync.)

### 4. Wire into berget-internal (infra PR)

Copy `k8s/app/…` reference is already on GitHub via CI; infra-side files:
- `clusters/berget-internal/apps/meeting-transcriber/GitRepository.yaml`
- `clusters/berget-internal/apps/meeting-transcriber/flux-kustomization.yaml`
- `clusters/berget-internal/apps/meeting-transcriber/vault-auth.yaml` (with real roleId)

Point `./k8s/app/overlays/production` from this repo; `prune: true`.

### 5. Verify

```bash
flux get kustomizations -A | grep meeting-transcriber
kubectl -n meeting-transcriber logs deploy/meeting-transcriber -f
```

Trigger by inviting `@transcriber:berget.ai` to a room with an active call —
you should see `Transkribering aktiv` + per-speaker lines in the room.
