#!/usr/bin/env bash
# Idempotent deployment for one EC2 instance (Amazon Linux 2023, t3.medium or t3.small)
# in AWS Academy Learner Lab (design section 14). Safe to run again at any
# time, e.g. after the lab sandbox was reset or to deploy a newer commit.
#
#   sudo bash deploy/setup-ec2.sh                     # from a checkout or an scp'd copy
#   curl ... | sudo GITHUB_TOKEN=... bash             # or as EC2 user data (runs as root)
#
# Steps (each one is skipped when already done):
#   1. dnf: docker, git, jq
#   2. Docker Compose and Buildx CLI plugins (pinned versions, SHA-256 checked)
#   3. docker service enabled and started; APP_USER added to the docker group
#   4. swap file (Kafka + Jaeger + two Node.js services + image builds on 4 GB RAM)
#   5. repository: clone, or fetch and reset to REPO_REF; a copy without .git is used as is
#   6. infra/.env from infra/.env.example, with DEPLOYMENT_ENV=aws
#   7. docker compose --profile app up -d --build
#   8. wait for GET /healthz on the Order Service
#
# Environment variables (all optional):
#   REPO_URL          https://github.com/wisamWR/ppls-observability-tracing.git
#   REPO_REF          main            branch or tag to deploy
#   APP_DIR           /opt/ppls-observability-tracing
#   APP_USER          ec2-user        owner of APP_DIR, added to the docker group
#   GITHUB_TOKEN      (none)          read-only token for a private repository; passed to
#                                     git through the environment only, never written to disk
#   SKIP_GIT_UPDATE   0               1 = do not fetch/reset an existing checkout
#   SWAP_SIZE_MB      2048            0 = no swap file
#   HEALTH_TIMEOUT_S  300

set -Eeuo pipefail

REPO_URL="${REPO_URL:-https://github.com/wisamWR/ppls-observability-tracing.git}"
REPO_REF="${REPO_REF:-main}"
APP_DIR="${APP_DIR:-/opt/ppls-observability-tracing}"
APP_USER="${APP_USER:-ec2-user}"
SKIP_GIT_UPDATE="${SKIP_GIT_UPDATE:-0}"
SWAP_SIZE_MB="${SWAP_SIZE_MB:-2048}"
HEALTH_TIMEOUT_S="${HEALTH_TIMEOUT_S:-300}"

COMPOSE_VERSION="v5.8.1"
BUILDX_VERSION="v0.39.1"
PLUGIN_DIR="/usr/local/lib/docker/cli-plugins"
COMPOSE_FILE="infra/docker-compose.yml"

log() { printf '[setup-ec2] %s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*"; }
warn() { log "WARNING: $*" >&2; }
die() { log "ERROR: $*" >&2; exit 1; }
trap 'die "failed at line $LINENO: $BASH_COMMAND"' ERR

# --- 0. root and platform ---------------------------------------------------------

if [[ $EUID -ne 0 ]]; then
  exec sudo --preserve-env=REPO_URL,REPO_REF,APP_DIR,APP_USER,GITHUB_TOKEN,SKIP_GIT_UPDATE,SWAP_SIZE_MB,HEALTH_TIMEOUT_S \
    bash "$0" "$@"
fi

if ! grep -q '^ID="amzn"' /etc/os-release || ! grep -q '^VERSION_ID="2023"' /etc/os-release; then
  warn "this script targets Amazon Linux 2023; continuing anyway"
fi

case "$(uname -m)" in
  x86_64)
    COMPOSE_ASSET="docker-compose-linux-x86_64"
    COMPOSE_SHA256="cf2713394ca63900da5d00e0be12045634cea93a504e1ab2f2ae24eed7f2d359"
    BUILDX_ASSET="buildx-${BUILDX_VERSION}.linux-amd64"
    BUILDX_SHA256="903090816da68f8bc1a2ff5346dd163a5adacfce4548d003c75df42cd47a9bf4"
    ;;
  aarch64)
    COMPOSE_ASSET="docker-compose-linux-aarch64"
    COMPOSE_SHA256="e169103deb35aa6633a78eca0a2a0658275d573dd689a33c839c71badfa00cce"
    BUILDX_ASSET="buildx-${BUILDX_VERSION}.linux-arm64"
    BUILDX_SHA256="05c88e0f9152825e609a1cdb391faf14d5f94d23d071eaecb87bae69d98da8b8"
    ;;
  *) die "unsupported architecture $(uname -m)" ;;
esac

# --- 1. packages ---------------------------------------------------------------------

missing=()
for pkg in docker git jq; do
  rpm -q "$pkg" >/dev/null 2>&1 || missing+=("$pkg")
done
if ((${#missing[@]} > 0)); then
  log "installing packages: ${missing[*]}"
  dnf install -y -q "${missing[@]}"
else
  log "packages already installed: docker git jq"
fi

# --- 2. CLI plugins ------------------------------------------------------------------

install_plugin() { # name url sha256
  local name=$1 url=$2 sha256=$3 target="$PLUGIN_DIR/$1" tmp
  if [[ -x $target ]] && echo "$sha256  $target" | sha256sum --check --status; then
    log "$name already installed"
    return
  fi
  log "installing $name from $url"
  mkdir -p "$PLUGIN_DIR"
  tmp=$(mktemp)
  curl -fsSL --retry 3 -o "$tmp" "$url"
  if ! echo "$sha256  $tmp" | sha256sum --check --status; then
    rm -f "$tmp"
    die "checksum mismatch for $name"
  fi
  install -m 0755 "$tmp" "$target"
  rm -f "$tmp"
}

install_plugin docker-compose \
  "https://github.com/docker/compose/releases/download/${COMPOSE_VERSION}/${COMPOSE_ASSET}" "$COMPOSE_SHA256"
install_plugin docker-buildx \
  "https://github.com/docker/buildx/releases/download/${BUILDX_VERSION}/${BUILDX_ASSET}" "$BUILDX_SHA256"

# --- 3. docker service -----------------------------------------------------------------

if docker info >/dev/null 2>&1; then
  log "docker daemon already running"
else
  log "enabling and starting docker"
  systemctl enable --now docker
  for _ in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 1; done
  docker info >/dev/null 2>&1 || die "docker daemon did not start"
fi
if systemctl list-unit-files docker.service >/dev/null 2>&1; then
  systemctl is-enabled --quiet docker 2>/dev/null || systemctl enable docker
fi
log "$(docker compose version), $(docker buildx version | cut -d' ' -f1-2)"

if id "$APP_USER" >/dev/null 2>&1; then
  if id -nG "$APP_USER" | tr ' ' '\n' | grep -qx docker; then
    log "$APP_USER already in the docker group"
  else
    usermod -aG docker "$APP_USER"
    log "added $APP_USER to the docker group (takes effect at the next login)"
  fi
fi

# --- 4. swap ------------------------------------------------------------------------------

if ((SWAP_SIZE_MB > 0)); then
  if swapon --show=NAME --noheadings | grep -q .; then
    log "swap already active: $(swapon --show=NAME,SIZE --noheadings | tr -s ' ' | paste -sd ',')"
  else
    if [[ ! -f /swapfile ]]; then
      log "creating ${SWAP_SIZE_MB} MB swap file"
      dd if=/dev/zero of=/swapfile bs=1M count="$SWAP_SIZE_MB" status=none
      chmod 600 /swapfile
      mkswap /swapfile >/dev/null
    fi
    if swapon /swapfile 2>/dev/null; then
      grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap defaults 0 0' >>/etc/fstab
      log "swap enabled"
    else
      warn "could not enable /swapfile (continuing without swap)"
    fi
  fi
fi

# --- 5. repository ---------------------------------------------------------------------

# The token (if any) and safe.directory are given to git through GIT_CONFIG_*
# variables, so they never appear in .git/config or on the command line.
git_env=(GIT_TERMINAL_PROMPT=0 GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$APP_DIR")
if [[ -n ${GITHUB_TOKEN:-} ]]; then
  auth=$(printf 'x-access-token:%s' "$GITHUB_TOKEN" | base64 -w0)
  git_env=(GIT_TERMINAL_PROMPT=0 GIT_CONFIG_COUNT=2
    GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0="$APP_DIR"
    GIT_CONFIG_KEY_1=http.https://github.com/.extraheader GIT_CONFIG_VALUE_1="AUTHORIZATION: basic $auth")
fi
run_git() { env "${git_env[@]}" git "$@"; }

if [[ -d $APP_DIR/.git ]]; then
  if [[ $SKIP_GIT_UPDATE == 1 ]]; then
    log "using existing checkout at $APP_DIR (SKIP_GIT_UPDATE=1)"
  else
    log "updating $APP_DIR to origin/$REPO_REF"
    run_git -C "$APP_DIR" fetch --depth 1 origin "$REPO_REF"
    run_git -C "$APP_DIR" reset --hard FETCH_HEAD
  fi
elif [[ -f $APP_DIR/$COMPOSE_FILE ]]; then
  log "using copy without .git at $APP_DIR"
else
  log "cloning $REPO_URL ($REPO_REF) into $APP_DIR"
  mkdir -p "$(dirname "$APP_DIR")"
  if ! run_git clone --depth 1 --branch "$REPO_REF" "$REPO_URL" "$APP_DIR"; then
    die "git clone failed; the repository is private: set GITHUB_TOKEN or copy the repository to $APP_DIR"
  fi
fi
if id "$APP_USER" >/dev/null 2>&1; then chown -R "$APP_USER:" "$APP_DIR"; fi
cd "$APP_DIR"
log "deploying commit $(run_git rev-parse --short HEAD 2>/dev/null || echo '(no git metadata)')"

# --- 6. infra/.env -------------------------------------------------------------------------

if [[ ! -f infra/.env ]]; then
  cp infra/.env.example infra/.env
  log "created infra/.env from infra/.env.example"
fi
if grep -q '^DEPLOYMENT_ENV=' infra/.env; then
  sed -i 's/^DEPLOYMENT_ENV=.*/DEPLOYMENT_ENV=aws/' infra/.env
else
  echo 'DEPLOYMENT_ENV=aws' >>infra/.env
fi
if id "$APP_USER" >/dev/null 2>&1; then chown "$APP_USER:" infra/.env; fi
log "infra/.env: $(grep -E '^(DEPLOYMENT_ENV|FAILURE_RATE)=' infra/.env | paste -sd ' ')"

# --- 7. containers ----------------------------------------------------------------------------

log "docker compose --profile app up -d --build (first build takes a few minutes)"
docker compose -f "$COMPOSE_FILE" --profile app up -d --build --remove-orphans

# --- 8. health -----------------------------------------------------------------------------------

log "waiting for the Order Service (timeout ${HEALTH_TIMEOUT_S}s)"
deadline=$((SECONDS + HEALTH_TIMEOUT_S))
until curl -fs -o /dev/null http://localhost:5000/healthz; do
  ((SECONDS < deadline)) || {
    docker compose -f "$COMPOSE_FILE" --profile app ps -a
    die "Order Service did not become healthy"
  }
  sleep 3
done
docker compose -f "$COMPOSE_FILE" --profile app ps --format 'table {{.Service}}\t{{.Status}}'

# Public IP from the instance metadata service (IMDSv2); empty outside EC2.
token=$(curl -fsS -m 2 -X PUT http://169.254.169.254/latest/api/token \
  -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' 2>/dev/null || true)
public_ip=""
if [[ -n $token ]]; then
  public_ip=$(curl -fsS -m 2 -H "X-aws-ec2-metadata-token: $token" \
    http://169.254.169.254/latest/meta-data/public-ipv4 2>/dev/null || true)
fi
host=${public_ip:-<public-ip>}

log "deployment ready"
cat <<EOF

  Order Service : http://${host}:5000/orders   (health: /healthz)
  Jaeger UI     : http://${host}:16686
  Verify A + E  : bash ${APP_DIR}/deploy/verify-ec2.sh
  Logs          : cd ${APP_DIR} && docker compose -f ${COMPOSE_FILE} logs -f notification-service

EOF
