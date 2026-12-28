#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# rebrand-test.sh — local-Kubernetes checks for a rebranded tree produced by
# rebrand-core.sh. Run it from (or --dir) the rebranded checkout.
#
# CRD checks (kubectl only), per CRD:
#   T1 rebranded CRD installs and reaches Established
#   T2 coexistence — the upstream (old-group) CRD can exist alongside it
#   T3 discovery lists the new group
#   T4 admission — a sample CR under <new-group>/<version> is accepted
#   T5 isolation — that CR is NOT visible under the old group
#   T6 schema parity — new CRD == old CRD after normalizing the group
# Chart check (helm only, no cluster):
#   T7 rendered RBAC + webhook rules reference the new group, never the old one
# Operator check (with --operator-image):
#   T8 the rebranded operator reconciles a FlinkDeployment: finalizer and child
#      owner-references carry the new group; its RBAC grants new group, not old
#
# USAGE
#   rebrand-test.sh --context CTX [options]
#     --context CTX          kube-context to use (required; must look local)
#     --config PATH          rebrand.conf (default: rebrand.conf next to this script)
#     --dir PATH             Rebranded checkout (default: git top-level of cwd)
#     --namespace NS         Test namespace (default: flink-rebrand-test)
#     --install-old          Also install the upstream CRDs (from git history) for T2/T5
#     --operator-image IMG   Run T8: helm-install the rebranded chart with IMG (already
#                            loaded into the cluster) and reconcile a sample deployment
#     --release NAME         Helm release name for T8 (default: flink-operator-acceldata)
#     --helm-arg ARG         Extra argument for the T8 helm install (repeatable), e.g.
#                            --helm-arg --set=imagePullSecrets[0].name=regcred
#                            --helm-arg --timeout=20m (later flags win over defaults)
#     --allow-any-context    Do not refuse non-local contexts
#     --cleanup              Remove everything this script created, then exit
#     -h, --help             Show help
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONFIG=""; DIR=""; CTX=""; NS="flink-rebrand-test"; INSTALL_OLD=0; IMAGE=""
RELEASE="flink-operator-acceldata"; ANY_CTX=0; CLEANUP=0; HELM_ARGS=()
OLD_GROUP=""; NEW_GROUP=""; PLURALS=(); PROTECT_LINE_PATTERNS=(); KEEP=()
OLD_MARK="flink-rebrand-test/installed-old"

info() { printf '\033[1m==>\033[0m %s\n' "$*"; }
log()  { printf '  %s\n' "$*"; }
pass() { printf '  \033[32m✓\033[0m %s\n' "$*"; }
failx(){ printf '  \033[31m✗\033[0m %s\n' "$*"; FAILED=$((FAILED+1)); }
skip() { printf '  \033[33m∼\033[0m %s (skipped: %s)\n' "$1" "$2"; }
die()  { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }
usage(){ sed -n '/^# rebrand-test.sh/,/^set -euo/p' "$0" | sed 's/^# \{0,1\}//; s/^#$//' | sed '$d'; }
FAILED=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --context)           CTX="${2:?}"; shift 2 ;;
    --config)            CONFIG="${2:?}"; shift 2 ;;
    --dir)               DIR="${2:?}"; shift 2 ;;
    --namespace)         NS="${2:?}"; shift 2 ;;
    --install-old)       INSTALL_OLD=1; shift ;;
    --operator-image)    IMAGE="${2:?}"; shift 2 ;;
    --release)           RELEASE="${2:?}"; shift 2 ;;
    --helm-arg)          HELM_ARGS+=("${2:?}"); shift 2 ;;
    --allow-any-context) ANY_CTX=1; shift ;;
    --cleanup)           CLEANUP=1; shift ;;
    -h|--help)           usage; exit 0 ;;
    *) die "unknown option: $1 (try --help)" ;;
  esac
done

command -v kubectl >/dev/null 2>&1 || die "kubectl is required"
[[ -n "$CONFIG" ]] || CONFIG="$SCRIPT_DIR/rebrand.conf"
[[ -f "$CONFIG" ]] || die "config not found: $CONFIG"
# shellcheck disable=SC1090
source "$CONFIG"
[[ -z "$DIR" ]] && DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$DIR"

# Never run against a shared/production cluster by accident.
[[ -n "$CTX" ]] || die "--context is required (e.g. --context kind-kind)"
case "$CTX" in
  kind-*|minikube|docker-desktop|k3d-*|rancher-desktop|orbstack|colima*) : ;;
  *) [[ "$ANY_CTX" == "1" ]] || die "context '$CTX' does not look local; pass --allow-any-context to override" ;;
esac
k() { kubectl --context "$CTX" "$@"; }
k version >/dev/null 2>&1 || die "cannot reach cluster for context '$CTX'"
info "context: $CTX   namespace: $NS   group: $OLD_GROUP -> $NEW_GROUP"

new_crd_file() { git ls-files "*/$1.$NEW_GROUP-v*.yml" | head -1; }
# Poll instead of `kubectl wait`, which errors out (rather than waiting) while a
# just-created CRD has no status.conditions yet.
established() {  # crd-name
  local _
  for _ in $(seq 1 60); do
    [[ "$(k get crd "$1" -o jsonpath='{.status.conditions[?(@.type=="Established")].status}' 2>/dev/null)" == "True" ]] && return 0
    sleep 1
  done
  return 1
}
# "<commit>:<path>" of the upstream CRD manifest, from the most recent commit that
# still had it (the rebranded branch is upstream REF + one commit, so HEAD~1).
old_crd_ref() {
  local c p
  for c in $(git rev-list -n 50 HEAD 2>/dev/null); do
    p="$(git ls-tree -r --name-only "$c" 2>/dev/null | grep -m1 "/$1\.$(printf '%s' "$OLD_GROUP" | sed 's/\./\\./g')-v[0-9]*\.yml$" || true)"
    [[ -n "$p" ]] && { printf '%s:%s' "$c" "$p"; return 0; }
  done
  return 1
}
# Print only the YAML documents of a given kind under the new apiVersion, without
# metadata.namespace (samples hardcode "default"/"flink"; we apply into $NS).
docs_of_kind() {  # kind file
  RB_KIND="$1" RB_GROUP="$NEW_GROUP" perl -e '
    local $/; my $all = <>;
    for my $d (split /^---\s*$/m, $all) {
      next unless $d =~ /^kind:\s*\Q$ENV{RB_KIND}\E\s*$/m && $d =~ /^apiVersion:\s*\Q$ENV{RB_GROUP}\E\//m;
      $d =~ s/^  namespace:.*\n//mg;
      print "---\n$d\n";
    }' "$2"
}
sample_for_kind() {  # kind
  local f dir
  for dir in examples e2e-tests/data; do
    for f in $(git ls-files "$dir/*.yaml"); do
      [[ -n "$(docs_of_kind "$1" "$f")" ]] && { printf '%s' "$f"; return 0; }
    done
  done
  return 1
}

# ------------------------------------------------------------------ cleanup
if [[ "$CLEANUP" == "1" ]]; then
  info "cleanup"
  # Delete our CRs while the operator can still run their finalizers, and strip the
  # finalizers of anything left; otherwise CRD deletion blocks forever.
  for p in "${PLURALS[@]}"; do
    k get crd "$p.$NEW_GROUP" >/dev/null 2>&1 && k -n "$NS" delete "$p.$NEW_GROUP" --all --wait=false >/dev/null 2>&1 || true
  done
  for p in "${PLURALS[@]}"; do
    k get crd "$p.$NEW_GROUP" >/dev/null 2>&1 || continue
    k -n "$NS" wait --for=delete "$p.$NEW_GROUP" --all --timeout=60s >/dev/null 2>&1 || true
    for r in $(k -n "$NS" get "$p.$NEW_GROUP" -o name 2>/dev/null); do
      k -n "$NS" patch "$r" --type=merge -p '{"metadata":{"finalizers":null}}' >/dev/null 2>&1 && log "removed finalizer from $r"
    done
  done
  command -v helm >/dev/null 2>&1 && helm --kube-context "$CTX" -n "$NS" uninstall "$RELEASE" >/dev/null 2>&1 && log "uninstalled release $RELEASE" || true
  for p in "${PLURALS[@]}"; do
    k get crd "$p.$NEW_GROUP" >/dev/null 2>&1 && k delete crd "$p.$NEW_GROUP" --timeout=120s >/dev/null && log "deleted crd $p.$NEW_GROUP"
  done
  for crd in $(k get crd -l "$OLD_MARK=true" -o name 2>/dev/null); do
    k delete "$crd" >/dev/null && log "deleted $crd (installed by --install-old)"
  done
  k delete ns "$NS" --ignore-not-found --wait=false >/dev/null
  info "cleanup done (pre-existing upstream CRDs left untouched)"
  exit 0
fi

if k get ns "$NS" -o jsonpath='{.status.phase}' 2>/dev/null | grep -q Terminating; then
  k wait --for=delete ns/"$NS" --timeout=120s >/dev/null 2>&1 || true
fi
k get ns "$NS" >/dev/null 2>&1 || k create ns "$NS" >/dev/null

# ================================================================== T1–T6 per CRD
for p in "${PLURALS[@]}"; do
  new_crd="$p.$NEW_GROUP"; old_crd="$p.$OLD_GROUP"
  echo; info "$old_crd -> $new_crd"
  f="$(new_crd_file "$p")"
  if [[ -z "$f" ]]; then
    if [[ -n "$(git ls-files "*/$old_crd-v*.yml")" ]]; then failx "$old_crd-v*.yml is not rebranded (run rebrand-core.sh first)"
    else skip "$new_crd" "not part of this release"; fi
    continue
  fi

  # T1 — server-side apply: the CRDs exceed the client-side last-applied annotation
  # limit. Retried because a freshly started apiserver can time out on ~600KB CRDs.
  err=""
  for _ in 1 2 3; do
    err="$(k apply --server-side --force-conflicts -f "$f" 2>&1 >/dev/null)" && break; sleep 5
  done
  if [[ -z "$err" ]] && established "$new_crd"; then
    pass "T1 CRD Established: $new_crd"
  else failx "T1 CRD not Established: $new_crd ($f) $err"; continue; fi

  # T3
  if k api-resources --api-group="$NEW_GROUP" -o name 2>/dev/null | grep -qx "$new_crd"; then
    pass "T3 discovery lists $new_crd"
  else failx "T3 $new_crd missing from api-resources"; fi

  # T2
  ref="$(old_crd_ref "$p" || true)"
  if [[ "$INSTALL_OLD" == "1" ]] && ! k get crd "$old_crd" >/dev/null 2>&1 && [[ -n "$ref" ]]; then
    git show "$ref" | k apply --server-side -f - >/dev/null 2>&1 && k label crd "$old_crd" "$OLD_MARK=true" --overwrite >/dev/null 2>&1 || true
    established "$old_crd" || true
  fi
  if k get crd "$old_crd" >/dev/null 2>&1; then
    pass "T2 coexistence: $new_crd and $old_crd both installed"
    have_old=1
  else skip "T2 coexistence" "$old_crd not installed (use --install-old)"; have_old=0; fi

  # T4 / T5
  kind="$(k get crd "$new_crd" -o jsonpath='{.spec.names.kind}')"
  if s="$(sample_for_kind "$kind")"; then
    if err="$(docs_of_kind "$kind" "$s" | k -n "$NS" apply -f - 2>&1 >/dev/null)"; then
      if [[ -n "$(k -n "$NS" get "$new_crd" -o name 2>/dev/null)" ]]; then
        pass "T4 admission: $kind from $s stored under $NEW_GROUP"
      else failx "T4 $kind not found under $NEW_GROUP after apply"; fi
      if [[ "$have_old" == "1" ]]; then
        if [[ -z "$(k -n "$NS" get "$old_crd" -o name 2>/dev/null)" ]]; then
          pass "T5 isolation: $kind invisible under $OLD_GROUP"
        else failx "T5 $kind visible under $OLD_GROUP"; fi
      else skip "T5 isolation" "old CRD not installed"; fi
    else failx "T4 apiserver rejected $kind from $s: $err"; fi
  else skip "T4/T5 admission" "no $kind sample under $NEW_GROUP in examples/ or e2e-tests/data/"; fi

  # T6
  if [[ -n "$ref" ]]; then
    if diff -q <(git show "$ref" | RB_G="$OLD_GROUP" perl -pe 's/\Q$ENV{RB_G}\E/GROUP/g') \
               <(RB_G="$NEW_GROUP" perl -pe 's/\Q$ENV{RB_G}\E/GROUP/g' "$f") >/dev/null; then
      pass "T6 schema parity: identical to upstream after group normalization"
    else failx "T6 $new_crd differs from upstream beyond the group (diff $ref $f)"; fi
  else skip "T6 parity" "upstream manifest not found in recent git history"; fi
done

# ================================================================== T7 rendered chart
echo; info "helm chart"
CHART="helm/flink-kubernetes-operator"
if command -v helm >/dev/null 2>&1 && [[ -d "$CHART" ]]; then
  rendered="$(helm template t7 "$CHART" --namespace "$NS" --set webhook.create=true 2>&1)" || { failx "T7 helm template failed: $rendered"; rendered=""; }
  if [[ -n "$rendered" ]]; then
    # Collect every apiGroups entry that names either group.
    groups="$(printf '%s\n' "$rendered" | RB_O="$OLD_GROUP" RB_N="$NEW_GROUP" perl -ne '
      print "$1\n" while /(?<![\w.])(\Q$ENV{RB_O}\E|\Q$ENV{RB_N}\E)(?=["\x27\]\s,]|$)/g' | sort | uniq -c)"
    if printf '%s' "$groups" | grep -q " $NEW_GROUP\$" && ! printf '%s' "$groups" | grep -q " $OLD_GROUP\$"; then
      pass "T7 RBAC + webhook rules use $NEW_GROUP only ($(printf '%s' "$groups" | awk '{print $1}') refs)"
    else failx "T7 rendered chart group refs: $(printf '%s' "$groups" | tr '\n' ' ')"; fi
  fi
else skip "T7 helm render" "helm or $CHART not found"; fi

# ================================================================== T8 operator reconcile
if [[ -n "$IMAGE" ]]; then
  echo; info "operator ($IMAGE) — release '$RELEASE' in '$NS'"
  command -v helm >/dev/null 2>&1 || die "helm is required for --operator-image"
  repo="${IMAGE%:*}"; tag="${IMAGE##*:}"
  # Distinct cluster-scoped names so this never collides with an upstream install.
  # The webhook needs cert-manager; T7 already proves its rules use the new group.
  helm --kube-context "$CTX" upgrade --install "$RELEASE" "$CHART" -n "$NS" --skip-crds --wait --timeout 5m \
    --set image.repository="$repo" --set image.tag="$tag" --set image.pullPolicy=Never \
    --set webhook.create=false \
    --set rbac.operatorRole.name="$RELEASE" --set rbac.operatorRoleBinding.name="$RELEASE-role-binding" \
    --set "watchNamespaces={$NS}" ${HELM_ARGS[@]+"${HELM_ARGS[@]}"} >/dev/null \
    && pass "T8 operator deployed and Available" || { failx "T8 helm install failed"; RELEASE=""; }

  if [[ -n "$RELEASE" ]]; then
    sa="$(k -n "$NS" get deploy -l app.kubernetes.io/name=flink-kubernetes-operator -o jsonpath='{.items[0].spec.template.spec.serviceAccountName}')"
    [[ "$(k auth can-i list "flinkdeployments.$NEW_GROUP" -n "$NS" --as="system:serviceaccount:$NS:$sa")" == "yes" ]] \
      && pass "T8 RBAC: $sa can list flinkdeployments.$NEW_GROUP" || failx "T8 RBAC: $sa cannot list flinkdeployments.$NEW_GROUP"
    [[ "$(k auth can-i list "flinkdeployments.$OLD_GROUP" -n "$NS" --as="system:serviceaccount:$NS:$sa" 2>/dev/null || true)" == "no" ]] \
      && pass "T8 RBAC: $sa cannot list flinkdeployments.$OLD_GROUP" || failx "T8 RBAC: $sa can still list flinkdeployments.$OLD_GROUP"

    name="rebrand-t8"
    docs_of_kind FlinkDeployment examples/basic.yaml | sed "s/^  name: .*/  name: $name/" | k -n "$NS" apply -f - >/dev/null
    owner=""; fin=""
    for _ in $(seq 1 60); do
      fin="$(k -n "$NS" get "flinkdeployments.$NEW_GROUP" "$name" -o jsonpath='{.metadata.finalizers[0]}' 2>/dev/null || true)"
      owner="$(k -n "$NS" get deploy "$name" -o jsonpath='{.metadata.ownerReferences[0].apiVersion}' 2>/dev/null || true)"
      [[ -n "$owner" && -n "$fin" ]] && break; sleep 5
    done
    [[ "$fin" == "flinkdeployments.$NEW_GROUP/finalizer" ]] && pass "T8 finalizer: $fin" || failx "T8 finalizer is '$fin'"
    [[ "$owner" == "$NEW_GROUP/"* ]] && pass "T8 JobManager Deployment owned by $owner" || failx "T8 JobManager owner apiVersion is '$owner'"
    state="$(k -n "$NS" get "flinkdeployments.$NEW_GROUP" "$name" -o jsonpath='{.status.lifecycleState}' 2>/dev/null || true)"
    [[ -n "$state" ]] && pass "T8 operator is reconciling (lifecycleState=$state)" || failx "T8 no status written by the operator"
    log "follow the job with: kubectl --context $CTX -n $NS get flinkdeployments.$NEW_GROUP -w"
  fi
fi

echo
if [[ "$FAILED" -eq 0 ]]; then
  info "ALL CHECKS PASSED"
  log "cleanup with: $0 --context $CTX --namespace $NS --cleanup"
else
  die "$FAILED check(s) failed"
fi
