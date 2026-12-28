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
# rebrand-core.sh — rebrand the Flink Kubernetes Operator CRD API group
# (flink.apache.org -> flink.acceldata.io by default, see rebrand.conf) on ANY
# upstream checkout, so the operator's CRDs can coexist with an upstream install
# in a shared cluster. Upstream code is never edited by hand: run this against a
# release and it produces the rebranded tree.
#
# WHY A TARGETED (NOT BLUNT) REPLACE
#   The group's single source of truth is CrdConstants.API_GROUP; the fabric8 CRD
#   generator, JOSDK (watches, finalizers, owner refs) and the webhook derive from
#   it. But "flink.apache.org" is ALSO the Apache Flink website/mailing-list domain
#   and a label-key prefix, so the engine only rewrites it where it is used as a
#   CRD group:
#     1. <plural>.<group>              CRD names + generated CRD file names
#     2. <group>/<version>             apiVersion
#     3. "<group>" '<group>' `<group>` quoted group (CrdConstants, webhook rules)
#     4. group: <group>  /  - <group>  CRD spec.group, RBAC apiGroups list items
#     5. <group>_<plural>.yaml         OLM bundle manifest names
#   and renames files whose name contains <plural>.<group>.
#
# USAGE
#   rebrand-core.sh [options]
#     --config PATH      rebrand.conf (default: rebrand.conf next to this script)
#     --dir PATH         Checkout to rebrand in place (default: git top-level of cwd)
#     --ref REF          Rebrand git REF (branch/tag/sha) into a NEW branch without
#                        touching the current checkout (uses a temporary worktree).
#                        The new branch = REF + one commit (transform + this tooling).
#     --branch           Create feature/rebrand-<current-branch> from HEAD, apply, commit
#     --branch-name NAME Override the generated branch name (with --ref or --branch)
#     --no-commit        Apply but do not commit (with --ref the worktree is kept)
#     --dry-run          Show every change and every kept occurrence; write nothing
#     --verify           Exit 1 unless the tree is fully rebranded (CI gate)
#     -h, --help         Show this help
#
# EXAMPLES
#   hack/rebrand-core.sh --ref release-1.16 --dry-run   # preview against a release
#   hack/rebrand-core.sh --ref release-1.16             # -> branch feature/rebrand-release-1-16
#   hack/rebrand-core.sh --ref release-1.17.0           # same, for any later release/tag
#   hack/rebrand-core.sh --dir /path/to/upstream        # CI: rebrand a fresh clone in place
#   hack/rebrand-core.sh --verify                       # on a rebranded tree
#
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# The tooling itself legitimately mentions the old group; it is never rewritten.
SELF_FILES=(rebrand-core.sh rebrand-test.sh rebrand.conf REBRAND.md)

CONFIG=""; DIR=""; REF=""; MODE="apply"; DO_BRANCH=0; BRANCH_NAME=""; DO_COMMIT=1
OLD_GROUP=""; NEW_GROUP=""; PLURALS=(); PROTECT_LINE_PATTERNS=(); KEEP=()

log()  { printf '  %s\n' "$*"; }
info() { printf '\033[1m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[33mwarning:\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[31merror:\033[0m %s\n' "$*" >&2; exit 1; }
usage() { sed -n '/^# rebrand-core.sh/,/^set -euo/p' "$0" | sed 's/^# \{0,1\}//; s/^#$//' | sed '$d'; }
normalize() { printf '%s' "$1" | tr '[:upper:]' '[:lower:]' | sed -E 's#[^a-z0-9]+#-#g; s#^-+##; s#-+$##'; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)      CONFIG="${2:?}"; shift 2 ;;
    --dir)         DIR="${2:?}"; shift 2 ;;
    --ref)         REF="${2:?}"; shift 2 ;;
    --branch)      DO_BRANCH=1; shift ;;
    --branch-name) BRANCH_NAME="${2:?}"; shift 2 ;;
    --no-commit)   DO_COMMIT=0; shift ;;
    --dry-run)     MODE="dry-run"; shift ;;
    --verify)      MODE="verify"; shift ;;
    -h|--help)     usage; exit 0 ;;
    *) die "unknown option: $1 (try --help)" ;;
  esac
done

command -v perl >/dev/null 2>&1 || die "perl is required"
command -v git  >/dev/null 2>&1 || die "git is required"
[[ -n "$REF" && "$DO_BRANCH" == "1" ]] && die "--ref and --branch are mutually exclusive"

# ------------------------------------------------------------------ config
[[ -n "$CONFIG" ]] || CONFIG="$SCRIPT_DIR/rebrand.conf"
[[ -f "$CONFIG" ]] || die "config not found: $CONFIG"
CONFIG="$(cd "$(dirname "$CONFIG")" && pwd)/$(basename "$CONFIG")"
# shellcheck disable=SC1090
source "$CONFIG"
dns_re='^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$'
[[ "$OLD_GROUP" =~ $dns_re ]] || die "OLD_GROUP '$OLD_GROUP' is not a DNS subdomain"
[[ "$NEW_GROUP" =~ $dns_re ]] || die "NEW_GROUP '$NEW_GROUP' is not a DNS subdomain"
[[ "$OLD_GROUP" != "$NEW_GROUP" ]] || die "OLD_GROUP and NEW_GROUP are identical"

# ------------------------------------------------------------------ perl engine
# RB_MODE=count|apply: args are files; prints "<n>\t<file>" per changed file.
# RB_MODE=kept:        args are files; prints "<file>:<line>: <text>" for lines that
#                      still contain OLD after the rules (i.e. deliberately kept).
# RB_MODE=rename:      args are paths; prints "<old>\t<new>" for renamed basenames.
PERL_ENGINE='
use strict; use warnings;
my $o  = quotemeta $ENV{RB_OLD};
my $n  = $ENV{RB_NEW};
my $pl = join "|", map { quotemeta } split /\s+/, $ENV{RB_PLURALS};
my @protect = map { qr/$_/ } grep { length } split /\n/, ($ENV{RB_PROTECT} // "");
my $mode = $ENV{RB_MODE};
my $lb = qr{(?<![A-Za-z0-9.\-/\@])};   # not inside a longer host, path or e-mail
my $rb = qr{(?![A-Za-z0-9_])};

sub rebrand {
  my ($l) = @_; my $c = 0;
  $c += ($l =~ s{(?<![A-Za-z0-9.\-])((?:$pl))\.$o$rb}{$1.$n}g)               || 0; # 1
  $c += ($l =~ s{$lb$o/(v[0-9]+(?:alpha[0-9]+|beta[0-9]+)?)$rb}{$n/$1}g)     || 0; # 2
  $c += ($l =~ s{(["\x27`])$o\1}{$1$n$1}g)                                   || 0; # 3
  $c += ($l =~ s{^(\s*(?:-|group:|apiGroup:)\s*)$o(?=\s*\z)}{$1$n})          || 0; # 4
  $c += ($l =~ s{$lb${o}_((?:$pl))(?=\.ya?ml)}{${n}_$1}g)                    || 0; # 5
  return ($l, $c);
}

if ($mode eq "rename") {
  for my $p (@ARGV) {
    my ($d, $b) = $p =~ m{^(.*/)?([^/]+)$};
    my ($nb) = rebrand($b);
    print(($d // ""), $b, "\t", ($d // ""), $nb, "\n") if $nb ne $b;
  }
  exit 0;
}
for my $f (@ARGV) {
  open(my $in, "<:raw", $f) or die "read $f: $!";
  my @lines = <$in>; close $in;
  my $total = 0; my $ln = 0;
  for my $l (@lines) {
    $ln++;
    my $protected = grep { $l =~ $_ } @protect;
    unless ($protected) { my ($new, $c) = rebrand($l); $total += $c; $l = $new; }
    if ($mode eq "kept" && $l =~ /$o/) {
      (my $t = $l) =~ s/^\s+|\s+\z//g;
      print "$f:$ln: ", ($protected ? "[protected] " : ""), "$t\n";
    }
  }
  next unless $total && $mode ne "kept";
  print "$total\t$f\n";
  if ($mode eq "apply") { open(my $out, ">:raw", $f) or die "write $f: $!"; print $out @lines; close $out; }
}
'
engine() {  # mode args...
  local mode="$1"; shift
  [[ $# -gt 0 ]] || return 0
  RB_MODE="$mode" RB_OLD="$OLD_GROUP" RB_NEW="$NEW_GROUP" RB_PLURALS="${PLURALS[*]}" \
    RB_PROTECT="$(printf '%s\n' ${PROTECT_LINE_PATTERNS[@]+"${PROTECT_LINE_PATTERNS[@]}"})" \
    perl -e "$PERL_ENGINE" "$@"
}
read_into() {  # array_name < stream   (bash 3.2: no mapfile)
  local __n="$1" __l; eval "$__n=()"
  while IFS= read -r __l; do [[ -n "$__l" ]] && eval "$__n+=(\"\$__l\")"; done
}

# ------------------------------------------------------------------ tree helpers (operate on cwd)
# Tracked text files containing the old group, minus the tooling itself.
candidate_files() {
  local excl=() s; for s in "${SELF_FILES[@]}"; do excl+=(":(exclude)hack/$s"); done
  git grep -I -l -F -e "$OLD_GROUP" -- . "${excl[@]}" 2>/dev/null || true
}
# Tracked paths whose file name embeds the old group.
candidate_renames() {
  git ls-files | grep -F "$OLD_GROUP" | grep -v '^hack/' || true
}
# The CRDs of THIS release are the generated manifests in helm/*/crds (under either
# group), so a CRD added or absent in some release needs no edit to rebrand.conf.
detect_plurals() {
  local present p k known re
  re="$(printf '%s|%s' "$OLD_GROUP" "$NEW_GROUP" | sed 's/\./\\./g')"
  present="$(git ls-files 'helm/*/crds/*' | sed -n -E "s#.*/([a-z0-9]+)\.($re)-v[0-9]+\.yml\$#\1#p" | sort -u)"
  [[ -n "$present" ]] || die "no CRD manifests named <plural>.<group>-v*.yml under helm/*/crds"
  for p in $present; do
    known=0; for k in ${PLURALS[@]+"${PLURALS[@]}"}; do [[ "$k" == "$p" ]] && known=1; done
    [[ "$known" == "1" ]] || warn "CRD '$p' is not listed in PLURALS (new upstream CRD?) — rebranding it too"
  done
  for k in ${PLURALS[@]+"${PLURALS[@]}"}; do
    [[ " $(echo $present) " == *" $k "* ]] || log "note: CRD '$k' is not part of this release"
  done
  PLURALS=(); for p in $present; do PLURALS+=("$p"); done
}

do_dry_run() {
  local files=() renames=() total=0 n f
  read_into files < <(candidate_files)
  info "rewrites ('$OLD_GROUP' -> '$NEW_GROUP' where used as the CRD group)"
  while IFS=$'\t' read -r n f; do
    [[ -n "$f" ]] || continue; printf '    %-4s %s\n' "$n" "$f"; total=$((total + n))
  done < <(engine count ${files[@]+"${files[@]}"})
  read_into renames < <(candidate_renames)
  info "renames"
  engine rename ${renames[@]+"${renames[@]}"} | while IFS=$'\t' read -r a b; do log "$a -> $b"; done
  info "kept (not the CRD group — review these)"
  engine kept ${files[@]+"${files[@]}"} | sed 's/^/    /' | cut -c1-200
  info "dry-run complete — $total replacement(s); nothing written"
}

do_apply() {
  local files=() renames=() n f a b
  read_into files < <(candidate_files)
  local changed=0
  while IFS=$'\t' read -r n f; do
    [[ -n "$f" ]] && changed=$((changed + 1))
  done < <(engine apply ${files[@]+"${files[@]}"})
  info "rewrote $changed file(s)"
  read_into renames < <(candidate_renames)
  while IFS=$'\t' read -r a b; do
    [[ -n "$b" ]] || continue
    info "rename $a -> $b"
    git mv -f "$a" "$b"
  done < <(engine rename ${renames[@]+"${renames[@]}"})
  verify_tree || die "rebrand incomplete (see above)"
}

verify_tree() {
  local rc=0 files=() left renames=() p
  read_into files < <(candidate_files)
  left="$(engine count ${files[@]+"${files[@]}"})"
  if [[ -n "$left" ]]; then warn "CRD-group references still pointing at '$OLD_GROUP':"; printf '%s\n' "$left" | sed 's/^/    /' >&2; rc=1; fi
  read_into renames < <(candidate_renames)
  left="$(engine rename ${renames[@]+"${renames[@]}"})"
  if [[ -n "$left" ]]; then warn "files still named for '$OLD_GROUP':"; printf '%s\n' "$left" | sed 's/^/    /' >&2; rc=1; fi
  if ! git grep -q -F -e "\"$NEW_GROUP\"" -- '*.java'; then warn "no Java source of truth contains \"$NEW_GROUP\" (CrdConstants.API_GROUP)"; rc=1; fi
  for p in "${PLURALS[@]}"; do
    [[ -n "$(git ls-files "*/$p.$NEW_GROUP-v*.yml")" ]] || { warn "no CRD manifest named $p.$NEW_GROUP-v*.yml"; rc=1; }
  done
  return $rc
}

commit_tree() {  # source-description
  local id=() crds="" p
  for p in "${PLURALS[@]}"; do crds+="${crds:+, }$p.$NEW_GROUP"; done
  git config user.email >/dev/null 2>&1 || id=(-c user.name="rebrand" -c user.email="rebrand@localhost")
  git add -u
  [[ -d hack ]] && git add hack
  git ${id[@]+"${id[@]}"} commit -q -m "[acceldata][rebrand] Rebrand CRD API group $OLD_GROUP -> $NEW_GROUP

Generated by hack/rebrand-core.sh from $1.
Do not edit by hand: re-run the script against the next upstream release.

CRDs: $crds"
  info "committed: $(git log --oneline -1)"
}

summary() {
  info "operator CRD rebrand"
  log "group     : $OLD_GROUP  ->  $NEW_GROUP"
  log "CRDs      : ${PLURALS[*]}"
  log "config    : $CONFIG"
  log "mode      : $MODE"
  local k; for k in ${KEEP[@]+"${KEEP[@]}"}; do log "kept      : $k"; done
  echo
}

next_steps() {  # [where]
  cat <<EOF

Next steps (${1:-in $(pwd)}):
  * Prove zero drift — the build regenerates the CRDs from CrdConstants.API_GROUP:
      mvn clean install -DskipTests -T1C && git status --short     # expect: no changes
  * Local-cluster CRD checks:   hack/rebrand-test.sh --context kind-<cluster> --install-old
  * CI gate:                    hack/rebrand-core.sh --verify
EOF
}

# ================================================================== --ref: new branch from any REF
if [[ -n "$REF" ]]; then
  [[ -z "$DIR" ]] && DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
  cd "$DIR"
  src_sha="$(git rev-parse --verify --quiet "$REF^{commit}")" || die "unknown git ref: $REF (fetch it first?)"
  short="$(git rev-parse --short "$src_sha")"
  wt="$(mktemp -d "${TMPDIR:-/tmp}/flink-rebrand.XXXXXX")"
  if [[ "$MODE" != "apply" ]]; then
    git worktree add -q --detach "$wt" "$src_sha"
    trap 'git -C "$DIR" worktree remove --force "$wt" >/dev/null 2>&1 || true; rm -rf "$wt"' EXIT
    cd "$wt"; detect_plurals; summary
    log "source    : $REF ($short)"; echo
    if [[ "$MODE" == "dry-run" ]]; then do_dry_run; else verify_tree && info "verify OK — $REF is fully rebranded" || die "verify FAILED for $REF"; fi
    exit 0
  fi
  target="${BRANCH_NAME:-feature/rebrand-$(normalize "$REF")}"
  git show-ref --verify --quiet "refs/heads/$target" && die "branch '$target' already exists — delete it or pass --branch-name"
  git worktree add -q -b "$target" "$wt" "$src_sha"
  # On failure drop the half-made branch; on success keep only the branch (or, with
  # --no-commit, the worktree too so the uncommitted result can be inspected).
  cleanup_ref() {
    local rc=$?
    if [[ $rc -ne 0 || "$DO_COMMIT" == "1" ]]; then
      git -C "$DIR" worktree remove --force "$wt" >/dev/null 2>&1 || true; rm -rf "$wt"
    fi
    [[ $rc -eq 0 ]] || git -C "$DIR" branch -D "$target" >/dev/null 2>&1 || true
  }
  trap cleanup_ref EXIT
  cd "$wt"
  detect_plurals; summary
  log "source    : $REF ($short)"
  log "branch    : $target"; echo
  # Ship the tooling with the rebranded branch so --verify / rebrand-test.sh work there.
  mkdir -p hack
  for s in rebrand-core.sh rebrand-test.sh REBRAND.md; do
    [[ -f "$SCRIPT_DIR/$s" ]] && cp -p "$SCRIPT_DIR/$s" "hack/$s"
  done
  cp -p "$CONFIG" hack/rebrand.conf
  do_apply
  info "rebrand complete"
  if [[ "$DO_COMMIT" == "1" ]]; then
    commit_tree "$REF ($short)"
    info "branch '$target' is ready: git checkout $target"
    next_steps "after: git checkout $target"
  else
    info "not committed; worktree kept at $wt (branch '$target')"
    next_steps
  fi
  exit 0
fi

# ================================================================== in place on --dir / cwd
[[ -z "$DIR" ]] && DIR="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
cd "$DIR"
git rev-parse --is-inside-work-tree >/dev/null 2>&1 || die "'$DIR' is not a git checkout"
detect_plurals; summary

case "$MODE" in
  dry-run) do_dry_run; exit 0 ;;
  verify)  verify_tree && { info "verify OK — fully rebranded"; exit 0; } || die "verify FAILED" ;;
esac

if [[ "$DO_BRANCH" == "1" ]]; then
  [[ -z "$(git status --porcelain --untracked-files=no)" ]] || die "--branch needs a clean working tree"
  src="$(git rev-parse --abbrev-ref HEAD)"
  [[ "$src" != "HEAD" || -n "$BRANCH_NAME" ]] || die "detached HEAD; pass --branch-name"
  target="${BRANCH_NAME:-feature/rebrand-$(normalize "$src")}"
  git show-ref --verify --quiet "refs/heads/$target" && die "branch '$target' already exists — delete it or pass --branch-name"
  info "creating branch '$target' from '$src'"
  git checkout -q -b "$target"
fi
do_apply
info "rebrand complete"
[[ "$DO_BRANCH" == "1" && "$DO_COMMIT" == "1" ]] && commit_tree "${src:-HEAD} ($(git rev-parse --short HEAD))"
next_steps
