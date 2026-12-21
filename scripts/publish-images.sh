#!/usr/bin/env bash
# Copyright e2bgateway
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Build and publish the five agent-operator container images
# (agent-operator, mock-runtime, agent-toolserver, agent-event-api,
# agent-harness).
# Used by .github/workflows/publish.yaml; registry auth must already be
# configured (docker login) before invoking this script.
#
# Environment:
#   IMAGE_REGISTRY  registry host (default: ghcr.io)
#   IMAGE_ORG       registry org/owner (default: e2bgateway)
#   IMAGE_TAG       tag to publish (required, e.g. 0.2.0 or sha-abc1234)
#   PUSH_LATEST     "true" to also tag+push :latest (default: false)
#   DIGEST_FILE     file receiving one pushed digest ref per line
#                   (default: image-digests.txt; consumed by cosign sign)
#
# Digest capture: after `docker push`, docker records the repository digest
# in the local image's RepoDigests. We read it back with `docker inspect`
# and filter by repository prefix (robust even if the image also carries
# digests from other registries) instead of parsing push stdout.
set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE_REGISTRY="${IMAGE_REGISTRY:-ghcr.io}"
IMAGE_ORG="${IMAGE_ORG:-e2bgateway}"
IMAGE_TAG="${IMAGE_TAG:?IMAGE_TAG is required (e.g. 0.2.0 or sha-abc1234)}"
PUSH_LATEST="${PUSH_LATEST:-false}"
DIGEST_FILE="${DIGEST_FILE:-image-digests.txt}"

case "$PUSH_LATEST" in
  true|false) ;;
  *) echo "PUSH_LATEST must be true or false, got: $PUSH_LATEST" >&2; exit 1 ;;
esac

# Keep in sync with Makefile image-build.
IMAGES=(agent-operator mock-runtime agent-toolserver agent-event-api agent-harness)

make image-build

: > "$DIGEST_FILE"
declare -a summary_refs=()
declare -a summary_digests=()

for name in "${IMAGES[@]}"; do
  repo="${IMAGE_REGISTRY}/${IMAGE_ORG}/${name}"
  ref="${repo}:${IMAGE_TAG}"

  docker tag "${name}:dev" "$ref"
  docker push "$ref"

  # `|| true` keeps a grep no-match from tripping set -e/pipefail inside the
  # substitution, so the friendly empty-digest error below fires instead.
  digest_ref="$(docker inspect --format='{{range .RepoDigests}}{{println .}}{{end}}' "$ref" \
    | grep "^${repo}@" | head -n1 || true)"
  if [[ -z "$digest_ref" ]]; then
    echo "ERROR: no repo digest recorded for $ref after push" >&2
    exit 1
  fi
  echo "$digest_ref" >> "$DIGEST_FILE"
  summary_refs+=("$ref")
  summary_digests+=("${digest_ref#*@}")

  if [[ "$PUSH_LATEST" == "true" ]]; then
    # :latest points at the same manifest digest as :$IMAGE_TAG, so the
    # digest ref above already covers it for cosign signing.
    docker tag "${name}:dev" "${repo}:latest"
    docker push "${repo}:latest"
    summary_refs+=("${repo}:latest")
    summary_digests+=("(same digest)")
  fi
done

echo
echo "Pushed image summary:"
printf '%-55s %s\n' "REF" "DIGEST"
for i in "${!summary_refs[@]}"; do
  printf '%-55s %s\n' "${summary_refs[$i]}" "${summary_digests[$i]}"
done

# Surface the same table in the GitHub Actions step summary when running in CI.
if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
  {
    echo "### Pushed images (tag \`${IMAGE_TAG}\`, latest=${PUSH_LATEST})"
    echo
    echo "| Ref | Digest |"
    echo "| --- | --- |"
    for i in "${!summary_refs[@]}"; do
      echo "| \`${summary_refs[$i]}\` | \`${summary_digests[$i]}\` |"
    done
  } >> "$GITHUB_STEP_SUMMARY"
fi
