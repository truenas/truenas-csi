#!/bin/bash
# push-chart.sh: push the packaged chart committed under charts/ for VERSION, a
# version ("1.4.0") or a release tag ("v1.4.0"), to oci://$REGISTRY/$OWNER/charts,
# logged in as REGISTRY_USER with the token in REGISTRY_TOKEN. The release-chart
# workflow runs it; REGISTRY, OWNER and REGISTRY_USER default to GHCR, the
# repository's owner and the actor that started the workflow.
set -euo pipefail

chart_name=truenas-csi
chart_dir=charts
release_version='^[0-9]+\.[0-9]+\.[0-9]+$'

registry=${REGISTRY:-ghcr.io}
owner=${OWNER:-${GITHUB_REPOSITORY_OWNER:-}}
user=${REGISTRY_USER:-${GITHUB_ACTOR:-}}

version=${VERSION:?VERSION is required}
version=${version#v}
if ! [[ $version =~ $release_version ]]; then
	echo "::error::$VERSION is not a release version such as 1.4.0" >&2
	exit 1
fi
chart=$chart_dir/$chart_name-$version.tgz
if [ ! -f "$chart" ]; then
	echo "::error::$chart is not committed: run make chart-package and commit the .tgz before tagging" >&2
	exit 1
fi
: "${owner:?OWNER or GITHUB_REPOSITORY_OWNER is required}"
: "${user:?REGISTRY_USER or GITHUB_ACTOR is required}"
: "${REGISTRY_TOKEN:?REGISTRY_TOKEN is required}"

printf '%s' "$REGISTRY_TOKEN" | helm registry login "$registry" --username "$user" --password-stdin
# OCI repository names are lower case.
helm push "$chart" "oci://$registry/${owner,,}/charts"
