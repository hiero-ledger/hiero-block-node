# SPDX-License-Identifier: Apache-2.0
#
# Shared by solo-deploy-network.sh (static BNs) and solo-test-runner.sh (dynamically
# deployed BNs, e.g. archive-backfill's BN3) so the cloud-storage archive overlay is
# defined in exactly one place.

# Archive layout, single source of truth. The runner's key-format assertions read these
# too (assert_archive_contiguous derives the object-key segment width from the grouping
# level), so changing the level here cannot leave the assertions decoding the wrong number.
ARCHIVE_BUCKET="${ARCHIVE_BUCKET:-block-archive-tar}"
ARCHIVE_GROUPING_LEVEL="${ARCHIVE_GROUPING_LEVEL:-1}"
EXPANDED_BUCKET="${EXPANDED_BUCKET:-block-archive-expanded}"

# Generate a cloud-storage archive overlay pointing to the in-namespace RustFS service.
# Does NOT set plugins.names -- that comes from the plugin profile (plugin_profile:) applied alongside it.
# Requires NAMESPACE to be set by the caller.
function generate_s3_archive_overlay {
  local output_file="$1"
  local s3_service="rustfs-svc.${NAMESPACE}.svc.cluster.local"
  cat > "${output_file}" << EOF
blockNode:
  secretRef: "cloud-storage-creds"
  config:
    CLOUD_STORAGE_ARCHIVE_ENDPOINT_URL: "http://${s3_service}:9000"
    CLOUD_STORAGE_ARCHIVE_REGION_NAME: "us-east-1"
    CLOUD_STORAGE_ARCHIVE_BUCKET_NAME: "${ARCHIVE_BUCKET}"
    CLOUD_STORAGE_ARCHIVE_GROUPING_LEVEL: "${ARCHIVE_GROUPING_LEVEL}"
    CLOUD_STORAGE_ARCHIVE_STORAGE_CLASS: "STANDARD"
    CLOUD_STORAGE_EXPANDED_ENDPOINT_URL: "http://${s3_service}:9000"
    CLOUD_STORAGE_EXPANDED_REGION_NAME: "us-east-1"
    CLOUD_STORAGE_EXPANDED_BUCKET_NAME: "${EXPANDED_BUCKET}"
    CLOUD_STORAGE_EXPANDED_STORAGE_CLASS: "STANDARD"
    CLOUD_STORAGE_EXPANDED_OBJECT_KEY_PREFIX: ""
EOF
  echo "Generated cloud archive overlay (endpoint: http://${s3_service}:9000)"
}

# Generate a cloud-storage-download overlay pointing to the CN upload bucket on the
# in-namespace RustFS service. Does NOT set plugins.names, like the archive overlay.
# Requires NAMESPACE to be set by the caller.
function generate_s3_download_overlay {
  local output_file="$1" bucket="$2" prefix="$3" threshold="$4" poll_interval_ms="$5"
  local s3_service="rustfs-svc.${NAMESPACE}.svc.cluster.local"
  cat > "${output_file}" << EOF
blockNode:
  secretRef: "cloud-storage-creds"
  config:
    CLOUD_STORAGE_DOWNLOAD_ENDPOINT_URL: "http://${s3_service}:9000"
    CLOUD_STORAGE_DOWNLOAD_REGION_NAME: "us-east-1"
    CLOUD_STORAGE_DOWNLOAD_BUCKET_NAME: "${bucket}"
    CLOUD_STORAGE_DOWNLOAD_OBJECT_KEY_PREFIX: "${prefix}"
    CLOUD_STORAGE_DOWNLOAD_AHEAD_THRESHOLD_BLOCKS: "${threshold}"
    CLOUD_STORAGE_DOWNLOAD_POLL_INTERVAL_MS: "${poll_interval_ms}"
EOF
  echo "Generated cloud download overlay (bucket: ${bucket}, prefix: ${prefix})"
}
