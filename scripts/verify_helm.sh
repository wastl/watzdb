#!/bin/bash
set -e

CHART_DIR="/home/wastl/work/watzdb/charts/watzdb"

echo "Running Helm dry-run tests..."

# Test Cluster 1
echo "Verifying Cluster 1 configuration..."
helm template watzdb-c1 "${CHART_DIR}" --set clusterId=1 > cluster1.yaml
grep -q "watzdb-cluster-1" cluster1.yaml || (echo "Failed: clusterId 1 not found in paths"; exit 1)
grep -q "watzdb-c1-watzlet" cluster1.yaml || (echo "Failed: Resource names for cluster 1 incorrect"; exit 1)

# Test Cluster 2
echo "Verifying Cluster 2 configuration..."
helm template watzdb-c2 "${CHART_DIR}" --set clusterId=2 > cluster2.yaml
grep -q "watzdb-cluster-2" cluster2.yaml || (echo "Failed: clusterId 2 not found in paths"; exit 1)
grep -q "watzdb-c2-watzlet" cluster2.yaml || (echo "Failed: Resource names for cluster 2 incorrect"; exit 1)

# Test Cluster 3
echo "Verifying Cluster 3 configuration..."
helm template watzdb-c3 "${CHART_DIR}" --set clusterId=3 > cluster3.yaml
grep -q "watzdb-cluster-3" cluster3.yaml || (echo "Failed: clusterId 3 not found in paths"; exit 1)
grep -q "watzdb-c3-watzlet" cluster3.yaml || (echo "Failed: Resource names for cluster 3 incorrect"; exit 1)

# Check for potential naming conflicts between clusters in the same namespace (if they were rendered together)
# We use different release names and clusterIds, so names like 'watzdb-c1-watzlet' and 'watzdb-c2-watzlet' should be unique.

echo "All dry-run tests passed!"
rm cluster1.yaml cluster2.yaml cluster3.yaml
