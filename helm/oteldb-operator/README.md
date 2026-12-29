# oteldb operator Helm chart

Install one controller per cluster. It watches `OtelDBCluster` resources in all namespaces.
The chart includes the CRD, service account, RBAC, leader election and authenticated HTTPS
metrics. The default operator image is `ghcr.io/oteldb/operator:sha-7d07c79`, which defaults
to oteldb `v0.56.0` for managed clusters.

```sh
helm upgrade --install oteldb-operator oci://ghcr.io/oteldb/charts/oteldb-operator \
  --version 0.1.0 --namespace operator-system --create-namespace --wait
```

For local development, replace the OCI reference and version with `./helm/oteldb-operator`.
Override the image using `image.repository` and `image.tag`. Set `replicaCount=2` for a standby
manager. Set `metrics.enabled=false` to disable the metrics service and its RBAC.

Configure `spec.etcd.endpoints` in an [OtelDBCluster](https://github.com/oteldb/operator/blob/main/config/samples/db_v1alpha1_oteldbcluster.yaml)
and apply it to the desired namespace. The operator requires an existing etcd cluster.

## CRD lifecycle

Helm installs the CRD on first install and retains it on uninstall. For a release that changes
the schema, apply the new CRD before upgrading the controller.

```sh
helm show crds oci://ghcr.io/oteldb/charts/oteldb-operator --version 0.1.0 | kubectl apply -f -
```

## Publishing

Run `make manifests generate helm-manifests` to synchronize the bundled CRD and RBAC.
Bump `version` in `Chart.yaml` for each chart release. Run the **Helm chart** workflow
on `main` to publish the new version to GHCR.
