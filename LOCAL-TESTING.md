# Local Testing

## 1. Chart validation (no cluster needed)

```sh
helm lint chart/cd-snoop

helm template cd-snoop chart/cd-snoop \
  --set kubeconfigs.secretName=my-kubeconfigs \
  --set clusters.identities.cd-management.aliases="{management}" \
  --set clusters.identities.cd-management.independentAccess=true \
  --set "sources[0].name=spinnaker" \
  --set "sources[0].cluster=cd-management" \
  --set "sources[0].namespace=spinnaker" \
  --set "sources[0].selector=app=spin-clouddriver" \
  --set "sources[0].parser=spinnaker"
```

## 2. Deploy against a real cluster

```sh
make docker-build   # builds cd-snoop:dev

kubectl create secret generic cd-snoop-kubeconfigs \
  --from-file=cd-management.yaml=/path/to/cd-management.yaml \
  -n cd-snoop

helm upgrade --install cd-snoop chart/cd-snoop \
  --namespace cd-snoop --create-namespace \
  --set image.repository=cd-snoop \
  --set image.tag=dev \
  --set image.pullPolicy=Never \
  --set kubeconfigs.secretName=cd-snoop-kubeconfigs \
  --set clusters.identities.cd-management.aliases="{management}" \
  --set clusters.identities.cd-management.independentAccess=true \
  --set "sources[0].name=spinnaker" \
  --set "sources[0].cluster=cd-management" \
  --set "sources[0].namespace=spinnaker" \
  --set "sources[0].selector=app=spin-clouddriver" \
  --set "sources[0].parser=spinnaker"

kubectl logs -f -l app.kubernetes.io/name=cd-snoop -n cd-snoop
```

## 3. Two-cluster KinD (mirrors the integration workflow)

```sh
kind create cluster --name monitor-cluster
kind create cluster --name target-cluster

make docker-build
kind load docker-image cd-snoop:dev --name monitor-cluster

# Fix server address so it's reachable from inside a pod on monitor-cluster.
# macOS sed requires the empty string after -i; remove '' on Linux.
kind get kubeconfig --name target-cluster > /tmp/target.yaml
TARGET_IP=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' target-cluster-control-plane)
TARGET_PORT=$(docker inspect -f '{{(index (index .NetworkSettings.Ports "6443/tcp") 0).HostPort}}' target-cluster-control-plane)
sed -i '' "s|https://127.0.0.1:${TARGET_PORT}|https://${TARGET_IP}:6443|g" /tmp/target.yaml

kubectl create namespace cd-snoop --context kind-monitor-cluster
kubectl create secret generic kubeconfigs \
  --from-file=target.yaml=/tmp/target.yaml \
  -n cd-snoop --context kind-monitor-cluster

helm upgrade --install cd-snoop chart/cd-snoop \
  --namespace cd-snoop --kube-context kind-monitor-cluster \
  --set image.repository=cd-snoop \
  --set image.tag=dev \
  --set image.pullPolicy=Never \
  --set kubeconfigs.secretName=kubeconfigs \
  --set clusters.identities.target.aliases="{target}" \
  --set clusters.identities.target.independentAccess=true \
  --set "sources[0].name=test" \
  --set "sources[0].cluster=target" \
  --set "sources[0].namespace=default" \
  --set "sources[0].selector=app=test" \
  --set "sources[0].parser=argocd"

kubectl logs -f -l app.kubernetes.io/name=cd-snoop \
  -n cd-snoop --context kind-monitor-cluster
```

### Teardown

```sh
kind delete cluster --name monitor-cluster
kind delete cluster --name target-cluster
```
