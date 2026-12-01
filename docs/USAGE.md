---
title: "Usage"
weight: 40
---

## Contract for module developers

1. Declare a `SystemBucket` in your module's namespace: a `d8-*` or `kube-*` namespace labelled `heritage: deckhouse`, which is what Deckhouse gives every module. `spec.size` is a bucket quota, not a dedicated PVC. Deleting the CR destroys its objects: handle this intentionally in your module's lifecycle.
2. Wait for `Ready=True` with `observedGeneration` matching `metadata.generation`, then read the ConfigMap in `status.connectionRef`. Do not hard-code endpoints or assume the ConfigMap exists immediately.
3. Grant your consumer ServiceAccount `systembuckets/read` and, for writers, `systembuckets/write`, restricted by `resourceNames`. Owning a bucket CR does not grant the consumer access; STS checks TokenReview and SubjectAccessReview.
4. Mount a projected token with audience `system-s3-sts`, both CAs, and WebIdentity settings from the ConfigMap. Re-read the token file on refresh because kubelet rotates it. Its one-hour example lifetime is independent of the S3 key's maximum thirty minutes.
5. Use a caching SDK credentials provider and the response's actual `Expiration`. Do not request a key per S3 operation, store it in a Secret, or log the token/STS response. SDK requests for an hour are clamped to thirty minutes. Test refresh with one process running longer than thirty minutes.
6. Handle outages during HA changes and early key invalidation after StorageClass cutover. Expiry-based refresh alone does not establish recovery: follow `S3_KEYS_GENERATION` (see [Replacing keys before they expire](#replacing-keys-before-they-expire)). A key is checked when a request starts: an upload that began before its key expired runs to the end, and a multipart upload started with one key can be continued and completed with the next one, since the upload belongs to the bucket, not to the key. A multipart upload that nobody completes needs a retry or an abort; its parts are removed after 24 hours. A `403` may also indicate quota exhaustion or missing permissions; endlessly issuing new keys is not a general solution. The credentials endpoint answers `503 ServiceUnavailable` with a `Retry-After` header (in seconds) when it will be able to answer shortly: during the switch to a new cluster for write access, while the store is being provisioned, and for about a minute after a replica of a highly available store goes away; ask again after that time.
7. Set request timeouts in the S3 client and retry on connection errors. When a replica of a highly available store restarts, the other replicas notice it is gone only after about 75 seconds of missed pings (a threshold fixed in Garage). Until then a request may wait on that replica, and a long download already under way may be cut off with a connection reset rather than carried on from another copy: on a load test, two of six 32 MiB downloads through a replica restart failed about 90 seconds in. Retry such a GET with a `Range` from the last byte received instead of starting over; a pooled connection to the restarted pod can also hang until the client's own timeout, so do not leave it unbounded.

### Usage and quota reporting

`kubectl get sb` displays `Objects`, `UsedBytes`, and `TotalBytes`; `-o wide` also displays `ObjectLimit`. `TotalBytes` is this bucket's applied quota, not Garage's physical capacity; `Size` is its desired quota. Empty buckets explicitly report `objects: 0` and `usedBytes: 0`.

```shell
kubectl -n d8-monitoring get sb loki -o wide
kubectl -n d8-monitoring get sb loki -o json |
  jq '.status | {objects,usedBytes,quotaBytes,quotaObjects,conditions}'
```

Counters update during reconciliation, not in real time, and may retain the last successful reading while the backend is unavailable. Raise `spec.size` and wait for `SizeUpToDate` for that generation; shrinking is prohibited. Test byte and object-count quotas separately.

## Asking for a bucket

A Deckhouse component creates a `SystemBucket` in its own namespace:

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: SystemBucket
metadata:
  name: loki
  namespace: d8-monitoring
spec:
  size: 10Gi
```

`size` is how much the bucket asks for. The default (`1Gi`) fits a component that stores a little; ask for more explicitly when you need it. It is also what the system storage sizes itself from — it provisions the sum of every `SystemBucket`'s size — so raising it here is what makes the volumes grow. A write past `size` is refused by the backend.

`size` also caps the number of objects: `size / 64 KiB` (16384 for `1Gi`, shown in `status.quotaObjects`). Every object costs disk space beyond its bytes — about 2 KiB of metadata and rounding to the filesystem block — and the store's volumes allow for that overhead up to this count. A write that would exceed it is refused with 403 `AccessDenied` ("Object quota is reached") even while the bucket holds less than `size`. A component that stores many objects smaller than 64 KiB on average should ask for a `size` that fits their count, not only their bytes.

`size` can be raised at any time and cannot be lowered — the API server refuses it. `SystemBucket.SizeUpToDate=True` means the backend enforces **this bucket's** quota; `QuotaPending` means it has not applied it yet. This does not guarantee sufficient physical capacity. Shared PVC growth and CSI failures are reported only in `Module/system-s3.CapacityReady`: `Growing` while volumes grow, `CannotGrow` when expansion is impossible or fails. When physical capacity is exhausted, writes may fail before the quota is reached: check both resources. The bucket may remain `Ready` during PVC expansion.

```shell
kubectl -n d8-monitoring get sb loki -o jsonpath='{.status.conditions[?(@.type=="SizeUpToDate")]}'
```

The controller creates the bucket in the system storage and writes a `ConfigMap` next to the resource with everything needed to reach it:

```console
$ kubectl -n d8-monitoring get sb
NAME   BUCKET               PHASE   CONNECTION           READY   AGE
loki   d8-monitoring-loki   Ready   loki-s3-connection   True    30s
```

| Key | Value |
|-----|-------|
| `S3_ENDPOINT` | In-cluster endpoint of the system storage, `https://`. |
| `S3_REGION` | Region the endpoint advertises (`garage`). |
| `S3_BUCKET` | Effective bucket name. |
| `S3_CA_CERT` | CA that signs the S3 endpoint. The module's own, like `S3_STS_CA_CERT` (it is the same CA), so nothing in the cluster trusts it by default. |
| `S3_STS_ENDPOINT` | Where to exchange a ServiceAccount token for credentials. The same address as `S3_ENDPOINT`: one endpoint serves both the data and the credentials. The credentials endpoint's own address, `https://system-s3-sts.d8-system-s3.svc`, keeps working, and it is the one handed out while the data plane is being updated from a version that did not serve both. While no Garage replica is Ready the shared address refuses connections, and that one answers 503 with `Retry-After`. |
| `S3_STS_AUDIENCE` | The `audience` to request for the ServiceAccount token the pod presents at `S3_STS_ENDPOINT` — always `system-s3-sts`. It goes into the pod spec, in the projected token volume (see below): Kubernetes cannot take it from a ConfigMap. The endpoint accepts only tokens issued for this audience, so the pod's default token is refused, and a token issued for it does not authenticate to the API server — if leaked, it can only be used to ask for the credentials its ServiceAccount is allowed anyway. |
| `S3_STS_CA_CERT` | CA that signs `S3_STS_ENDPOINT`. It is the module's own, so nothing in the cluster trusts it by default. |
| `S3_KEYS_GENERATION` | Changes when the keys issued so far have to be replaced without waiting for their `Expiration`. The value itself means nothing. See [Replacing keys before they expire](#replacing-keys-before-they-expire). |
| `AWS_ROLE_ARN`, `AWS_ENDPOINT_URL_STS`, `AWS_ENDPOINT_URL_S3`, `AWS_REGION` | The same connection under the names the AWS SDKs read on their own: the bucket as `arn:deckhouse:system-s3:::systembucket/<namespace>/<name>`, the address of the credentials endpoint and of the S3 endpoint, which is one and the same, and the region. See [AWS SDKs without code](#aws-sdks-without-code). |

**There are no credentials in it, and none anywhere else.** The module issues no
long-lived key for a bucket — not for its owner either. Every consumer, including
the component that asked for the bucket, gets credentials the same way: it
presents its ServiceAccount token at the credentials endpoint and receives a key
pair the backend stops honouring at most thirty minutes later.

`envFrom` this ConfigMap for the addresses, mount the token, and mount the two
CAs into a directory of their own:

```yaml
    envFrom:
      - configMapRef:
          name: loki-s3-connection
    env:
      # Go: the system roots plus the module's CAs, for every TLS client in the
      # process. /etc/ssl/certs stays in the list because SSL_CERT_DIR replaces
      # the default directories rather than adding to them.
      - name: SSL_CERT_DIR
        value: /etc/ssl/certs:/etc/system-s3/ca
    volumeMounts:
      - name: s3-token
        mountPath: /var/run/secrets/system-s3
        readOnly: true
      - name: s3-ca
        mountPath: /etc/system-s3/ca
        readOnly: true
    volumes:
      - name: s3-token
        projected:
          sources:
            - serviceAccountToken:
                path: token
                audience: system-s3-sts     # S3_STS_AUDIENCE
                expirationSeconds: 3600
      - name: s3-ca
        configMap:
          name: loki-s3-connection
          items:                            # the CAs alone, as PEM files
            - {key: S3_CA_CERT, path: s3-ca.crt}
            - {key: S3_STS_CA_CERT, path: sts-ca.crt}
```

**The S3 endpoint is TLS-only**, with a certificate from the module's own CA, and
the client has to trust that CA — there is no plaintext port to fall back to.

- **Go** (minio-go, aws-sdk-go-v2, anything on `crypto/tls`): the example above is
  all it takes. Go on Linux reads its system roots from the bundle file *and*
  from every file in the `SSL_CERT_DIR` directories, so the module's CAs are
  added to the public ones, and every client in the process that uses the
  system roots trusts both endpoints without a line of code. Go reads the
  system roots once per process: a new CA takes a restart. The CA is long-lived;
  renewing the server certificate does not change it.
- **AWS CLI and boto3**: `AWS_CA_BUNDLE=/etc/system-s3/ca/s3-ca.crt`.
  It replaces the SDK's bundle rather than adding to it, so a client that also
  talks to public endpoints needs a bundle with both.
- **OpenSSL-based tools** (curl, Python `ssl`): `SSL_CERT_DIR` does not help —
  OpenSSL looks certificates up in a directory by hashed file names, which a
  ConfigMap mount does not have. Point the tool at the file:
  `curl --cacert /etc/system-s3/ca/s3-ca.crt`, `SSL_CERT_FILE`, `REQUESTS_CA_BUNDLE`.
- **Not `subPath` into `/etc/ssl/certs`.** A `subPath` mount is not updated when
  the ConfigMap changes, so the pod would keep a CA the module has replaced.

## Getting credentials

The exchange is `AssumeRoleWithWebIdentity`, which every S3 client library
implements:

```go
creds, _ := credentials.NewSTSWebIdentity(
    stsEndpoint+"/d8-monitoring/loki",              // S3_STS_ENDPOINT + /<namespace>/<name>
    func() (*credentials.WebIdentityToken, error) {
        token, err := os.ReadFile("/var/run/secrets/system-s3/token")
        return &credentials.WebIdentityToken{Token: string(token)}, err
    },
)
```

The endpoint returns a key pair that Garage stops honouring at the expiry in the
response (30 minutes by default, `DurationSeconds` between 15 and 30 minutes; larger SDK requests are clamped to 30 minutes).
There is no session token: the credentials are a real key pair, and S3 requests
signed with them need nothing else.

### AWS SDKs without code

The AWS CLI, boto3, aws-sdk-go-v2 and the other AWS SDKs implement this exchange
themselves: given a role, a token file and an STS endpoint, they ask for a key
before the first request and ask again before it expires. The ConfigMap already
carries the role and both endpoints under the SDKs' names, so a consumer adds
only the two paths that belong to its pod:

```yaml
    envFrom:
      - configMapRef:
          name: loki-s3-connection
    env:
      - name: AWS_WEB_IDENTITY_TOKEN_FILE
        value: /var/run/secrets/system-s3/token
      - name: AWS_CA_BUNDLE               # one CA signs both endpoints today
        value: /etc/system-s3/ca/s3-ca.crt
```

with the same `s3-token` and `s3-ca` volumes as above. `aws s3 cp` then works
without `--endpoint-url` and without keys in the environment. Both
`AWS_ENDPOINT_URL_STS` and `AWS_ENDPOINT_URL_S3` have to be set although they hold
one address: aws-sdk-go-v2 does not use the common `AWS_ENDPOINT_URL` when it asks
for credentials. The four `AWS_*`
keys are in the ConfigMap only while the module serves the credentials endpoint.

**Being allowed to ask is an RBAC grant**, and the component that created the
`SystemBucket` needs it like anyone else — owning the resource is permission to
edit the resource, not to read the objects in its bucket:

```yaml
# Two verbs, two subresources: reading the objects in a bucket and editing the
# SystemBucket resource are different permissions.
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: loki-bucket-access
  namespace: d8-monitoring
rules:
  - apiGroups: ["storage.deckhouse.io"]
    resources: ["systembuckets/read", "systembuckets/write"]
    resourceNames: ["loki"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: loki-bucket-access
  namespace: d8-monitoring
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: loki-bucket-access}
subjects:
  - kind: ServiceAccount
    name: loki
    namespace: d8-monitoring
```

A second component that needs the same bucket gets its own grant, with a subject
in its own namespace. Nothing is copied between them, and revoking access is
deleting the `RoleBinding`: what was handed out expires on its own, and the next
request is refused.

Who holds access to a bucket right now is in the metric
`system_s3_temporary_key_expiration_seconds`: one series per unexpired temporary key, labelled
`bucket`, `access_key_id`, `subject` (the ServiceAccount the key was issued to) and `write`, valued
with the Unix time it expires. The list is refreshed every minute; the secret half of a key is not in it.

How often each bucket is asked is in `system_s3_sts_requests_total`, labelled `namespace` and `name`
of the `SystemBucket` and `result` (`Granted` or the error code the client was told). A request is
counted against a bucket only when the caller's token was accepted and the `SystemBucket` exists;
every other request is counted with both labels empty, so a caller cannot add series by naming
buckets that do not exist.

**Reuse the key you are given until it expires.** Every request mints a new key,
and that key stays alive for the rest of its lifetime (30 minutes by default)
whether the client still wants it or not, in metadata Garage replicates to every
node. One bucket is therefore allowed at most `spec.maxTemporaryKeys` unexpired
temporary keys at a time (200 by default, from 2 to 2000): a client that asks for
credentials on every request reaches that limit and is refused with 400
`LimitExceeded`. A well-behaved client holds one key and renews it near the end of
its lifetime.

Raise the limit for a bucket with many consumers: each consumer process needs one
key, and a second one while it renews; a restarted process leaves its key behind
until it expires. The limit can be raised and lowered at any time, and lowering it
revokes nothing.

```yaml
apiVersion: storage.deckhouse.io/v1alpha1
kind: SystemBucket
metadata:
  name: loki
  namespace: d8-monitoring
spec:
  maxTemporaryKeys: 500
```

### Replacing keys before they expire

After a switch to another StorageClass the keys issued by the old Garage cluster stop
being good before their `Expiration`: they are not carried over to the new cluster, and
a consumer with an old key gets 403 on reads and writes.

The address, the bucket name and the RBAC grants do not change: a new key is all that
is needed. A client does not get one by itself until the `Expiration` comes, which is
up to 30 minutes: on a 403 aws-sdk-go-v2, aws-sdk-go v1, minio-go, boto3 and the AWS
SDK for JavaScript v3 return the error and go on with the old key.

During the switch itself writes are refused with a 403 and no write key is issued
(`503` with `Retry-After`). A switch that does not fit into 30 minutes is put off and
the module stays on the same cluster: the keys issued before the attempt have expired
by then, and an SDK gets a new one by itself. Changing the StorageClass is a rare
operation of the administrator: plan it for a time when the consumers can sit out a
pause in writes.

The module tells that the keys have to be replaced by changing `S3_KEYS_GENERATION` in
the connection ConfigMap, normally within a minute of the switch. There are three ways
to act on it:

- **Restart the consumer automatically.** With the
  [pod-reloader](/modules/pod-reloader/) module enabled, an annotation on the
  Deployment, StatefulSet or DaemonSet is enough:

  ```yaml
  metadata:
    annotations:
      pod-reloader.deckhouse.io/configmap-reload: loki-s3-connection
  ```

  The consumer restarts on any change of this ConfigMap, a new CA or address included.
  The pod-reloader module is on by default in the `Default` and `Managed` bundles and
  off in `Minimal`.
- **Drop the key in the application.** Mount the ConfigMap as a volume without
  `subPath` and, when the file `S3_KEYS_GENERATION` changes, reset the cache of the
  credentials provider: `Invalidate()` of `aws.CredentialsCache` in aws-sdk-go-v2,
  `Expire()` of `credentials.Credentials` in minio-go and aws-sdk-go v1. The change is
  not visible through `envFrom`: the environment is read when the container starts.
- **Restart by hand:** `kubectl -n d8-monitoring rollout restart statefulset/loki`.

If nothing is done, access comes back on its own when the SDK renews the key on time.

## Bucket names

`spec.bucketName` is optional. When it is omitted the bucket is named `<namespace>-<name>`, because the backend's bucket names are flat while `SystemBucket` is namespaced: two components asking for `backups` must not end up sharing one bucket.

Set it explicitly only when something outside the cluster needs a specific name. Two `SystemBucket` resources may not map to the same bucket name. The second one is created, but the controller does not serve it: it reports `BucketReady=False`, reason `Pending`, with a message naming the `SystemBucket` the bucket already belongs to (`bucket "…" already belongs to SystemBucket <namespace>/<name>: refusing to issue credentials for it …`). Give that resource a different `spec.bucketName`. The decision is made in the controller and only there, so it holds for two simultaneous creations too.

The refusal is not caution for its own sake: a `SystemBucket` owns its data outright and there is no reclaim policy, so two owners of one bucket means both write to the same storage and deleting either one destroys the other's objects.

Whichever way the name is arrived at, it has to be one S3 accepts: 3 to 63 characters, lower-case letters, digits and dashes, starting and ending with a letter or a digit. The derived form is where that bites, because it is composed rather than typed — a namespace and a resource name of up to 63 characters each add up to as much as 127. Set `spec.bucketName` when the pair is too long:

```console
$ kubectl -n d8-observability-long-term-metrics get systembucket prometheus-remote-write-backend \
    -o jsonpath='{.status.conditions[?(@.type=="BucketReady")].message}'
the bucket name "d8-observability-long-term-metrics-prometheus-remote-write-backend"
cannot be used: it is 66 characters long, and S3 bucket names stop at 63. With
spec.bucketName unset it is derived as <namespace>-<name>; set spec.bucketName to
something S3 accepts
```

Such a resource is created, but the controller does not serve it: it reports `BucketReady=False`, reason `ReconcileFailed`, with the message above, before anything reaches the backend. Nothing changes until `spec.bucketName` is set; since the field is immutable, that means deleting the resource and creating it again with the name.

## Deleting a bucket

```shell
kubectl -n d8-monitoring delete systembucket loki
```

{{< alert level="danger" >}}
This deletes the bucket and every object in it. There is no reclaim policy and no recycle bin — make sure the data is no longer needed, or copied elsewhere, first.
{{< /alert >}}

The resource keeps a finalizer until the bucket is gone from the backend, so a failure to reach the storage delays the deletion instead of orphaning data in it.

## Status and troubleshooting

`SystemBucket.status.conditions` reports the stages in order:

| Condition | Meaning when `False` |
|-----------|----------------------|
| `BucketReady` | The bucket could not be created, or its dependency is unavailable (`WaitingForDependency`; details in `Module/system-s3`). |
| `ConnectionReady` | The `ConfigMap` with the connection parameters could not be written. |
| `Ready` | Aggregate of the above. |

A `SystemBucket` in a namespace without the `heritage: deckhouse` label, or with a name other than `d8-*` or `kube-*`, is created, but the controller does not serve it: nothing is provisioned, and the resource reports `BucketReady=False`, reason `ReconcileFailed`, with the message `namespace "<namespace>" is not a Deckhouse platform namespace (a d8-* or kube-* name and the label heritage=deckhouse); the system object storage is not available to it`.

Shared Garage state is published only in `Module/system-s3.status.conditions`, including before the first bucket exists. The system-s3 controller does not change Deckhouse conditions (`IsReady`, enablement conditions, etc.) or `Module.status.phase`.

| Condition | Meaning |
|-----------|---------|
| `StorageReady` | Bootstrap, Garage health, quorum and layout. |
| `PlacementReady` | Replica placement, eligible-node shortages, relocation and saved node identities. |
| `CapacityReady` | Shared PVC capacity, expansion and CSI failures; `Exhausted` when a replica's volume has less than 5% free (the replica stays up but refuses every write, and requests it answers fail); the volumes are then grown one 5 GiB step at a time, which needs a StorageClass that allows expansion. |
| `ReplicationReady` | HA mode convergence: `ResizeFreeze`, `ResizeStop`, `ResizePurge`, `ResizeSync`. |
| `MigrationReady` | StorageClass migration: `Provisioning`, `Copying`, `Verifying`, `Cutover`, `Draining`, `Decommission`. |

Before the first `SystemBucket` there is no data plane: it is built for the first bucket and kept afterwards, also when every bucket is deleted again. In that state `StorageReady` is `False` with the reason `WaitingForFirstBucket` (the message also says if no StorageClass is configured), the other four conditions are `True` with the reason `NoDataPlane`, and the controller publishes no `system_s3_store_ready` or `system_s3_store_capacity_bytes` series, so `D8SystemS3StoreNotReady` does not fire. The first bucket reports `BucketReady=False`, reason `WaitingForDependency`, until the data plane it started is serving. A change of `storageClass` or of the high-availability mode made before the first bucket starts no migration: it only changes what is built.

`False` can mean a normal operation in progress, not only a failure; inspect `reason` and `message`. `Unknown/NotEvaluated` means this reconciliation did not reach the check. Completed operations return to `True`. Conditions show current state, not an event history. On upgrade the controller removes legacy Garage conditions from buckets; replace waits for `SystemBucket.StorageReady` with `Module.StorageReady`.

When nothing is in progress the messages say what the store runs as, so the state can be read from the module alone:

```text
StorageReady=True     Serving    Garage store is healthy; 3 of 3 replicas ready on huawei-storage-stable
PlacementReady=True   Placed     one replica per node: debian-0, ubuntu-0, ubuntu-1
ReplicationReady=True Stable     3 replicas, high availability on; the highly available mode follows the number of control-plane nodes
MigrationReady=True   Converged  the volumes are on StorageClass huawei-storage-stable, the configured one; no migration is pending
```

While a replica is not ready, `StorageReady` names it and its node (`not ready: system-garage-i2-1 (on ubuntu-1)`).

The quota condition was renamed from `SizeApplied` to `SizeUpToDate`. Reconciliation removes the old name, including when Garage is unavailable. Update consumer JSONPath expressions and readiness checks. The Prometheus metric name `system_s3_bucket_size_applied` is retained for compatibility.

The data plane itself is described by the controller's metrics, refreshed on every reconciliation pass (every 30 seconds by default). The console draws the storage page from them, not from the pods and StatefulSets in `d8-system-s3`:

| Metric | Labels | Value |
|--------|--------|-------|
| `system_s3_replica_ready` | `plane`, `replica`, `node`, `serving` | `1` if the Garage pod is `Ready`, `0` otherwise. One series per existing pod; `node` is empty while the pod is not scheduled. |
| `system_s3_store_info` | `storage_class`, `high_availability`, `replicas` | `1`. The shape the serving cluster actually runs in: the StorageClass its volumes are bound to, the mode of its pinned replication factor and the replica count. Differs from the module settings while a change is pending. |
| `system_s3_plane_info` | `plane`, `storage_class`, `high_availability`, `replicas`, `serving` | `1` for each existing Garage cluster. |
| `system_s3_condition` | `type`, `status`, `reason` | `1` for the current status and reason of each of the five conditions on `Module/system-s3`, including `Unknown`/`NotEvaluated`. A condition that changes loses its previous series. |
| `system_s3_certificate_expiration_seconds` | `secret` | Unix time the leaf certificate in `garage-tls` (the S3 endpoint) or `webhooks-https-certs` (the credentials endpoint) expires. Read every 5 minutes; a Secret that cannot be read or parsed has no series. |

`plane` is the number of the Garage cluster; during a migration there are two, and `serving="true"` marks the one the endpoint points at. Pods and clusters that no longer exist lose their series. Only the controller replica holding the leader lease publishes them.

The traffic is counted by the TLS terminator in each Garage pod, which every client connection passes through; Garage itself counts requests but not bytes. These series carry `job="system-s3-tls-terminator"`, `pod`, `node`, `store` and `incarnation`:

| Metric | Labels | Value |
|--------|--------|-------|
| `system_s3_proxy_received_bytes_total` | `port` | Bytes clients sent: `3900` is S3, `3903` the admin API. |
| `system_s3_proxy_sent_bytes_total` | `port` | Bytes clients received. |
| `system_s3_proxy_connections_total` | `port` | Client connections that completed the TLS handshake. |
| `system_s3_replica_metadata_bytes` | — | Size of Garage's metadata database on the replica's volume (the files of `meta/`, `meta/db.lmdb/` and `meta/snapshots/*/`), measured on every scrape. The terminator mounts the volume read-only for this. |

The bytes are plaintext HTTP, headers included, and grow while a transfer runs rather than when it ends. Replication between replicas is not in them.

S3 requests are also counted per bucket. These series carry `bucket`, `namespace` and `name` — the bucket and its `SystemBucket`, as in `system_s3_bucket_*` — in addition to `job`, `pod`, `node`, `store` and `incarnation`, and no `port`:

| Metric | Labels | Value |
|--------|--------|-------|
| `system_s3_proxy_bucket_requests_total` | `method`, `code` | Requests. `method` is `GET`, `HEAD`, `PUT`, `POST`, `DELETE`, `OPTIONS` or `other`; `code` is the status class: `2xx`, `3xx`, `4xx` or `5xx`, with `403` on its own: a refused key would otherwise drown among the 404s of missing objects. A request Garage did not answer is `5xx` (the client gets 502); one whose client went away first is `4xx`. |
| `system_s3_proxy_bucket_received_bytes_total` | | Request body bytes clients sent: object data uploaded. |
| `system_s3_proxy_bucket_sent_bytes_total` | | Response body bytes clients received: object data downloaded. |
| `system_s3_proxy_bucket_request_duration_seconds` | | Histogram of the time from a request's headers to the end of its response, body transfer included. |

Only the buckets of existing `SystemBucket` resources are named. A request to any other bucket is counted as `bucket="_other"` with empty `namespace` and `name`, and a request that names no bucket, such as `ListBuckets`, as `bucket="_none"`, so a client cannot add series by inventing bucket names. A new `SystemBucket` is counted as `_other` for its first minute or two, until the list in the Garage pods is updated.

To inspect the storage itself:

```shell
kubectl get module system-s3 -o json | jq '.status.conditions'
kubectl -n d8-system-s3 get pods,sts,pvc
kubectl -n d8-system-s3 logs deploy/controller -c controller
```

### Garage metrics and alerts

Prometheus scrapes `/metrics` of every Garage pod, of every data plane, as job `system-s3-garage`. Each series carries `pod`, `node`, `store` and `incarnation`; during a StorageClass migration both planes are scraped and told apart by `incarnation`. The scrape uses a token of its own, from the `garage-metrics-token` Secret in `d8-system-s3`: it opens `/metrics` and nothing else, and Prometheus never holds the admin token. The controller creates the Secret before the first Garage pod and never rewrites it; Garage reads the token when it starts.

The **System S3 Garage** dashboard shows S3 requests, errors and p95/p99 latency by operation, block read and write throughput and duration, the resync queue, free space per replica, and the cluster's health as its nodes see it.

| Alert | Fires when |
|-------|------------|
| `D8SystemS3GarageClusterUnavailable` | No node of a plane has a quorum for every partition, for 1 minute: reads and writes fail. |
| `D8SystemS3GarageClusterDegraded` | A storage node is disconnected but the plane still serves, for 5 minutes. A single-replica store never reports this state. |
| `D8SystemS3GarageNodeDisconnected` | A node in the layout has not been seen for more than 5 minutes. |
| `D8SystemS3GarageServerErrors` | More than ten S3 `5xx` responses per 5 minutes (`501`, a feature Garage does not implement, is not counted). |
| `D8SystemS3GarageResyncErrors` | A replica has data blocks it failed to resync for 15 minutes. |
| `D8SystemS3GarageDiskAlmostFull` | A replica's volume has less than 10% free for 10 minutes. |
| `D8SystemS3GarageMetricsUnavailable` | A Garage pod could not be scraped for 15 minutes; the alerts above do not see it. |
| `D8SystemS3GarageQueuesStalled` | A node's resync, Merkle or GC queue has not been empty and has not shrunk once for 2 hours (25 hours for GC, which Garage holds back for a day). |

Each alert's description says what to check and what to do.

### Store, credential and node alerts

| Alert | Fires when |
|-------|------------|
| `D8SystemS3ReplicaNotReady` | A replica of the serving Garage cluster has not been `Ready` for 15 minutes while the store serves. |
| `D8SystemS3PlacementBlocked` | `PlacementReady` has been `False` with reason `PlacementBlocked` for 30 minutes: a replica has no node it may run on. |
| `D8SystemS3TooManyTemporaryKeys` | More than 500 temporary keys have been alive at once for 15 minutes: a client is asking for a key per request. |
| `D8SystemS3CertificateExpiring` | The certificate in `garage-tls` or `webhooks-https-certs` expires within 30 days (they are renewed six months ahead, so the renewal has failed). |
| `D8SystemS3DrainBlocked` | A Garage `PodDisruptionBudget` has allowed no disruption for 30 minutes: node drains wait for a missing replica. |
| `D8SystemS3ReplicaHogsNode` | A Garage container has used more than half of its node's allocatable CPU or memory for 15 minutes. |
| `D8SystemS3NodeDiskSaturated` | A disk of a node is busy more than 90% of the time while Garage on that node reads and writes more than 10 MiB/s of blocks, for 15 minutes. |

The controller's series carry no `namespace` label, and node-exporter's are per node; these rules put `namespace="d8-system-s3"` on their alerts, so that they pass the platform's filter for cluster-level alerts. The **System S3** dashboard shows the module conditions, the certificates' remaining time, the number of live temporary keys and the credential requests per bucket; **System S3 Garage** shows the table queues and the metadata size per replica.

### Service level

The store promises, per S3 operation, over 5 minutes:

| Operation | Promise | Alert |
|-----------|---------|-------|
| `GetObject` | p99 time to the first byte ≤ 250 ms | `D8SystemS3SLOReadLatency` |
| `PutObject`, objects up to 1 MiB | p99 ≤ 500 ms | `D8SystemS3SLOWriteLatency` |
| `HeadObject` | p99 ≤ 100 ms | `D8SystemS3SLOHeadLatency` |
| `ListObjectsV2` (one page) | p99 ≤ 1 s | `D8SystemS3SLOListLatency` |
| every request | ≥ 99.9% answered without a server error | `D8SystemS3SLOAvailability` |

The thresholds are three to five times what a load test measured on a three-replica store, on a network and on a node-pinned StorageClass. An alert fires after fifteen minutes over its threshold, and only while the store sees at least one such request every ten seconds. A `PutObject` is timed until its body has been stored and the metrics carry no object size, so a consumer uploading large objects can raise the write percentile without anything being wrong; the alert's description says how to tell.

## Disabling the module, and destroying the cluster

Disabling the module is guarded: Deckhouse refuses `enabled: false` until the `ModuleConfig` carries the acknowledgement, because every component with a `SystemBucket` loses its storage while the module is off.

```shell
kubectl annotate moduleconfig system-s3 modules.deckhouse.io/allow-disabling=true
kubectl patch moduleconfig system-s3 --type merge -p '{"spec":{"enabled":false}}'
```

What is left behind afterwards, and what is not:

- the `d8-system-s3` namespace stays (`helm.sh/resource-policy: keep`), and with it the data: the Garage StatefulSets, scaled to zero, their `PersistentVolumeClaim`s and the Secrets with the cluster's RPC secret, admin token and node identities, and the module CA (`system-s3-ca`), so the CA in consumers' connection ConfigMaps stays valid. Copier Jobs of a migration that was under way are deleted; the migration resumes from its saved state when the module is enabled again;
- what the chart rendered goes: the controller, its Services, the credentials endpoint;
- the `SystemBucket` resources stay, frozen at their last status, and so do their CRDs — disabling a module does not delete either. The module's own finalizers are released on the way out, so they can be deleted by hand;
- a `SystemBucket` admission webhook configuration left over from an earlier version of the module is removed, because a webhook whose backend is gone would block work with the resources it guarded;
- what stays stops being Deckhouse's: the `heritage: deckhouse` label is removed from the namespace and from every object in it that has it (the module CA among them), and each of them is labelled `system-s3.deckhouse.io/released-heritage: deckhouse` instead. Deckhouse's admission policy `label-objects.deckhouse.io` lets nobody but Deckhouse change or delete an object with `heritage: deckhouse`; without the label, a cluster administrator can delete the namespace with ordinary rights. Every other label of the namespace stays.

Enabling the module again finds the store as it was: `heritage: deckhouse` is put back on exactly the objects labelled `released-heritage` (objects created in the namespace meanwhile are left alone), the controller scales the StatefulSets back, the cluster comes up on the same volumes, and the buckets and their data are there.

To delete the data, delete the namespace once the module is disabled:

```shell
kubectl delete namespace d8-system-s3
```

The volumes behind the claims then follow the `StorageClass`'s reclaim policy: `Delete` removes them with everything stored in them, `Retain` keeps them, though a module enabled afterwards starts with an empty store and does not reattach them.

{{< alert level="warning" >}}
**Destroying a cluster: disable the module and delete its namespace first.** `dhctl destroy` deletes every `PersistentVolumeClaim` and waits for them to go. With the module disabled the data plane is at zero replicas and does not re-create its claims, but deleting the namespace first is what says the data is meant to go.
{{< /alert >}}

{{< alert level="info" >}}
While the module is at the `Experimental` stage, enabling it again after a disable needs the platform's permission: add `system-s3` to `spec.settings.allowedExperimentalModules` in the `deckhouse` `ModuleConfig` (or set `allowExperimentalModules: true`) before setting `enabled: true`.
{{< /alert >}}
