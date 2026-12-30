# Snapshots and Clones

A VolumeSnapshot is a ZFS snapshot of the volume's dataset, `<dataset>@<name>`,
where the name comes from the Kubernetes snapshotter: `snapshot-<uid>` unless its
`--snapshot-name-prefix` is changed. A volume restored from a
VolumeSnapshot, and a volume cloned from another PVC, is a ZFS clone: it shares the
blocks it has in common with its source, so it costs only the space its changes
take. To make it a full copy instead, see [Detached volumes](#detached-volumes).

## Lifecycle

A ZFS clone depends on the snapshot it was made from, so that snapshot has to stay
as long as the clone does. The driver deletes snapshots with the destroy deferred,
so ZFS removes each one at the right moment:

- **Deleting a VolumeSnapshot** removes it from Kubernetes at once. If a volume
  restored from it still exists, TrueNAS keeps the ZFS snapshot, marked for
  destruction, until that volume is deleted too. The driver no longer lists it.
- **Cloning a PVC** takes a snapshot of the source named
  `csi-clone-<volume>-<time>`, clones it, and deletes it straight away. ZFS keeps
  it until the clone is deleted, then destroys it.
- **Deleting a PVC** that has VolumeSnapshots, or that volumes were cloned or
  restored from, removes it from Kubernetes and removes its share or target at
  once. TrueNAS keeps its dataset, marked with the user property
  `truenas-csi:deleted`, so its VolumeSnapshots stay listed and can still be
  restored, and the volumes made from it keep their data. The dataset is deleted
  with the last of them, or when the controller next starts if that was missed.
  Only snapshots with the snapshotter's default `snapshot-<uid>` names keep it;
  snapshots from a snapshot task or taken by hand are deleted with it.

While a snapshot is kept for a clone, the blocks it holds are counted against the
source volume's dataset on TrueNAS, and they are freed when the clone goes.

## Detached volumes

A clone shares blocks with its source and depends on it. For volumes that should
not, such as ones VolSync restores into or ones you migrate, set either parameter
in the StorageClass of the new PVC:

| Parameter | Effect |
|-----------|--------|
| `detachedVolumesFromSnapshots: "true"` | A volume restored from a VolumeSnapshot is a full copy of it |
| `detachedVolumesFromVolumes: "true"` | A volume cloned from another PVC is a full copy of it |

The driver copies the data on TrueNAS with a one-time local replication, so a copy
takes time and space in proportion to the data. When a copy takes longer than a
CreateVolume call, the call returns while the copy goes on, and Kubernetes retries
until the copy is done; the PVC stays Pending meanwhile. A copy is received under
`<volume>-csi-copy` and takes the volume's name once it is whole. One left behind
by a PVC deleted before its copy finished is removed when the controller next
starts.

A copy has no snapshots and none of its source's ZFS properties: it gets the size
the PVC asks for, and inherits the rest from its parent dataset.

Replication decrypts what it copies, so a copy is encrypted under a key of its own
only when its StorageClass sets `encryption: "true"`: a generated key, kept on
TrueNAS, or the class's `encryption.key` or `encryption.passphrase`. Without it, the
copy takes its parent dataset's encryption, and a copy of an encrypted volume that
would end up unencrypted is refused. Copies are encrypted with AES-256-GCM, so
`encryption.algorithm` and `encryption.pbkdf2iters` cannot be used with them.

## Leftovers from earlier versions

Before v1.4.0 the driver deleted snapshots without deferring the destroy. ZFS
refused whenever a clone depended on the snapshot, and the driver carried on, so
two kinds of snapshot were left on the source volumes, holding space for as long as
those volumes existed.

**`csi-clone-*` snapshots**, one for every PVC ever cloned, are removed
automatically: the controller deletes them each time it starts, and logs how many.
Any a clone still uses is destroyed when that clone is deleted.

**`snapshot-*` snapshots** whose VolumeSnapshot was deleted while a restored volume
existed cannot be told apart from live ones by the driver, so check for them by
hand. List the snapshots Kubernetes knows about, on every cluster that uses the
appliance:

```bash
kubectl get volumesnapshotcontent -o jsonpath='{range .items[*]}{.status.snapshotHandle}{"\n"}{end}'
```

and compare them with the ones on TrueNAS, from its shell:

```bash
zfs list -H -t snapshot -o name | grep '@snapshot-'
```

A snapshot in the second list but not in the first is an orphan, unless you kept
it on purpose by deleting its VolumeSnapshotContent under `deletionPolicy: Retain`.
Delete it with `zfs destroy -d <name>`, which also defers the destroy if a volume
still depends on it.
