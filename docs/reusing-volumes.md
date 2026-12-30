# Reusing Volumes

A volume is named after the PV the cluster asks for, `pvc-<uid>`, and a new claim
always gets a new UID. So a claim created again, in a rebuilt cluster or after the
old claim was deleted, gets a new, empty volume. To use an existing volume again,
give it to the cluster as a static PV bound to the claim.

## Keep the Volume

The volume has to outlive its PV. With the StorageClass default
`reclaimPolicy: Delete`, deleting the claim deletes the volume on TrueNAS. Set
`reclaimPolicy: Retain` on the StorageClass, or on PVs that already exist:

```bash
kubectl patch pv <pv-name> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
```

## Find It on TrueNAS

The volume ID is the name of its dataset, for example `tank/pvc-0b6c2d4e-...`.
Each volume records the claim it was created for, `<namespace>/<name>`, in its
dataset's comments and `truenas-csi:pvc` property, and in the comment of its NFS
share or iSCSI extent. To find the volume of the claim `postgres/pgdata` from the
TrueNAS shell:

```bash
midclt call pool.dataset.query '[["user_properties.truenas-csi:pvc.value", "=", "postgres/pgdata"]]' '{"select": ["name"]}'
```

Volumes created before v1.5.0 have no label. While their PVs exist,
`kubectl get pv -o yaml` shows each one's claim and `spec.csi.volumeHandle`.

## Write the PV

If you have the old PV, for example from a backup, copy its `spec.csi`.
Otherwise:

```yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: pgdata-reused
spec:
  capacity:
    storage: 10Gi                  # the volume's size
  accessModes: [ReadWriteOnce]
  persistentVolumeReclaimPolicy: Retain
  storageClassName: truenas-iscsi  # the claim's StorageClass
  claimRef:
    namespace: postgres
    name: pgdata
  csi:
    driver: csi.truenas.io
    volumeHandle: tank/pvc-0b6c2d4e-...
    fsType: ext4                   # iSCSI and NVMe-oF only
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  namespace: postgres
  name: pgdata
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: truenas-iscsi
  volumeName: pgdata-reused
  resources:
    requests:
      storage: 10Gi
```

`claimRef` and `volumeName` bind the two to each other, so no other claim takes
the PV and no new volume is created for the claim. `fsType` is the filesystem the
volume was formatted with, `ext4` by default. For a raw block volume, set
`volumeMode: Block` on both and leave out `fsType`.

The driver finds everything else on TrueNAS when the volume is attached.
`volumeAttributes` are needed only for the StorageClass parameters the node uses:

| StorageClass parameter | `volumeAttributes` key |
|---|---|
| `iscsi.chapUser`, `iscsi.chapSecret` | `iscsi.chapUsername`, `iscsi.chapPassword` |
| `iscsi.chapPeerUser`, `iscsi.chapPeerSecret` | `iscsi.chapUsernameIn`, `iscsi.chapPasswordIn` |
| `nfs.mountOptions`, `iscsi.multipathEnabled`, `iscsi.persistentSessions`, `nvmeof.hostNQN`, `nvmeof.dhchapKey`, `nvmeof.dhchapCtrlKey` | the same name |

Without its CHAP keys, the node's login to a CHAP volume is refused.

## Caveats

- Use a volume from one cluster at a time. If the old cluster still runs, delete
  its PV first, with `Retain` still set. Never switch a Released PV to `Delete`:
  that deletes the volume.
- Access limits stay as they were created. A volume made with `iscsi.initiators`,
  `nfs.hosts` or `nfs.networks` admits only the nodes listed then; for new nodes,
  update its initiator group or share on TrueNAS.
- A dataset with the `truenas-csi:deleted` property was deleted by its cluster and
  is kept only while volumes cloned from it or its VolumeSnapshots need it. The
  driver deletes it once they are gone, so don't reuse it.
