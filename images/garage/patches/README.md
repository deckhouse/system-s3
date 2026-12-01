# Patches

## 001-admin-bucket-info-read-keys-concurrently.patch

Reads the keys of a bucket concurrently and outside of the bucket lock.

`GetBucketInfo` and `AllowBucketKey` answer with every key of the bucket and read them one after another, each read a quorum RPC. `AllowBucketKey` does it under the node-wide bucket lock, so a bucket with many keys holds up every other bucket: with 450 keys on a three-node cluster `GetBucketInfo` took 2.4 s and issuing a key for another bucket 10 s. With this patch both stay under 0.3 s with 5000 keys.
