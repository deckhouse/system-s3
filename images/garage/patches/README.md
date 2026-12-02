# Patches

## 001-admin-bucket-info-read-keys-concurrently.patch

Reads the keys of a bucket concurrently and outside of the bucket lock.

`GetBucketInfo` and `AllowBucketKey` answer with every key of the bucket and read them one after another, each read a quorum RPC. `AllowBucketKey` does it under the node-wide bucket lock, so a bucket with many keys holds up every other bucket: with 450 keys on a three-node cluster `GetBucketInfo` took 2.4 s and issuing a key for another bucket 10 s. With this patch both stay under 0.3 s with 5000 keys.

## 002-admin-list-keys-paging.patch

Adds the `offset` and `limit` parameters to `ListKeys`.

Without them `ListKeys` answers with the first 10000 keys of the cluster, expired ones included, and there is no way to read the rest. Backport of https://git.deuxfleurs.fr/Deuxfleurs/garage/pulls/1500, released in v2.5.0 with the same parameters: drop the patch when updating to it. A request without the parameters is answered as before.

## 003-net-tcp-nodelay.patch

Sets `TCP_NODELAY` on the connections between the nodes.

Without it a small RPC waits for the delayed ACK of the previous one, about 40 ms, and an admin call makes several of them.

## 004-admin-remember-verified-token.patch

Remembers the bearer tokens that passed the Argon2 verification.

The verification takes 27–58 ms, runs on every call to the admin API and holds up a thread of the async runtime. Argon2 protects the stored hash from guessing, and repeating it for a token that has already passed adds nothing: the outcome depends only on the stored hash and the token, and these two are what is remembered, as a BLAKE2 fingerprint in memory. That the token exists, has not expired and has the scope is still checked on every request, before the remembered ones are looked at; a token that does not pass is not remembered and costs the full verification each time.

## 005-model-forget-lost-permissions.patch

Forgets, an hour later, a key that has no permission left on a bucket.

Revoking every permission of a key on a bucket, deleting the key included, leaves its entry in the bucket with no permissions, and the entries of a bucket are never removed: every S3 request reads all of them. With 6000 such entries a GET took 2.7 ms instead of 0.9 ms. Access is decided by the entry of the bucket in the key, not by this one, so an entry that comes back from a node that was away grants nothing. A node without the patch keeps the entries; the others drop them again when they merge with it.

## 006-model-collect-deleted-keys.patch

Lets the table garbage collection remove deleted keys.

A deleted key stays in the key table for good, and `ListKeys` reads every one: with 60000 of them it took 62 ms instead of 1 ms, and the controller lists the keys each time it issues one. Marked as tombstones, they are removed a day after the deletion once every node has it, as Garage does with deleted admin tokens. Revoking the permissions of a key that is gone no longer fails: deleting a bucket that still names one would.
