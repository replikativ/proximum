# Private vector worlds

## Contract

A host owns a **new, empty, dedicated Konserve store** and a new local
workspace for disposable vector mmaps. Supply a stable store id and a
fresh globally unique UUID per owner incarnation. For local files use an absolute canonical
path, separate from the mmap workspace. The host must control
the whole store exclusively, keep immutable objects stable, and preserve
the workspace path and owner identity across restarts. Only the local
owner may collect. A replacement process must first establish that the
previous process has stopped. Never reuse an incarnation after an
interrupted create, restore or copy.

The owner enables content-addressed immutable generations. Omit
`:crypto-hash?` or set it to true in the HNSW settings.

Use the optional `proximum.yggdrasil.checkpoints` adapter with Yggdrasil
and Konserve on the versions in the `:worlds` profile. Existing native
indexes and the ordinary `proximum.yggdrasil` adapter keep their original
semantics. Import existing data by explicitly filling a fresh seed with
the entries to retain. The host opens and closes Konserve. The owner
pins a sealed seed throughout its lifetime. Spindel worlds can acquire,
fork, review and prepare versions. Canonical publication is unsupported.

## Example

Use the versions selected by `:worlds` in this checkout, including
Yggdrasil 0.5.79, Konserve 0.9.431, persistent-sorted-set 0.5.156 and
Spindel 0.3.244. The default Proximum profile still targets its original
Yggdrasil API. Older persistent-sorted-set releases pull in a second,
incompatible partial-cps coordinate.

```clojure
(require '[proximum.yggdrasil.checkpoints :as cp]
         '[proximum.generations :as g]
         '[proximum.core :as px]
         '[yggdrasil.protocols :as p]
         '[org.replikativ.spindel.stores.yggdrasil :as y])

;; Persist the epoch and location before creation. The parent directory
;; must exist. The workspace itself must be a new absolute path.
(def location {:store dedicated-store :epoch epoch :workspace path})
(with-open [owner (cp/create! location {:type :hnsw :dim 2 :capacity 1000}
                              #(g/put! % :seed (float-array [1 0])))]
  (let [s (p/with-checkpoints owner {:exclusive? true})
        [tip result] (p/write-at! s "attempt1" (p/checkpoint-id s)
                       (fn [writer]
                         (g/put! writer :child (float-array [0 1]))
                         :ok))]
    (assert (= :ok result))
    (assert (= [0.0 1.0]
               (p/with-checkpoint s tip #(vec (px/get-vector % :child)))))
    (p/release! s ["attempt1"])
    (cp/collect! s)))
```

After reconnecting the same store, use `(cp/reopen! location)` with
the new store handle, original epoch and workspace. For Spindel use
`(y/world-store owner {:exclusive? true})` and close the owner only after
the last world and retained review close. One logical authority owns
every private name. Keep unrelated tenants in separate stores.

## State and transitions

A revisioned directory contains the format, epoch, physical identity,
immutable seed and a finite map of independent holds. Its key is the only
entry of the native branch registry. Its value is a foreign record, so
native branch mutation and native GC refuse. A single directory CAS
decides each change of protection. The seed and each name protect the
entire path to the seed. Only a protected generation can be read or
retained. Releasing a name does not automatically collect its bytes.

1. **Reserve** a fresh name at an exact protected generation. A collision
   confers no ownership. The host journals session and intent before the
   attempt and uses unique names even after cleanup.
2. **Build** from a private reopen of that generation. Each concurrent
   writer has an independent writable mmap. Sealing flushes immutable vector chunks,
   graph, metadata and id trees and writes a snapshot with that exact
   parent. No native branch is involved.
3. **Install** the sealed id by changing only the reserved name under its
   directory revision. An exception may leave the base or the child held.
   Never infer rollback from a lost reply. The durable directory decides.
4. **Retain** adds another name at any protected generation. **Release**
   removes owned names after use, tolerating absence. Names alone cannot
   establish session death or authorize deletion.
5. **Collect** under exclusion. Walk all generation ancestors from durable
   roots. Mark each generation and its complete `reachable-keys`, including
   vector and graph chunks and both metadata and external-id trees. Refuse
   incomplete roots before any deletion. Recompute from storage after any
   interrupted sweep.

The per-owner reachability index is disposable. Each name and each live
child contributes one incoming edge. Incremental changes acquire before
releasing. The owner installs a new index only for the revision returned
by a successful directory write. A failed observation invalidates
cached evidence. Before the next mutation the owner discards the native
tip and verifies all protected generation data. Reopen and collection recompute the
graph from the durable directory. Reusing a protected intermediate
version requires no history scan.

## Costs

The most recently installed private writer leaves one disposable native
view for a linear successor. Exactly one writer may take it. A sibling,
a cold writer or a reader restores its own generation from Konserve.
A native child still links the old logical vector store after closing
its mmap lease. To bound this chain the owner retains at most 128
successive children, drops the next tip and restores a new mapping on
demand. This periodic restoration can read the full vector store.
Moving to an unrelated tip, releasing its last protection, collection
or close also discards the cached view. Sequential edits still pay for dirty
chunks, native sealing and the directory rewrite. Reopening, checking
recovery ancestry and collecting traverse the retained graph. Each scan
can visit shared persistent trees through several distinct generations.

## Lifetime and failure model

Each read callback borrows an exact HNSW index for synchronous queries.
Each write callback borrows a private generation builder for synchronous
`put!`, `put-batch!` and `delete!`. Return detached results. Do not
escape, mutate a view, close, seal or discard a borrowed handle, call
native synchronization, or access the raw store. Keep the owner open
through the final Spindel cleanup. Close and collection exclude callbacks.

On restart, reacquire the local workspace lock and check store and epoch.
Only after validating the durable graph may the owner retire disposable
mmap files. Reconcile the host journal with retained names, obtaining
replacement holds before deleting any previous session. A crash before
installation leaves unreferenced chunks for collection. A crash after
installation retains the new snapshot even before acknowledgement.
Failure to reopen must leave durable claims untouched.

Qualification covers local Konserve files with atomic durable writes and
memory for process-local use. An exclusive host remains necessary even
with a workspace lock. Memory cannot recover across JVM termination.
Other backends need their own evidence for revisions, serialization,
durability, enumeration and deletion. Process interruption tests assume
surviving storage and do not establish power-loss behavior.

## Evidence

Run from a Proximum checkout on JDK 22 or newer.

```sh
clojure -T:build compile-java
clojure -M:worlds:test -d integration/worlds -n proximum.private-worlds-test
bash integration/worlds/recovery.sh
```

[The executable model](../integration/worlds/proximum/world_model.clj)
stores complete vector snapshots and recomputes the union of live paths.
The tests compare actual values, incoming counts and name inventories
after generated edits, aliases, releases and collections. The Yggdrasil
[history model](https://github.com/replikativ/yggdrasil/blob/0.5.79/formal/src/yggdrasil/reachability.clj)
proves the local incoming-edge rules. These proofs assume immutable
single-parent generations. Storage, interruption and the native mapping
lifetime are tested separately. One regression counts cold restores
across 128 private edits and a sibling. Another retains an intermediate
generation spanning multiple vector chunks across collection.

The process tests halt a real Spindel writer immediately before and after
installing a sealed child, and after retaining a nested review. Recovery
checks the original basis and child, releases the dead session and prepares
the review against a moved target before adopting it privately.
