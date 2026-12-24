(ns proximum.crypto
  "Crypto-hash utilities for index auditability.

   When :crypto-hash? is enabled, each sync! computes a commit hash that
   chains with previous commits (like git). This enables:
   - Auditing index integrity after storage/transmission
   - Verifying backups before restore
   - Detecting corruption or tampering

   The commit hash is computed from:
   - Parent commit hash (chaining)
   - Vector chunks commit hash
   - Edge chunks commit hash

   Public API:
   - hash-index-commit: Compute commit hash from components
   - get-commit-hash: Get current commit hash from index
   - crypto-hash?: Check if index uses crypto-hash mode
   - verify-from-cold: Verify index integrity from cold storage"
  (:require [hasch.core :as hasch]
            [konserve.core :as k]
            [proximum.protocols :as p]
            [proximum.storage :as storage]
            [proximum.vectors :as vectors]
            [proximum.edges :as edges]))

;; -----------------------------------------------------------------------------
;; Hash Computation

(def unhashed-commit-keys
  "Snapshot fields deliberately OUTSIDE the commit hash.

   `:commit-id` because it IS the hash — including it would be circular.

   `:created-at` / `:updated-at` because excluding them is what makes the hash
   CONTENT-ADDRESSED: two commits describing the same state get the same id and
   dedupe, whichever wall clock produced them. Chain uniqueness comes from
   `:parent`, which differs for genuinely successive commits."
  #{:commit-id :created-at :updated-at})

(defn commit-state
  "The part of a commit snapshot the hash must cover — everything the commit
   asserts about the index, minus the fields that cannot or must not be hashed."
  [snapshot]
  (apply dissoc snapshot unhashed-commit-keys))

(defn hash-index-commit
  "Compute the commit hash: hash(parent + vectors-hash + edges-hash + state).

   `state` IS THE POINT, and its absence was a tamper hole. The hash used to
   cover the chunk hashes alone, so every field of the commit snapshot —
   `:entrypoint`, `:current-max-level`, `:vector-count`, and the PSS roots that
   point at the metadata and address trees — could be rewritten in the store
   and `verify-from-cold` still returned `{:valid? true}`. Measured: five of
   five such tampers went undetected; only chunk bytes were caught.

   It also explains why two indices built from identical data sometimes shared
   a hash despite having different graphs: HNSW level assignment is randomized
   (`HnswInsert.randomLevel` uses an unseeded ThreadLocalRandom), the graph
   state that differed lived only in the snapshot, and the snapshot was not
   hashed. Identical inputs to the hash, identical output — no collision, just
   nothing covering the difference.

   Covering the state settles both properties at once. Tampering with any field
   changes the id. And two independently built indices with different graphs are
   genuinely DIFFERENT STATES, so they hash differently and should — which is
   why construction does not need to be deterministic, and the work-stealing
   insert can stay exactly as it is."
  [parent-hash vectors-hash edges-hash snapshot]
  (hasch/uuid {:parent parent-hash
               :vectors vectors-hash
               :edges edges-hash
               :state (commit-state snapshot)}))

;; -----------------------------------------------------------------------------
;; Index Accessors

(defn get-commit-hash
  "Get the current commit hash for the index.

   When :crypto-hash? is enabled, the commit-id IS the merkle hash.
   This hash is computed from:
   - Parent commit hash (chaining like git)
   - Vector chunks commit hash
   - Edge chunks commit hash

   Returns nil if:
   - Index is not in crypto-hash mode
   - No commits have been made yet

   Example:
     (def idx (create-index {:type :hnsw
                             :dim 128
                             :store-config {:backend :file :path \"/tmp/idx-store\" :id #uuid \"550e8400-e29b-41d4-a716-446655440000\"}
                             :mmap-dir \"/tmp/idx-mmap\"
                             :crypto-hash? true}))
     (def idx (insert idx (float-array (repeat 128 1.0))))
     (sync! idx)
     (get-commit-hash idx)  ; => #uuid \"...\""
  [idx]
  (when (p/crypto-hash? idx)
    (p/current-commit idx)))

(defn crypto-hash?
  "Check if index is in crypto-hash mode.

   When enabled, each sync! computes a commit hash that can be used
   for auditability and verification from cold storage."
  [idx]
  (boolean (p/crypto-hash? idx)))

;; -----------------------------------------------------------------------------
;; Cold Storage Verification

(defn verify-from-cold
  "Verify index integrity from cold storage (konserve only).

   Reads all vector and edge chunks from konserve, recomputes their hashes,
   and verifies the commit chain. Does not use mmap cache.

   Args:
     store-config - Konserve store config map (must include :id)
     branch       - Branch to verify (default :main)

   Returns:
     {:valid? true/false :vectors-verified N :edges-verified N ...}"
  ([store-config]
   (verify-from-cold store-config :main))
  ([store-config branch & {:keys [store]}]
   (let [store-config (when store-config (storage/normalize-store-config store-config))
         edge-store (or store
                        (when store-config (storage/connect-store-sync store-config))
                        (throw (ex-info "verify-from-cold requires store-config or :store"
                                        {:hint "Pass a Konserve store-config including :id"})))
         snapshot (k/get edge-store branch nil {:sync? true})
         ;; Only crypto-hash commits store an :edges-commit-hash. Checking it as
         ;; well keeps an altered setting in the snapshot from switching the
         ;; verification off.
         crypto-hash? (or (contains? snapshot :edges-commit-hash)
                          (:crypto-hash? (storage/index-config edge-store snapshot)))]
     (if-not snapshot
       {:valid? false :error :branch-not-found :branch branch}
       (if-not crypto-hash?
         {:valid? true :note "Index not in crypto-hash mode, nothing to verify"}
         ;; When crypto-hash? enabled, commit-id IS the merkle hash
         (let [{:keys [commit-id vector-count vectors-addr-pss-root edges-addr-pss-root]} snapshot
               pss-storage (storage/create-storage edge-store {:crypto-hash? crypto-hash?})
               vectors-addr-map (if vectors-addr-pss-root
                                  (storage/address-pss-to-map
                                   (storage/restore-address-pss vectors-addr-pss-root pss-storage))
                                  {})
               edges-addr-map (if edges-addr-pss-root
                                (storage/address-pss-to-map
                                 (storage/restore-address-pss edges-addr-pss-root pss-storage))
                                {})
               vectors-result (vectors/verify-vectors-from-cold edge-store vectors-addr-map vector-count)
               edges-result (edges/verify-edges-from-cold edge-store edges-addr-map)]
           (cond
             (not (:valid? vectors-result))
             {:valid? false :error :vectors-invalid :vectors-result vectors-result}

             (not (:valid? edges-result))
             {:valid? false :error :edges-invalid :edges-result edges-result}

             :else
             ;; SECOND HALF OF VERIFICATION, and the half that was missing.
             ;; Re-hashing the chunks proves the bytes are intact; it says
             ;; nothing about the commit that names them. Every snapshot field
             ;; — the entrypoint, the max level, the counts, and the PSS roots
             ;; pointing at the metadata and address trees — could be rewritten
             ;; and this function still returned {:valid? true}. Recomputing the
             ;; id from the stored snapshot and comparing it to the stored id is
             ;; what closes that.
             (let [recomputed (hash-index-commit (first (:parents snapshot))
                                                 (:vectors-commit-hash snapshot)
                                                 (:edges-commit-hash snapshot)
                                                 snapshot)]
               (if-not (= commit-id recomputed)
                 {:valid? false
                  :error :commit-hash-mismatch
                  :commit-id commit-id
                  :recomputed recomputed
                  :note "the commit does not hash to its own id: a snapshot field was altered"}
                 {:valid? true
                  :vectors-verified (:chunks-verified vectors-result)
                  :edges-verified (:chunks-verified edges-result)
                  :commit-id commit-id})))))))))
