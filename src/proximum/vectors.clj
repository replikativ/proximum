(ns proximum.vectors
  "Konserve-backed vector storage with mmap cache.

   Dual storage model:
   - Konserve: source of truth, distributed via konserve-sync
   - Local mmap: runtime cache for fast SIMD access

   Async write pipeline:
   - append! writes to mmap immediately (fast path)
   - Chunks written to konserve asynchronously on completion
   - sync! waits for all pending writes, then writes metadata

   On open: loads chunks from konserve into local mmap (with optional reuse)

   Storage layout (konserve):
     [:vectors :chunk uuid] - byte[] of vectors (uuid = chunk-id or merkle hash)
     (Note: Per-branch metadata stored in snapshots by persistence/sync!)
     ...

   Merkle mode (crypto-hash? = true):
   - Chunk storage key = hash(chunk-content) (content-addressed)
   - chunk-address-map tracks {chunk-id -> hash-uuid}
   - Enables automatic integrity verification and deduplication

   Mmap header format (64 bytes):
     Bytes 0-3:   magic 'PVDB'
     Bytes 4-7:   version (int) = 1
     Bytes 8-15:  count (long) - last synced count
     Bytes 16-23: dim (long)
     Bytes 24-31: chunk-size (long)
     Bytes 32-63: reserved
     Byte 64+:    vector data"
  (:require
   [proximum.fetch :as fetch]
   [proximum.logging :as log]
   [proximum.writes :as writes]
   [konserve.core :as k]
   [proximum.distance :as dist]
   [clojure.core.async :as a]
   [hasch.core :as hasch])
  (:import [jdk.incubator.vector FloatVector VectorOperators]
           [java.nio ByteBuffer ByteOrder MappedByteBuffer]
           [java.nio.channels FileChannel FileChannel$MapMode]
           [java.io RandomAccessFile File]
           [java.lang.foreign Arena MemorySegment ValueLayout ValueLayout$OfFloat]))

;; Default chunk size: 1000 vectors per chunk
(def ^:const DEFAULT-CHUNK-SIZE 1000)

;; Default initial capacity for mmap (10M vectors, sparse allocation)
(def ^:const DEFAULT-CAPACITY 10000000)

;; Mmap header constants
(def ^:const HEADER-SIZE 64)
(def ^:const HEADER-VERSION 1)
(def ^{:private true :tag "[B"} HEADER-MAGIC (.getBytes "PVDB"))

;; Header field offsets
(def ^:const OFFSET-MAGIC 0)
(def ^:const OFFSET-VERSION 4)
(def ^:const OFFSET-COUNT 8)
(def ^:const OFFSET-DIM 16)
(def ^:const OFFSET-CHUNK-SIZE 24)

;; Commit id of the branch state this file's contents correspond to, stamped by
;; sync!. An all-zero id means "written before this field existed, or never
;; synced" and is never trusted. Previously reserved bytes; files written by
;; older versions read as all-zero, which is the conservative answer.
(def ^:const OFFSET-COMMIT-MSB 32)
(def ^:const OFFSET-COMMIT-LSB 40)

(defn max-capacity-for-dim
  "Largest capacity whose mmap file can still be mapped, for a given dim.

   create-mmap-file maps the whole file through FileChannel.map, which returns a
   MappedByteBuffer and therefore cannot exceed Integer/MAX_VALUE bytes. Since a
   vector costs dim*4 bytes, that caps capacity at (2^31-1 - HEADER-SIZE)/(dim*4)
   - about 699k at dim 768. Exceeding it fails inside the JDK with
   \"Size exceeds Integer.MAX_VALUE\", which says nothing about dim or capacity."
  ^long [^long dim]
  (quot (- Integer/MAX_VALUE HEADER-SIZE) (* dim 4)))

;; -----------------------------------------------------------------------------
;; Content-Based Hashing (for :crypto-hash? mode)
;; Uses hasch library which provides SHA-512 based content hashing

(defn hash-chunk
  "Hash a chunk's bytes to UUID using hasch (SHA-512 based)."
  [^bytes data]
  (hasch/uuid data))

(defn hash-commit
  "Compute commit hash from parent hash and new chunk hashes.
   commit-hash = hash(parent-hash + new-chunk-hashes)
   This chains commits like git, enabling incremental verification."
  [parent-hash new-chunk-hashes]
  (hasch/uuid {:parent parent-hash
               :chunks (vec new-chunk-hashes)}))

(defn- generate-chunk-address
  "Generate a unique storage address for a vector chunk.
   In non-crypto mode, uses random UUID."
  []
  (java.util.UUID/randomUUID))

(defn- chunk-key
  "Generate konserve key for a vector chunk.
   Always uses [:vectors :chunk <uuid>] format for consistency."
  [addr]
  [:vectors :chunk addr])

(defrecord MmapResource
           [mmap-path mmap-buf mem-segment arena delete-on-last? refs closed?
            linear-tip
            claim ;; keeps other stores of this process off the file
            ])

(defrecord VectorStore
           [store          ;; konserve store
            dim            ;; vector dimensionality
            chunk-size     ;; vectors per chunk (for konserve)
            count-atom     ;; atom holding current count (may be ahead of konserve)
            write-buffer   ;; atom: vectors pending write to current chunk
            pending-writes ;; atom: #{pending chunk writes}, see proximum.writes
   ;; Mmap cache fields
            mmap-path      ;; path to mmap file (user-provided or temp)
            owns-mmap-file? ;; true when WE generated the path, so close! may
                            ;; delete it. A caller-supplied file is a cache to
                            ;; be reused on next open, never ours to remove.
            mmap-buf       ;; MappedByteBuffer
            mem-segment    ;; MemorySegment for SIMD
            arena          ;; Arena for MemorySegment lifecycle (ofShared for proper cleanup)
            capacity       ;; current mmap capacity
   ;; Crypto-hash fields (for auditability / merkle)
            crypto-hash?        ;; boolean: enable content-based hashing
            commit-hash         ;; atom: current commit hash (chained from parent + new chunks)
            pending-chunk-hashes ;; atom: [hash ...] for chunks written since last sync
            chunk-address-map   ;; atom: {chunk-id -> hash-uuid} for merkle addressing
            close-result        ;; atom: nil or the one shared close completion channel
            active-leases       ;; atom: native cursors using the shared Arena
            cleanup-started?    ;; atom: close cleanup launched exactly once
            mmap-resource       ;; ref-counted mapping shared by one linear lineage
            linear-parent       ;; previous logical handle in this mmap lineage
            expunged            ;; atom: {chunk-id #{vector-index}} erased by
                                ;; expunge! but still present in the mmap
            ])

(def ^:private ^java.util.HashMap file-claims
  "Canonical path -> WeakReference to the claim of the store that has the file
   mapped. Guarded by its own monitor. Weak, so that an index that was dropped
   without being closed does not block its file."
  (java.util.HashMap.))

(defn- claim-file!
  "Reserve the mmap file for one store and its linear generations.

   They write and erase vectors in the file, which another store on the same
   file would see: the second handle on a branch, or an index of another store
   with the same `:mmap-dir`. When `path` is taken, or nil, this reserves a new
   file that is deleted when the store is closed.
   Returns {:path :claim :disposable?}."
  [path]
  (locking file-claims
    (.removeIf (.entrySet file-claims)
               (reify java.util.function.Predicate
                 (test [_ entry]
                   (nil? (.get ^java.lang.ref.WeakReference
                          (.getValue ^java.util.Map$Entry entry))))))
    (let [canonical #(.getCanonicalPath (File. ^String %))
          free? (and path (not (.containsKey file-claims (canonical path))))
          path (cond
                 free? path
                 path (str path "." (java.util.UUID/randomUUID))
                 ;; UUID, not currentTimeMillis: two loads in the same
                 ;; millisecond would otherwise share one file.
                 :else (str (System/getProperty "java.io.tmpdir")
                            "/vectors-" (java.util.UUID/randomUUID) ".mmap"))
          claim (Object.)]
      (.put file-claims (canonical path) (java.lang.ref.WeakReference. claim))
      {:path path :claim claim :disposable? (not free?)})))

(defn- release-file!
  "Give up a claim. Delete a disposable file before this: afterwards another
   store may be using the path."
  [path claim]
  (locking file-claims
    (let [canonical (.getCanonicalPath (File. ^String path))
          ^java.lang.ref.WeakReference holder (.get file-claims canonical)]
      (when (and holder (identical? claim (.get holder)))
        (.remove file-claims canonical))))
  nil)

(defn- abandon-file!
  "Give up a claim whose store could not be opened."
  [{:keys [path claim disposable?]}]
  (when disposable?
    (.delete (File. ^String path)))
  (release-file! path claim))

(defn- mmap-resource
  [{:keys [path claim disposable?]} mmap-buf mem-segment arena]
  (->MmapResource path mmap-buf mem-segment arena
                  (atom disposable?) (atom 1) (atom false)
                  (atom nil) claim))

(defn- chunk-id
  "Get chunk ID for a vector index."
  ^long [^long idx ^long chunk-size]
  (quot idx chunk-size))

(defn- idx-in-chunk
  "Get position within chunk for a vector index."
  ^long [^long idx ^long chunk-size]
  (rem idx chunk-size))

(defn- vector-offset
  "Calculate byte offset for vector at given index in mmap."
  ^long [^long dim ^long idx]
  (+ HEADER-SIZE (* idx dim 4)))

;; -----------------------------------------------------------------------------
;; Mmap Header Operations

(defn- write-header!
  "Write full header to mmap buffer.

   The commit id is zeroed: the file's contents do not correspond to any
   committed state until sync! stamps one."
  [^MappedByteBuffer buf ^long count ^long dim ^long chunk-size]
  (locking buf
    (.position buf 0)
    (.put buf HEADER-MAGIC)
    (.putInt buf HEADER-VERSION)
    (.putLong buf count)
    (.putLong buf dim)
    (.putLong buf chunk-size)
    (.putLong buf OFFSET-COMMIT-MSB 0)
    (.putLong buf OFFSET-COMMIT-LSB 0)))

(defn update-header-count!
  "Update only the count field in header (at fixed offset)."
  [^MappedByteBuffer buf ^long count]
  (.putLong buf OFFSET-COUNT count))

(defn update-header-commit!
  "Stamp the commit id this file's contents correspond to.

   Call this only once the commit is durable: on the next open, a file whose
   stamp matches the branch snapshot is trusted up to its header count, and a
   file that does not match is reloaded from konserve. Passing nil clears the
   stamp, which makes the file untrusted."
  [^MappedByteBuffer buf commit-id]
  (locking buf
    (if commit-id
      (do (.putLong buf OFFSET-COMMIT-MSB (.getMostSignificantBits ^java.util.UUID commit-id))
          (.putLong buf OFFSET-COMMIT-LSB (.getLeastSignificantBits ^java.util.UUID commit-id)))
      (do (.putLong buf OFFSET-COMMIT-MSB 0)
          (.putLong buf OFFSET-COMMIT-LSB 0)))))

(defn- read-header
  "Read header from mmap buffer. Returns nil if invalid.

   :commit-id is nil for an all-zero stamp - a file written before the field
   existed, or one that has never been synced."
  [^MappedByteBuffer buf]
  (locking buf
    (.position buf 0)
    (let [magic (byte-array 4)
          _ (.get buf magic)
          magic-str (String. magic)]
      (when (= magic-str "PVDB")
        (let [version (.getInt buf)]
          (when (= version HEADER-VERSION)
            (let [count (.getLong buf)
                  dim (.getLong buf)
                  chunk-size (.getLong buf)
                  msb (.getLong buf OFFSET-COMMIT-MSB)
                  lsb (.getLong buf OFFSET-COMMIT-LSB)]
              {:version version
               :count count
               :dim dim
               :chunk-size chunk-size
               :commit-id (when-not (and (zero? msb) (zero? lsb))
                            (java.util.UUID. msb lsb))})))))))

;; -----------------------------------------------------------------------------
;; Mmap File Operations

(defn- create-mmap-file
  "Create and map a new mmap file for vectors.
   Writes header with initial count=0.
   Uses Arena.ofShared() for proper resource lifecycle - arena must be closed explicitly."
  [^String path ^long dim ^long chunk-size ^long capacity]
  (let [file (File. path)
        ;; Create the containing directory. RandomAccessFile "rw" creates the
        ;; FILE but not its parents, so this used to work only because
        ;; :mmap-dir happened to be a directory something else had made — the
        ;; Java builder pointed it at the konserve store path, which konserve
        ;; created on connect. Callers should not have to pre-create it.
        _ (when-let [parent (.getParentFile file)] (.mkdirs parent))
        file-size (+ HEADER-SIZE (* capacity dim 4))
        raf (RandomAccessFile. file "rw")
        _ (.setLength raf file-size)
        channel (.getChannel raf)
        ;; Use ofShared() instead of global() for explicit lifecycle management
        arena (Arena/ofShared)
        mmap-buf (.map channel FileChannel$MapMode/READ_WRITE 0 file-size)
        mem-seg (.map channel FileChannel$MapMode/READ_WRITE 0 file-size arena)]
    (.order mmap-buf ByteOrder/LITTLE_ENDIAN)
    (.close raf)
    ;; Write initial header
    (write-header! mmap-buf 0 dim chunk-size)
    {:mmap-buf mmap-buf
     :mem-segment mem-seg
     :arena arena
     :capacity capacity}))

(defn- open-existing-mmap
  "Open an existing mmap file. Returns nil if file doesn't exist or invalid header.
   Uses Arena.ofShared() for proper resource lifecycle - arena must be closed explicitly."
  [^String path]
  (let [file (File. path)]
    ;; Require a full header up front: RandomAccessFile "rw" CREATES the file,
    ;; so an exists-then-open check turns a file deleted in between into a
    ;; brand-new 0-byte one, which then fails deep in read-header with a
    ;; BufferUnderflowException instead of being treated as "no cache here".
    (when (and (.exists file) (>= (.length file) (long HEADER-SIZE)))
      (let [raf (RandomAccessFile. file "rw")
            file-size (.length raf)
            channel (.getChannel raf)
            ;; Use ofShared() instead of global() for explicit lifecycle management
            arena (Arena/ofShared)
            mmap-buf (.map channel FileChannel$MapMode/READ_WRITE 0 file-size)
            mem-seg (.map channel FileChannel$MapMode/READ_WRITE 0 file-size arena)]
        (.order mmap-buf ByteOrder/LITTLE_ENDIAN)
        (.close raf)
        (if-let [header (read-header mmap-buf)]
          {:mmap-buf mmap-buf
           :mem-segment mem-seg
           :arena arena
           :header header
           :capacity (quot (- file-size HEADER-SIZE) (* (:dim header) 4))}
          ;; Bad magic or version: release the mapping before giving up. A
          ;; shared Arena has no cleaner, so returning nil here used to retain
          ;; the mapping for the life of the process - the same leak the caller
          ;; fixes for the mapping it declines to adopt.
          (do (.close arena)
              nil))))))

(defn- ensure-mmap-capacity
  "Ensure mmap has enough capacity, creating new file if needed."
  [existing-mmap path dim chunk-size required-capacity]
  (if (and existing-mmap (>= (:capacity existing-mmap) required-capacity))
    existing-mmap
    (create-mmap-file path dim chunk-size required-capacity)))

(defn- write-vector-to-mmap!
  "Write a single vector to the mmap buffer."
  [^MappedByteBuffer buf ^long dim ^long idx ^floats vector]
  (let [offset (int (vector-offset dim idx))]
    (locking buf
      (.position buf offset)
      (dotimes [i dim]
        (.putFloat buf (aget vector i))))))

(defn- load-chunk-bytes-to-mmap!
  "Load a chunk's bytes directly into mmap at correct offset."
  [^MappedByteBuffer buf dim chunk-size chunk-id ^bytes data]
  (let [start-idx (* (long chunk-id) (long chunk-size))
        offset (int (vector-offset (long dim) start-idx))
        src-buf (ByteBuffer/wrap data)]
    (.order src-buf ByteOrder/LITTLE_ENDIAN)
    (locking buf
      (.position buf offset)
      ;; Copy bytes directly
      (let [n-bytes (alength data)]
        (dotimes [i n-bytes]
          (.put buf (.get src-buf)))))))

(defn create-store*
  "Internal: Create a new vector store with mmap cache.
   Called only from create-index. All params required."
  [store dim chunk-size capacity mmap-path crypto-hash?]
  (let [{actual-mmap-path :path :keys [disposable?] :as file} (claim-file! mmap-path)
        {:keys [mmap-buf mem-segment arena]}
        (try
          (create-mmap-file actual-mmap-path dim chunk-size capacity)
          (catch Throwable failure
            (abandon-file! file)
            (throw failure)))
        resource (mmap-resource file mmap-buf mem-segment arena)
        vs (->VectorStore
            store
            dim
            chunk-size
            (atom 0)
            (atom [])           ;; write-buffer
            (atom #{})          ;; pending-writes
            actual-mmap-path
            disposable?         ;; owns-mmap-file?
            mmap-buf
            mem-segment
            arena
            capacity
            crypto-hash?
            (when crypto-hash? (atom nil))   ;; commit-hash
            (when crypto-hash? (atom []))    ;; pending-chunk-hashes
            (atom {})                          ;; chunk-address-map (always, for PSS storage)
            (atom nil)                         ;; close-result
            (atom 0)                           ;; active-leases
            (atom false)                       ;; cleanup-started?
            resource
            nil                                ;; linear-parent
            (atom {}))]                        ;; expunged
    (reset! (:linear-tip resource) vs)
    vs))

(defn copy-mmap-for-branch!
  "Copy mmap file for a new branch using reflink if supported.

   Args:
     src-path        - Source mmap file path
     dst-path        - Destination mmap file path
     reflink-supported - Boolean indicating if reflink is supported

   Returns:
     {:copied true, :reflink true/false} on success
     Throws on failure."
  [^String src-path ^String dst-path reflink-supported]
  (let [src-file (File. src-path)]
    (when-not (.exists src-file)
      (throw (ex-info "Source mmap file does not exist" {:src-path src-path})))

    (let [cp-args (if reflink-supported
                    ["cp" "--reflink=auto" src-path dst-path]
                    ["cp" src-path dst-path])
          proc (.start (ProcessBuilder. ^java.util.List cp-args))
          exit-code (.waitFor proc)]
      (when-not (zero? exit-code)
        (throw (ex-info "Failed to copy mmap file"
                        {:src-path src-path
                         :dst-path dst-path
                         :exit-code exit-code})))
      {:copied true :reflink reflink-supported})))

(defn- open-claimed-store
  "`open-store*` on a file that `claim-file!` reserved."
  [{actual-mmap-path :path :keys [disposable?] :as file}
   store dim chunk-size crypto-hash? address-map vector-count commit-hash
   capacity snapshot-commit-id {:keys [fetch-width] :or {fetch-width fetch/default-width}}]
  (let [;; Determine capacity needed. The created capacity governs, so a
       ;; restored index has exactly the ceiling it was created with:
       ;;   - sizing below it stranded appends at count + headroom, which on
       ;;     hosts where the mmap cache does not survive a restart reset the
       ;;     ceiling on every boot ("Index capacity exceeded" far below the
       ;;     configured :capacity, with :utilization reported against that
       ;;     phantom ceiling rather than the real one)
       ;;   - sizing above it let appends past :max-nodes through the guard in
       ;;     hnsw/insert and blow up inside PersistentEdgeIndex with a raw
       ;;     ArrayIndexOutOfBoundsException instead of the intended error
       ;; The mmap file is sparse, so sizing to the created capacity costs disk
       ;; only as live vectors land - though the apparent size is the full
       ;; capacity, which quotas and backup tools do see.
        extra-capacity 10000
        _ (when (and capacity (> vector-count (long capacity)))
           ;; Sizing up to fit would produce a store that loads and then breaks:
           ;; the PersistentEdgeIndex is built at :max-nodes, so the first
           ;; search past it throws ArrayIndexOutOfBoundsException. Refuse
           ;; instead, in line with the config validation in restore-index.
            (throw (ex-info "Stored vector count exceeds the index's created capacity"
                            {:vector-count vector-count
                             :capacity (long capacity)
                             :hint "The snapshot and the index config disagree; the store looks corrupt or hand-edited"})))
        required-capacity (if capacity
                            (long capacity)
                            (+ vector-count extra-capacity))
       ;; Create or reuse mmap
        existing-mmap (open-existing-mmap actual-mmap-path)
       ;; Check if existing mmap is compatible
        mmap-compatible? (and existing-mmap
                              (= dim (get-in existing-mmap [:header :dim]))
                              (= chunk-size (get-in existing-mmap [:header :chunk-size])))
        mmap-header-count (if mmap-compatible?
                            (get-in existing-mmap [:header :count])
                            0)
        reuse-existing? (and mmap-compatible?
                             (>= (:capacity existing-mmap) required-capacity))
       ;; Release a mapping we opened but are not adopting: a shared Arena has
       ;; no cleaner, so dropping it on the floor retains the mapping (and its
       ;; address space) for the life of the process.
        _ (when (and existing-mmap (not reuse-existing?))
            (.close ^Arena (:arena existing-mmap)))
       ;; Bind the FILE's capacity separately - it is not the index's ceiling.
       ;; A file written before restores honoured the created capacity is
       ;; routinely larger than :max-nodes, and adopting its size here is what
       ;; let appends past :max-nodes through the guard in hnsw/insert.
        {:keys [mmap-buf mem-segment arena] file-capacity :capacity}
        (if reuse-existing?
          existing-mmap
          (create-mmap-file actual-mmap-path dim chunk-size required-capacity))
       ;; The created capacity governs whenever we know it, however big the
       ;; file underneath happens to be.
        store-capacity (if capacity required-capacity file-capacity)
        resource (mmap-resource file mmap-buf mem-segment arena)
       ;; Load chunks from konserve that the mmap does not already hold.
       ;; Gate on reuse-existing?, NOT mmap-compatible?: when the mapping is
       ;; rejected (too small) we recreate it, but create-mmap-file setLengths
       ;; the same path rather than zeroing it, so the old bytes are still
       ;; there. Trusting the rejected file's header count then skips reloading
       ;; chunks the caller never validated - serving whatever happened to be
       ;; in that file. Only a mapping we actually adopted may be trusted.
       ;;
       ;; ...and only when the file's contents belong to THIS branch state.
       ;; Skipping a chunk means serving it from the file instead of konserve,
       ;; which is sound exactly when the file is a prefix of this lineage.
       ;; Nothing established that before: a file left by another store sharing
       ;; the :mmap-dir, or by a lineage since rewound with reset!, was trusted
       ;; on its header count alone and served another index's vectors.
       ;; sync! stamps the commit id the contents correspond to, so requiring
       ;; it to equal the branch snapshot's is a positive identity check rather
       ;; than an inference. An unstamped file (written before this field, or
       ;; never synced) is never trusted. A mismatch costs a reload from
       ;; konserve, which is the source of truth - being wrong here is slow,
       ;; not incorrect.
        cache-belongs? (and reuse-existing?
                            (some? snapshot-commit-id)
                            (= snapshot-commit-id
                               (get-in existing-mmap [:header :commit-id])))
        start-chunk (if cache-belongs?
                      (chunk-id mmap-header-count chunk-size)
                      0)
        end-chunk (if (zero? vector-count)
                    0
                    (inc (chunk-id (dec vector-count) chunk-size)))]
   ;; Load missing chunks using address-map: FETCH in parallel, APPLY serially
   ;; (see proximum.fetch). Every chunk lands at its own mmap offset, but the
   ;; buffer writes stay on this one thread anyway — only the konserve reads,
   ;; which are the cost, fan out.
   ;; A chunk that cannot be loaded is an error: its vectors would read as
   ;; zeros. Release the mapping then, since nobody owns it yet.
    (try
      (let [chunk-data (fetch/fetch-all!
                        store
                        (for [cid (range start-chunk end-chunk)]
                          [cid (chunk-key (get address-map cid))])
                        fetch-width)]
        (doseq [[cid data] chunk-data]
          (load-chunk-bytes-to-mmap! mmap-buf dim chunk-size cid data)))
      (catch Throwable failure
        (.close ^Arena arena)
        (throw failure)))
   ;; Loading rewrote the file, so restamp it to describe what it now holds.
   ;;
   ;; The stamp has to track CONTENTS, not the last sync. Opening an older or
   ;; diverged commit loads that commit's chunks into this branch's file while
   ;; leaving the previous stamp in place - after which the branch head's next
   ;; open would trust its own stamp and be served the other lineage's vectors.
   ;; (Reproduced: reset! a branch, diverge, load-commit the abandoned commit,
   ;; reopen the head - it served the abandoned lineage.) Stamping here keeps
   ;; the invariant "the header describes the bytes", so time travel merely
   ;; costs the head a reload on its next open instead of corrupting it.
   ;;
   ;; It also means a read-only consumer that never syncs still gets a usable
   ;; cache from its second open onward.
    (when (and snapshot-commit-id (not cache-belongs?))
      (update-header-count! mmap-buf vector-count)
      (update-header-commit! mmap-buf snapshot-commit-id)
      (.force ^MappedByteBuffer mmap-buf))
    (let [vs (->VectorStore
              store
              dim
              chunk-size
              (atom vector-count)
              (atom [])
              (atom #{})
              actual-mmap-path
              disposable?                    ;; owns-mmap-file?
              mmap-buf
              mem-segment
              arena
              store-capacity
              crypto-hash?
              (when crypto-hash? (atom commit-hash))
              (when crypto-hash? (atom []))
              (atom (or address-map {}))     ;; Always create chunk-address-map
              (atom nil)                     ;; close-result
              (atom 0)                       ;; active-leases
              (atom false)                   ;; cleanup-started?
              resource
              nil                            ;; linear-parent
              (atom {}))]                    ;; expunged
      (reset! (:linear-tip resource) vs)
      vs)))

(defn open-store*
  "Internal: Open an existing vector store. All params required.
   Called only from restore-index-from-snapshot and branch!.

   `capacity` is the index's created capacity (:max-nodes in its config),
   which is the authority on how large the index may grow - the same value
   restore-index sizes the PersistentEdgeIndex from. Pass nil only when no
   config is available, in which case sizing falls back to the vector count
   plus a fixed headroom.

   Another open store of this process keeps `mmap-path` to itself; this one then
   uses a new file next to it, loaded from konserve.

   Options:
     :fetch-width - chunks read from konserve at a time
     :copy-from   - {:path :reflink?}, a mmap file to start from"
  ([store dim chunk-size crypto-hash? mmap-path address-map vector-count commit-hash
    capacity snapshot-commit-id]
   (open-store* store dim chunk-size crypto-hash? mmap-path address-map vector-count
                commit-hash capacity snapshot-commit-id {}))
  ([store dim chunk-size crypto-hash? mmap-path address-map vector-count commit-hash
    capacity snapshot-commit-id {:keys [copy-from] :as opts}]
   (let [file (claim-file! mmap-path)]
     (try
       (when copy-from
         (copy-mmap-for-branch! (:path copy-from) (:path file) (:reflink? copy-from)))
       (open-claimed-store file store dim chunk-size crypto-hash? address-map
                           vector-count commit-hash capacity snapshot-commit-id opts)
       (catch Throwable failure
         (abandon-file! file)
         (throw failure))))))

(defn- read-chunk-bytes
  "The bytes of the first `n` vectors of a chunk, from the mmap, with expunged
   vectors and those at `extra-expunged` as zeros. The store and the mmap use
   the same layout."
  ^bytes [^VectorStore vs cid n extra-expunged]
  (let [dim (long (:dim vs))
        first-idx (* (long cid) (long (:chunk-size vs)))
        end-idx (+ first-idx (long n))
        ;; Before the mmap: an entry disappears only after its vector has been
        ;; overwritten there.
        expunged (get @(:expunged vs) cid)
        data (byte-array (* (long n) dim 4))
        ^MappedByteBuffer local-buf (.duplicate ^MappedByteBuffer (:mmap-buf vs))]
    (.position local-buf (int (vector-offset dim first-idx)))
    (.get local-buf data)
    (doseq [idx (concat expunged extra-expunged)
            :let [idx (long idx)]
            :when (< idx end-idx)]
      (let [from (* (- idx first-idx) dim 4)]
        (java.util.Arrays/fill data (int from) (int (+ from (* dim 4))) (byte 0))))
    data))

(defn- write-chunk-async!
  "Write the first `n` vectors of a chunk to konserve, track the write and
   return it."
  [^VectorStore vs cid addr ^bytes chunk-bytes n]
  (let [write (writes/start! (:store vs) (chunk-key addr) chunk-bytes
                             {:chunk-id cid :address addr :vectors n})]
    (swap! (:pending-writes vs) conj write)
    write))

(defn- write-new-chunk-version!
  "Write the current content of a chunk under a new address and return the
   write. Caller must hold lock on vs.

   The content comes from the mmap: append! has written buffered vectors there,
   next to those an earlier flush persisted. Reading the earlier part back from
   konserve instead would miss it while its write is still in flight or has
   failed.

   Vectors at the indices `expunged` become zeros, in this and all later
   versions. They are recorded only once the write is under way: a vector that
   is recorded without a new version would be taken for erased."
  [^VectorStore vs cid expunged]
  (let [chunk-size (long (:chunk-size vs))
        n (min chunk-size (- (long @(:count-atom vs)) (* (long cid) chunk-size)))
        chunk-bytes (read-chunk-bytes vs cid n expunged)
        ;; In merkle mode: address = hash(content)
        ;; In normal mode: address = random UUID
        new-addr (if (:crypto-hash? vs)
                   (hash-chunk chunk-bytes)
                   (generate-chunk-address))
        write (write-chunk-async! vs cid new-addr chunk-bytes n)]
    ;; Track hash (merkle mode only) and update address map (always)
    (when (:crypto-hash? vs)
      (swap! (:pending-chunk-hashes vs) conj new-addr))
    (swap! (:chunk-address-map vs) assoc cid new-addr)
    (when (seq expunged)
      (swap! (:expunged vs) update cid (fnil into #{}) expunged))
    write))

(defn- buffered-chunk-ids
  "The chunks that the buffered vectors belong to. More than one only when
   writing a full chunk threw."
  [^VectorStore vs]
  (when-let [buffer (seq @(:write-buffer vs))]
    (let [end (long @(:count-atom vs))]
      (range (chunk-id (- end (count buffer)) (:chunk-size vs))
             (inc (chunk-id (dec end) (:chunk-size vs)))))))

(defn- flush-write-buffer-async!
  "Flush pending vectors to konserve asynchronously.
   Starts the write and adds it to pending-writes.
   Does NOT wait or update metadata - that happens on sync!.

   Thread-safe: caller must hold lock on vs.

   When crypto-hash? is true:
   - Computes content hash for each chunk
   - Tracks hashes in pending-chunk-hashes for commit computation"
  [^VectorStore vs]
  (when-let [cids (buffered-chunk-ids vs)]
    (doseq [cid cids]
      (write-new-chunk-version! vs cid nil))
    (reset! (:write-buffer vs) [])))

(defn- retry-failed-writes!
  "Start failed chunk writes again, with the same address and content. A chunk
   that has a newer version by now is dropped. Caller must hold lock on vs."
  [^VectorStore vs]
  (doseq [{cid :chunk-id addr :address n :vectors :as write} @(:pending-writes vs)
          :let [failure (writes/failure write)]
          :when failure]
    (when (= addr (get @(:chunk-address-map vs) cid))
      (log/warn :proximum/sync "Retrying a failed vector chunk write"
                {:chunk-id cid :error (ex-message failure)})
      (write-chunk-async! vs cid addr
                          (read-chunk-bytes vs cid n nil)
                          n))
    ;; Only now: if the retry could not even start, the failure must stay.
    (swap! (:pending-writes vs) disj write)))

(defn flush-async!
  "Start writing everything konserve does not have yet, including chunks whose
   earlier write failed.

   Returns what a commit may refer to once `await-writes!` has succeeded for
   `:writes`: `:vector-count` vectors, the `:address-map` and, in merkle mode,
   the `:chunk-hashes`. A vector appended after this call belongs to the next
   commit; the current address map may already name a chunk for it that nobody
   has awaited."
  [^VectorStore vs]
  (locking vs
    (retry-failed-writes! vs)
    (flush-write-buffer-async! vs)
    {:writes @(:pending-writes vs)
     :vector-count @(:count-atom vs)
     :address-map @(:chunk-address-map vs)
     :chunk-hashes (when (:crypto-hash? vs) @(:pending-chunk-hashes vs))}))

(defn await-writes!
  "A channel that delivers `:ok` once `pending` has landed, or a Throwable.
   Failed writes stay pending, so that the next flush starts them again."
  [^VectorStore vs pending]
  (a/go
    (let [outcome (a/<! (writes/await-all pending))]
      (swap! (:pending-writes vs)
             #(reduce disj % (remove writes/failure pending)))
      outcome)))

(defn commit-chunk-hashes!
  "Chain `chunk-hashes`, as captured by `flush-async!`, onto the commit hash and
   return it; nil unless in merkle mode."
  [^VectorStore vs chunk-hashes]
  (when (:crypto-hash? vs)
    (locking vs
      (let [pending @(:pending-chunk-hashes vs)
            n (count chunk-hashes)]
        ;; Not at the front any more: an overlapping sync has committed them.
        (when (and (pos? n) (= chunk-hashes (take n pending)))
          (swap! (:commit-hash vs) hash-commit chunk-hashes)
          (reset! (:pending-chunk-hashes vs) (vec (drop n pending)))))
      @(:commit-hash vs))))

(defn append!
  "Append a vector to the store.

   Writes to mmap immediately (fast path).
   Buffers for konserve, flushes chunk asynchronously on completion.
   Call sync! to ensure all writes are committed.

   Thread-safe: locks on the VectorStore to ensure slot allocation and
   buffer writes happen atomically, maintaining correct order for
   konserve persistence.

   Args:
     vs     - VectorStore
     vector - float array

   Returns:
     Index of the appended vector"
  [^VectorStore vs ^floats vector]
  (locking vs
    (let [count-atom (:count-atom vs)
          capacity (:capacity vs)
          dim (:dim vs)
          chunk-size (:chunk-size vs)
          idx (long @count-atom)]
      (when (>= idx capacity)
        (throw (ex-info "Mmap capacity exceeded" {:capacity capacity :idx idx})))
      ;; A linear generation shares its parent's mmap and continues at the
      ;; parent's count. While it is open the parent must not append: both
      ;; would claim the same next slot and the later write would replace the
      ;; other's vector. Deriving already requires the tip; appending did not.
      (when-let [resource (:mmap-resource vs)]
        (locking resource
          (let [tip @(:linear-tip resource)]
            (when (and tip (not (identical? vs tip)))
              (throw (ex-info "This vector store has an open linear generation; it cannot be appended to until that generation is closed"
                              {:reason :vector-store-not-linear-tip
                               :mmap-path (:mmap-path vs)}))))))
      ;; Write to mmap immediately (for fast reads)
      (write-vector-to-mmap! (:mmap-buf vs) dim idx vector)
      ;; Add to write buffer for konserve (order now matches slot order)
      (swap! (:write-buffer vs) conj vector)
      ;; Increment count
      (swap! count-atom inc)
      ;; Flush to konserve ASYNC if chunk is complete
      (when (zero? (idx-in-chunk (inc idx) chunk-size))
        (flush-write-buffer-async! vs))
      idx)))

(defn get-vector
  "Retrieve a vector by index.

   Reads directly from mmap cache (fast path).

   Args:
     vs  - VectorStore
     idx - Vector index

   Returns:
     float array"
  ^floats [^VectorStore vs ^long idx]
  (let [dim (long (:dim vs))
        offset (vector-offset dim idx)
        ^MappedByteBuffer buf (:mmap-buf vs)
        result (float-array dim)
        ^MappedByteBuffer local-buf (.duplicate buf)]
    (.order local-buf ByteOrder/LITTLE_ENDIAN)
    (.position local-buf (int offset))
    (let [^java.nio.FloatBuffer fbuf (.asFloatBuffer local-buf)]
      (.get fbuf result))
    result))

(defn count-vectors
  "Get the number of stored vectors."
  ^long [^VectorStore vs]
  @(:count-atom vs))

(defn- throw-crash!
  "Throw a simulated crash exception."
  [point]
  (throw (ex-info (str "Simulated mmap crash at " (name point))
                  {:type :mmap-crash :point point})))

(defn sync!
  "Sync all pending writes to konserve.

   1. Flush any partial chunk (async)
   2. Force mmap to disk
   3. Update mmap header with current count
   4. Force mmap again
   5. Wait for all pending konserve writes
   6. Write metadata to konserve (sync)
   7. Clear pending writes

   After sync!, konserve is consistent with mmap state.

   Returns:
     Channel that delivers the VectorStore when sync completes, or a Throwable
     when a chunk could not be written. Use <! in go-block or <!! to block.

   Options (for testing):
     :crash-point - Simulate crash at specific point:
       :after-flush-buffer    - After flushing write buffer
       :after-first-force     - After first mmap force (data on disk)
       :after-header-update   - After header count update (not forced)
       :after-second-force    - After second mmap force (header on disk)
       :after-pending-writes  - After waiting for konserve chunk writes
       :after-metadata-write  - After writing metadata to konserve"
  ([^VectorStore vs] (sync! vs nil))
  ([^VectorStore vs {:keys [crash-point]}]
   ;; Lock to prevent concurrent appends during initial sync phase
   ;; Capture writes and do sync operations under lock
   (let [{:keys [writes chunk-hashes]}
         (locking vs
           (let [current-count @(:count-atom vs)
                              ;; 1. Flush partial chunk if any (async)
                 flushed (flush-async! vs)
                 ^MappedByteBuffer mmap-buf (:mmap-buf vs)]
             (when (= crash-point :after-flush-buffer) (throw-crash! crash-point))

                              ;; 2. Force mmap to disk
             (.force mmap-buf)
             (when (= crash-point :after-first-force) (throw-crash! crash-point))

                              ;; 3. Update mmap header with current count
             (update-header-count! mmap-buf current-count)
             (when (= crash-point :after-header-update) (throw-crash! crash-point))

                              ;; 4. Force mmap again (commits header)
             (.force mmap-buf)
             (when (= crash-point :after-second-force) (throw-crash! crash-point))

                              ;; Capture writes to wait for (release lock before waiting)
             flushed))]
     ;; 5. Wait for all pending konserve writes asynchronously
     (a/go
       (try
         (let [outcome (a/<! (await-writes! vs writes))]
           (when (instance? Throwable outcome)
             (throw outcome)))
         (when (= crash-point :after-pending-writes) (throw-crash! crash-point))

         ;; 6. Compute commit hash (metadata is stored per-branch in snapshots now)
         (commit-chunk-hashes! vs chunk-hashes)
         (when (= crash-point :after-metadata-write) (throw-crash! crash-point))

         ;; Return the VectorStore
         vs
         (catch Throwable e
           e))))))

(defn flush!
  "Flush any pending writes. Alias for sync! for backwards compatibility."
  [^VectorStore vs]
  (sync! vs))

(defn mark-mmap-disposable!
  "Delete this lineage's local mmap cache after its final handle closes.

   Generation caches use this after opening a caller-named file. Native branch
   caches remain reusable and are therefore not marked."
  [^VectorStore vs]
  (reset! (:delete-on-last? (:mmap-resource vs)) true)
  vs)

(defn- retain-mmap-resource!
  [^MmapResource resource]
  (locking resource
    (when @(:closed? resource)
      (throw (ex-info "The vector mmap resource is closed"
                      {:reason :vector-mmap-closed
                       :mmap-path (:mmap-path resource)})))
    (swap! (:refs resource) inc))
  resource)

(defn- erase-expunged-from-mmap!
  "Overwrite the expunged vectors of the linear tip in the mmap once no other
   handle uses it: an older generation may still contain them. Caller must hold
   lock on the resource."
  [^MmapResource resource]
  (when-let [vs (and (= 1 @(:refs resource)) @(:linear-tip resource))]
    (let [expunged @(:expunged vs)]
      (when (seq expunged)
        (let [^MappedByteBuffer buf (:mmap-buf resource)
              ^MappedByteBuffer local-buf (.duplicate buf)
              dim (long (:dim vs))
              zeros (byte-array (* dim 4))]
          ;; The file no longer holds the commit it is stamped with. Without
          ;; this, opening that commit again would trust the file and read the
          ;; vectors as zeros.
          (update-header-commit! buf nil)
          (.force buf 0 HEADER-SIZE)
          (doseq [idxs (vals expunged)
                  idx idxs]
            (.position local-buf (int (vector-offset dim (long idx))))
            (.put local-buf zeros))
          ;; Entries added meanwhile stay for the next time; erasing twice is
          ;; harmless.
          (compare-and-set! (:expunged vs) expunged {}))))))

(defn stamp-commit!
  "Record in the mmap header that the file holds `commit-id` with
   `vector-count` vectors. Call it once the commit is durable; the next open
   then reads these vectors from the file.

   Leaves the file without a stamp while it still has a vector that this store
   has expunged. Does nothing when the store is closing: the file may have
   changed owner, or vectors of this commit may have been erased."
  [^VectorStore vs commit-id vector-count]
  (let [^MmapResource resource (:mmap-resource vs)
        ^MappedByteBuffer buf (:mmap-buf vs)]
    ;; The vectors must reach the disk before the stamp that vouches for them.
    ;; A copy made for a branch has not been written out by anybody yet.
    (.force buf)
    (locking resource
      (when-not @(:cleanup-started? vs)
        (update-header-count! buf vector-count)
        (update-header-commit! buf (when (empty? @(:expunged vs)) commit-id))
        (.force buf 0 HEADER-SIZE)))))

(defn- release-mmap-resource!
  [^MmapResource resource]
  (locking resource
    (let [remaining (swap! (:refs resource) dec)]
      (when (neg? remaining)
        (throw (IllegalStateException. "Vector mmap resource reference underflow")))
      (when (and (zero? remaining)
                 (compare-and-set! (:closed? resource) false true))
        (.close ^Arena (:arena resource))
        (when @(:delete-on-last? resource)
          (java.nio.file.Files/deleteIfExists
           (.toPath (File. ^String (:mmap-path resource)))))
        (release-file! (:mmap-path resource) (:claim resource)))
      (erase-expunged-from-mmap! resource)))
  nil)

(defn- nearest-open-linear-parent
  [^VectorStore vs]
  (loop [candidate (:linear-parent vs)]
    (cond
      (nil? candidate) nil
      (nil? @(:close-result candidate)) candidate
      :else (recur (:linear-parent candidate)))))

(defn- release-linear-tip!
  [^VectorStore vs]
  (let [resource (:mmap-resource vs)]
    (locking resource
      (when (identical? vs @(:linear-tip resource))
        (reset! (:linear-tip resource) (nearest-open-linear-parent vs)))))
  nil)

(defn fork-linear-store!
  "Create a zero-copy append-only child of a sealed VectorStore.

   Parent and child share one contiguous mmap mapping, but have independent
   logical counts, chunk roots, pending writes, and close lifecycles. Only one
   live child may derive from a particular handle: two children would allocate
   the same next vector slot. A child may itself derive another child, forming
   the linear generation chain used by embedding databases. True branch forks
   continue to use an independent mmap copy through Forkable."
  [^VectorStore parent]
  (locking parent
    (when @(:close-result parent)
      (throw (ex-info "Cannot derive from a closing vector store"
                      {:reason :vector-store-closing})))
    (let [resource (:mmap-resource parent)]
      (locking resource
        (when-not (identical? parent @(:linear-tip resource))
          (throw (ex-info "This vector generation is not the current linear tip"
                          {:reason :linear-generation-already-derived
                           :mmap-path (:mmap-path parent)})))
        (retain-mmap-resource! resource)
        (try
          (let [child
                (->VectorStore
                 (:store parent)
                 (:dim parent)
                 (:chunk-size parent)
                 (atom @(:count-atom parent))
                 (atom [])
                 (atom #{})
                 (:mmap-path parent)
                 false
                 (:mmap-buf parent)
                 (:mem-segment parent)
                 (:arena parent)
                 (:capacity parent)
                 (:crypto-hash? parent)
                 (when (:crypto-hash? parent) (atom @(:commit-hash parent)))
                 (when (:crypto-hash? parent) (atom []))
                 (atom @(:chunk-address-map parent))
                 (atom nil)
                 (atom 0)
                 (atom false)
                 resource
                 parent
                 (atom @(:expunged parent)))]
            (reset! (:linear-tip resource) child)
            child)
          (catch Throwable failure
            (release-mmap-resource! resource)
            (throw failure)))))))

(def ^:private EXPUNGE-BATCH
  "Chunks that expunge! rewrites at a time. All of them are in memory, 6 MB each
   for 1000 vectors of 1536 dimensions."
  16)

(defn- erased?
  "True when a vector is zero in the mmap already."
  [^VectorStore vs ^MemorySegment zeros idx]
  (let [segment (.asSlice ^MemorySegment (:mem-segment vs)
                          (vector-offset (:dim vs) (long idx))
                          (.byteSize zeros))]
    (= -1 (.mismatch segment zeros))))

(defn expunge!
  "Erase the vectors at `idxs` from every chunk of this store: write each chunk
   that still contains one again, with zeros in their place. The caller must
   know that nothing reads these vectors any more, i.e. that they are deleted.
   Blocks until the chunks are written and returns the number of erased vectors.

   Chunks of earlier commits are immutable and keep them until a garbage
   collection removes those commits. The mmap is shared with the generations this
   store derives from, so the vectors are overwritten there only once those are
   closed.

   Throws when a chunk could not be written. The next flush writes it again; to
   continue with the remaining chunks, call this again."
  [^VectorStore vs idxs]
  (let [zeros (MemorySegment/ofArray (byte-array (* (long (:dim vs)) 4)))
        by-chunk (locking vs
                   (let [expunged @(:expunged vs)]
                     (reduce (fn [acc idx]
                               (let [cid (chunk-id idx (:chunk-size vs))]
                                 (if (or (contains? (get expunged cid) idx)
                                         (erased? vs zeros idx))
                                   acc
                                   (update acc cid (fnil conj #{}) idx))))
                             (sorted-map)
                             idxs)))]
    (doseq [batch (partition-all EXPUNGE-BATCH by-chunk)]
      (let [pending (locking vs
                      (mapv (fn [[cid chunk-idxs]]
                              (let [buffered? (= [cid] (buffered-chunk-ids vs))
                                    write (write-new-chunk-version! vs cid chunk-idxs)]
                                (when buffered?
                                  (reset! (:write-buffer vs) []))
                                write))
                            batch))
            outcome (a/<!! (await-writes! vs pending))]
        (when (instance? Throwable outcome)
          (throw outcome))))
    (locking (:mmap-resource vs)
      (erase-expunged-from-mmap! (:mmap-resource vs)))
    (transduce (map count) + 0 (vals by-chunk))))

(defn- start-cleanup-if-ready!
  [^VectorStore vs]
  (let [result @(:close-result vs)]
    (when (and result
               (zero? @(:active-leases vs))
               (compare-and-set! (:cleanup-started? vs) false true))
      (a/go
        (let [failure (atom nil)]
          (try
            (let [sync-result (a/<! (sync! vs))]
              (when (instance? Throwable sync-result)
                (throw sync-result)))
            (catch Throwable e
              (reset! failure e)))
          ;; The handle-local writer position and the shared native mapping
          ;; must be released even when persistence failed. The failed handle
          ;; is already closing and cannot safely be retried.
          (try
            (release-linear-tip! vs)
            (release-mmap-resource! (:mmap-resource vs))
            (catch Throwable e
              (when-not @failure
                (reset! failure e))))
          (let [outcome @failure]
            (when outcome
              (a/>! result outcome))
            (a/close! result)))))
    nil))

(defn acquire-lease!
  "Pin this store's MemorySegment until the returned Runnable is run.

   Acquisition fails once close! has published its close request. Release is
   idempotent and may trigger deferred cleanup when it drops the last lease."
  ^Runnable [^VectorStore vs]
  (locking vs
    (when @(:close-result vs)
      (throw (ex-info "Vector store is closing"
                      {:reason :vector-store-closing})))
    (swap! (:active-leases vs) inc))
  (let [released? (atom false)]
    (reify Runnable
      (run [_]
        (when (compare-and-set! released? false true)
          (locking vs
            (let [remaining (swap! (:active-leases vs) dec)]
              (when (neg? remaining)
                (throw (IllegalStateException. "Vector store lease underflow")))))
          (start-cleanup-if-ready! vs))))))

(defn active-lease-count
  "Number of active native readers pinning the store's Arena."
  ^long [^VectorStore vs]
  @(:active-leases vs))

(defn close!
  "Close the store and release resources after active native readers finish.

   Calls sync! first and releases this handle's mmap reference. The final
   lineage handle closes the Arena and removes a disposable mmap cache. The
   returned promise channel completes only after both cursor leases and cleanup
   complete. Repeated calls share that one completion."
  [^VectorStore vs]
  ;; Several immutable index values can share one VectorStore. Publish one
  ;; promise channel with CAS; every caller observes the same completion.
  (locking vs
    ;; Use the same lifecycle monitor as acquire-lease!: publishing close and
    ;; observing the lease count must be atomic with a reader's check+increment,
    ;; otherwise cleanup can close the Arena in that gap.
    (let [close-result (:close-result vs)
          result (or @close-result
                     (let [candidate (a/promise-chan)]
                       (if (compare-and-set! close-result nil candidate)
                         candidate
                         @close-result)))]
      (start-cleanup-if-ready! vs)
      result)))

(defn get-segment
  "Get the MemorySegment for direct SIMD access."
  ^MemorySegment [^VectorStore vs]
  (:mem-segment vs))

(defn capacity
  "Get the capacity (max vectors) of the store."
  ^long [^VectorStore vs]
  (:capacity vs))

(defn get-commit-hash
  "Get the current commit hash (for crypto-hash mode).
   Returns nil if not in crypto-hash mode or no commits yet.
   Used by core.clj to include in snapshot."
  [^VectorStore vs]
  (when-let [ch (:commit-hash vs)]
    @ch))

(defn crypto-hash?
  "Check if store is in crypto-hash mode."
  [^VectorStore vs]
  (:crypto-hash? vs))

;; -----------------------------------------------------------------------------
;; Verification (for crypto-hash mode)

(defn verify-vectors-from-cold
  "Verify vectors from cold storage (konserve only, no mmap).
   Reads all chunks using address map, recomputes their hashes, and
   compares each to the expected storage-address.

   Under :crypto-hash? the storage-address IS the content hash of the
   chunk bytes (`(hash-chunk bytes)`), so any drift between recomputed
   hash and storage-address means the on-disk bytes were tampered.

   Args:
     store       - Konserve store
     address-map - Map of chunk-id -> storage-address (UUID under
                   :crypto-hash?, opaque key otherwise)
     vector-count - Total vector count (for info only)

   Returns {:valid? true, :chunks-verified N} or
           {:valid? false, :error :chunk-not-found |
                                  :chunk-content-tampered |
                                  …}"
  [store address-map vector-count]
  (if (empty? address-map)
    {:valid? true :chunks-verified 0 :note "No chunks to verify"}
    (let [chunk-hashes (loop [cids (keys address-map)
                              hashes []]
                         (if (empty? cids)
                           hashes
                           (let [cid (first cids)
                                 storage-addr (get address-map cid)
                                 chunk-data (k/get store (chunk-key storage-addr) nil {:sync? true})]
                             (cond
                               (nil? chunk-data)
                               {:error :chunk-not-found :chunk-id cid :storage-addr storage-addr}

                               :else
                               (let [recomputed (hash-chunk chunk-data)]
                                 (if (and (instance? java.util.UUID storage-addr)
                                          (not= storage-addr recomputed))
                                   {:error :chunk-content-tampered
                                    :chunk-id cid
                                    :storage-addr storage-addr
                                    :recomputed recomputed}
                                   (recur (rest cids) (conj hashes recomputed))))))))]
      (if (map? chunk-hashes)
        (assoc chunk-hashes :valid? false)
        {:valid? true
         :chunks-verified (count chunk-hashes)
         :chunk-hashes chunk-hashes}))))

;; -----------------------------------------------------------------------------
;; Distance computation using MemorySegment (storage-specific SIMD)

(def ^:private ^ValueLayout$OfFloat FLOAT_LE
  (.withOrder ValueLayout/JAVA_FLOAT ByteOrder/LITTLE_ENDIAN))

(defn distance-squared-to-node
  "Compute squared L2 distance from query to stored vector.
   Zero-copy SIMD: reads directly from memory-mapped segment.

   Args:
     vs      - VectorStore
     node-id - Index of the stored vector
     query   - Query vector (float array)

   Returns:
     Squared Euclidean distance (double)"
  ^double [^VectorStore vs ^long node-id ^floats query]
  (let [dim (long (:dim vs))
        ^MemorySegment seg (:mem-segment vs)
        base-offset (long (+ HEADER-SIZE (* node-id dim 4)))
        species-len (long dist/SPECIES_LENGTH)
        upper-bound (- dim (rem dim species-len))]
    ;; SIMD loop - read directly from mmap
    (loop [i (long 0)
           ^FloatVector sum-vec (.zero dist/FLOAT_SPECIES)]
      (if (< i upper-bound)
        (let [offset (+ base-offset (* i 4))
              ^FloatVector va (FloatVector/fromMemorySegment dist/FLOAT_SPECIES seg offset ByteOrder/LITTLE_ENDIAN)
              ^FloatVector vb (FloatVector/fromArray dist/FLOAT_SPECIES query (int i))
              ^FloatVector diff (.sub va vb)
              ^FloatVector sq (.mul diff diff)]
          (recur (+ i species-len) (.add sum-vec sq)))
        ;; Reduce SIMD vector and handle tail
        (let [simd-sum (.reduceLanes sum-vec VectorOperators/ADD)]
          (loop [j (long upper-bound)
                 tail-sum (double simd-sum)]
            (if (< j dim)
              (let [offset (+ base-offset (* j 4))
                    stored (.get seg FLOAT_LE offset)
                    q (aget query (int j))
                    d (- stored q)]
                (recur (inc j) (+ tail-sum (* d d))))
              tail-sum)))))))

;; -----------------------------------------------------------------------------
;; Reflink (COW copy) support for branch isolation

(defn test-reflink-support
  "Test if the filesystem at the given directory supports reflink copies.
   Creates a small test file, attempts reflink copy, and cleans up.

   Returns true if reflink is supported, false otherwise."
  [^String dir-path]
  (let [test-src (str dir-path "/.reflink-test-" (System/currentTimeMillis))
        test-dst (str test-src ".copy")]
    (try
      ;; Create a small test file
      (spit test-src "reflink test")
      ;; Try reflink copy
      (let [proc (.start (ProcessBuilder. ["cp" "--reflink=always" test-src test-dst]))
            exit-code (.waitFor proc)]
        (= 0 exit-code))
      (catch Exception _
        false)
      (finally
        ;; Cleanup test files
        (let [src-file (File. test-src)
              dst-file (File. test-dst)]
          (when (.exists src-file) (.delete src-file))
          (when (.exists dst-file) (.delete dst-file)))))))

(defn branch-mmap-path
  "Generate an mmap file path for a specific branch.

  This is intentionally independent of the Konserve backend. The mmap files are
  local runtime artifacts (cache + SIMD-friendly access) and should live in a
  dedicated directory that is not scanned by Konserve.

  Format: {mmap-dir}/vectors-{branch-name}.bin"
  [^String mmap-dir branch]
  (str mmap-dir "/vectors-" (name branch) ".bin"))
