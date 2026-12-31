(ns proximum.yggdrasil.checkpoints
  "Dedicated private HNSW generations for Yggdrasil. See docs/PRIVATE_WORLDS.md.
   This optional namespace requires the releases in the :worlds profile."
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [konserve.core :as k]
            [konserve.filestore :as fs]
            [konserve.gc :as gc]
            [konserve.protocols :as kp]
            [konserve.utils :as ku]
            [proximum.generations :as g]
            [proximum.writes :as writes]
            [yggdrasil.history :as history]
            [yggdrasil.protocols :as p])
  (:import [konserve.filestore BackingFilestore]
           [java.io Closeable]
           [java.nio.channels FileChannel FileLock]
           [java.nio.file Files LinkOption OpenOption Path StandardOpenOption]
           [java.nio.file.attribute BasicFileAttributes FileAttribute]
           [java.util.concurrent CompletableFuture]
           [java.util.concurrent.locks ReentrantReadWriteLock]))

(def ^:private opts {:sync? true})
(def ^:private layout ::generations-v1)
(def ^:private registry #{::directory})
;; Each native VectorStore links its linear parent, including after close.
;; Limit the chain held by the single reusable tip.
(def ^:private max-depth 128)

(defn- refuse! [why]
  (throw (ex-info (name why) {:type why})))

;; Duplicating a channel then closing it can release the first process's
;; advisory lock on some systems. Claim the path before opening any channel.
(defonce ^:private leases (atom #{}))

(defn- dir-id [^Path path]
  (let [a (Files/readAttributes path BasicFileAttributes
                                (into-array LinkOption [LinkOption/NOFOLLOW_LINKS]))]
    (when-not (and (.isDirectory a) (.fileKey a)) (refuse! ::invalid-workspace))
    (str (.fileKey a))))

(defn- lease! [^Path dir create? f]
  (when create? (Files/createDirectory dir (make-array FileAttribute 0)))
  (locking leases
    (when (@leases dir) (refuse! ::busy))
    (swap! leases conj dir))
  (try
    (let [channel (FileChannel/open (.resolve dir "lease")
                                    (into-array OpenOption
                                                (cond-> [StandardOpenOption/WRITE LinkOption/NOFOLLOW_LINKS]
                                                  create? (conj StandardOpenOption/CREATE_NEW))))]
      (try
        (f (or (.tryLock channel) (refuse! ::busy)))
        (catch Throwable e (.close channel) (throw e))))
    (catch Throwable e (swap! leases disj dir) (throw e))))

(defn- clean-mmaps! [^Path dir]
  ;; Never follow a symlink or recursively remove a directory on recovery.
  (with-open [entries (Files/newDirectoryStream dir)]
    (doseq [^Path file entries
            :when (and (re-matches #"(?:generation-[a-f0-9-]{36}-|vectors-)[a-f0-9-]{36}\.bin"
                                   (str (.getFileName file)))
                       (Files/isRegularFile file (into-array LinkOption [LinkOption/NOFOLLOW_LINKS])))]
      (Files/delete file))))

(defn- local-store [store]
  (when (instance? BackingFilestore (:backing store))
    (let [path (get-in store [:backing :base])]
      {:path path :directory-id (dir-id (.toPath (io/file path)))})))

(defn- recover-files! [{:keys [store scope]}]
  (when-let [info (:file scope)]
    (when-not (= info (local-store store)) (refuse! ::replaced))
    (fs/cleanup-staging! store {:exclusive? true :directory-id (:directory-id info)})))

(defn- access [{:keys [^ReentrantReadWriteLock lifecycle ^FileLock lease dir inode scope store active cache]} mode f]
  (let [lock (if (= mode :shared) (.readLock lifecycle) (.writeLock lifecycle))]
    (when-not (.tryLock lock) (refuse! ::busy))
    (try
      (when-not (= :close mode)
        (when-not (.isValid lease) (refuse! ::closed))
        (when-not (and (= inode (dir-id dir)) (= (:file scope) (local-store store)))
          (refuse! ::replaced)))
      (f)
      (catch Throwable failure
        ;; A failed restore or inclusion check can reveal loss of a previously
        ;; verified immutable object. Never reuse that evidence or its mmap.
        (locking active (reset! cache nil))
        (throw failure))
      (finally (.unlock lock)))))

(defn- authority [{:keys [store scope seed]}]
  (when-not (= registry (k/get store :branches nil opts)) (refuse! ::registry))
  (let [[directory rev] (k/get store ::directory nil (assoc opts :with-revision? true))
        roots (:roots directory)]
    (when-not (and rev (= scope (:scope directory))
                   (= #{:scope :roots} (set (keys directory)))
                   (map? roots) (uuid? (:seed roots))
                   (or (nil? seed) (= seed (:seed roots)))
                   (every? uuid? (vals roots))
                   (every? p/check-root! (keys (dissoc roots :seed))))
      (refuse! ::invalid-directory))
    [roots rev]))

(defn- install! [{:keys [store scope]} rev roots]
  (second (k/assoc store ::directory {:scope scope :roots roots}
                   (assoc opts :expected-revision rev :with-revision? true))))

(defn- snapshot! [{:keys [store seed]} id]
  (let [{:keys [parents index-config] :as snap} (k/get store id nil opts)]
    (when-not (and (= id (:commit-id snap)) (= :hnsw (:index-type snap))
                   (= :hnsw (:index-type index-config))
                   (every? #(some? (get snap %)) [:vectors-addr-pss-root :edges-addr-pss-root
                                                  :metadata-pss-root :external-id-pss-root])
                   (set? parents)
                   (if (= id seed) (empty? parents)
                       (and (= 1 (count parents)) (uuid? (first parents)))))
      (throw (p/gone id)))
    snap))

(defn- discover [s index id]
  [(first (:parents (snapshot! s id))) index])

(defn- rebuild [s roots]
  ;; history/move rejects cycles. snapshot! permits only the seed to
  ;; terminate a path, so every discovered path must reach the seed.
  (history/move history/empty-index {} roots (partial discover s)))

(defn- mark! [{:keys [store]} index]
  ;; Reachability of one generation excludes its parents. Protect every
  ;; intermediate generation and check physical chunk presence before sweep.
  (reduce (fn [seen id]
            (reduce (fn [acc key]
                      (when-not (or (contains? acc key) (k/exists? store key opts))
                        (throw (p/gone id)))
                      (conj acc key))
                    seen (g/reachable-keys {:store store} id)))
          #{:branches ::directory} (keys (:parents index))))

;; Wait through interruption. The owner must never yield the store to a
;; collector while an accepted native operation is still running.
(defn- drain! [channel]
  (let [done (CompletableFuture.)]
    (a/take! channel #(.complete done %))
    (let [result (.join done)]
      (when (instance? Throwable result) (throw result))
      result)))

;; Only writers can consume this lease, exactly once. An overlapping writer
;; from the same base takes a private cold path. Readers never share a cache
;; with a writer. Always called under active or exclusive lifecycle access.
(defn- replace-tip! [{:keys [tip]} view]
  (when-let [previous (first (reset-vals! tip view))]
    (drain! (g/close-view! (:view previous)))))

(defn- current! [{:keys [cache] :as s}]
  (let [[roots rev] (authority s)
        prior @cache
        index (if (= rev (:rev prior)) (:index prior)
                  (do
                    (replace-tip! s nil)
                    (let [fresh (rebuild s roots)]
                      (mark! s fresh)
                      (reset! cache {:rev rev :index fresh})
                      fresh)))]
    [roots rev index]))

(defn- change! [{:keys [active cache] :as s} transition]
  (locking active
    (let [[roots rev index] (current! s)
          next-roots (transition roots (:parents index))]
      (when-not (= next-roots roots)
        (let [draft (history/move index roots next-roots (partial discover s))
              next-rev (install! s rev next-roots)]
          (reset! cache {:rev next-rev :index draft})
          (when-let [{:keys [view]} @(:tip s)]
            (when-not (contains? (:refs draft) (g/generation-id view))
              (replace-tip! s nil)))))))
  nil)

(defn- protected! [parents id]
  (when-not (contains? parents id) (throw (p/gone id))))

(defn- hold! [s slot id]
  (p/check-root! slot)
  (change! s (fn [roots parents]
               (when (contains? roots slot)
                 (throw (ex-info "Private name is occupied" {:type ::p/root-exists :root slot})))
               (protected! parents id)
               (assoc roots slot id))))

(defn- release! [{:keys [active] :as s} names]
  (let [slots (mapv p/check-root! names)]
    (change! s (fn [roots _]
                 (when (some @active slots) (refuse! ::busy))
                 (reduce dissoc roots slots)))))

(defn- visit! [{:keys [active tip] :as s} id writing? f]
  (let [reuse (locking active
                (let [[_ _ index] (current! s)]
                  (protected! (:parents index) id)
                  (snapshot! s id)
                  (when (and writing? (= id (some-> @tip :view g/generation-id)))
                    (first (reset-vals! tip nil)))))
        view (or (:view reuse)
                 (try (g/open-generation (select-keys s [:store :mmap-dir]) id)
                      (catch Exception e (throw (p/gone id e)))))]
    (try
      (when-not (= id (g/generation-id view)) (throw (p/gone id)))
      (if writing?
        (f (g/generation-index view) (inc (:depth reuse 0)))
        (f (g/generation-index view)))
      (finally (drain! (g/close-view! view))))))

(defn- view! [s id f] (visit! s id false f))

(defn- seal! [builder edit publish keep]
  (let [sealed (volatile! nil) acknowledged (volatile! false)]
    (try
      (let [result (edit builder)
            generation (drain! (a/thread (try (g/seal! builder) (catch Throwable e e))))
            _ (vreset! sealed generation)
            id (g/generation-id generation)]
        (publish id)
        (g/rooted! generation)
        (vreset! acknowledged true)
        (when keep (keep (g/take-generation-view! generation)))
        [id result])
      ;; The authoritative directory protects a landed write even after a
      ;; lost reply. Discard only releases a process-local guard and handle.
      (finally
        (if-let [generation @sealed]
          (if @acknowledged
            (drain! (g/close-view! generation))
            (drain! (g/discard! generation)))
          (drain! (g/discard! builder)))))))

(defn- capture! [builder edit publish keep]
  ;; A synchronous failure during flush setup can happen after dispatch
  ;; and before the native index records all pending edge writes.
  (binding [writes/*submitted* (atom [])]
    (try
      (seal! builder edit publish keep)
      (catch Throwable failure
        (try
          (drain! (writes/await-all @writes/*submitted*))
          (catch Throwable pending (.addSuppressed failure pending)))
        (throw failure)))))

(defn- write! [{:keys [active] :as s} slot base f]
  (locking active
    (hold! s slot base)
    (swap! active conj slot))
  (try
    (visit! s base true
            (fn [index depth]
              (capture! (g/begin-generation index) f
                        (fn [id]
                          (when-not (= #{base} (:parents (snapshot! s id))) (throw (p/gone id)))
                          (change! s (fn [roots _]
                                       (when-not (= base (get roots slot)) (refuse! ::lost-hold))
                                       (assoc roots slot id))))
                        (when (<= depth max-depth)
                          (fn [view]
                            (locking active
                              (replace-tip! s {:view view :depth depth})))))))
    (catch clojure.lang.ExceptionInfo e
      ;; Only the initial reservation can confer a definite collision.
      (if (= ::p/root-exists (:type (ex-data e)))
        (throw (ex-info "Private edit failed" {:type ::callback} e))
        (throw e)))
    (finally (swap! active disj slot))))

(defn- scoped [s f]
  (p/checkpoint-config s)
  (access s :shared f))

(defn- sync-only! [opts]
  (when-not (or (nil? opts) (= {} opts) (= {:sync? true} opts))
    (throw (p/unsupported :options "Only synchronous generation views are available" {}))))

(defrecord ^:private Owner [store scope seed mmap-dir ^Path dir inode ^FileLock lease
                            lifecycle active cache tip]
  Closeable
  (close [s]
    (access s :close
            #(when (.isOpen (.channel lease))
               (reset! cache nil)
               (try (replace-tip! s nil)
                    (finally
                      (.close (.channel lease))
                      (swap! leases disj dir))))))

  p/SystemIdentity
  (system-id [_] (str (:epoch scope)))
  (system-type [_] :proximum)
  (capabilities [_] {:snapshotable true :checkpoints true :retainable true
                     :isolated-writes true :conditional-publication false})

  p/Snapshotable
  (snapshot-id [s] (access s :shared #(do (authority s) (snapshot! s seed) seed)))
  (parent-ids [s] (p/snapshot-id s) #{})
  (as-of [s id] (p/as-of s id nil))
  (as-of [s id options]
    (sync-only! options)
    (access s :shared #(view! s id (constantly {:identity scope :version id}))))
  (snapshot-meta [s id] (p/snapshot-meta s id nil))
  (snapshot-meta [s id options]
    (sync-only! options)
    (access s :shared #(view! s id (fn [_] (select-keys (snapshot! s id)
                                                        [:commit-id :parents :vector-count :created-at])))))

  p/Checkpointable
  (-checkpoint-config [s options]
    (when-not (= {:exclusive? true} options)
      (throw (p/unsupported :exclusive "Require exclusive host ownership" {})))
    (access s :shared #(do (authority s) scope)))
  (checkpoint-key [s] (p/checkpoint-config s))
  (checkpoint-id [s] (p/checkpoint-config s) (p/snapshot-id s))
  (with-checkpoint [s id f] (scoped s #(view! s id f)))

  p/Retainable
  (retain! [s slot id] (scoped s #(hold! s slot id)))
  (release! [s slots] (scoped s #(release! s slots)))
  (root-names [s] (scoped s #(set (keys (dissoc (first (authority s)) :seed)))))

  p/IsolatedWrites
  (write-at! [s slot base f] (scoped s #(write! s slot base f)))

  ;; Restoring a private review requires ancestry even when publication
  ;; is disabled. Missing history must never look like a sibling.
  p/ConditionalPublication
  (includes-checkpoint? [s tip id]
    (scoped s
            #(let [index (rebuild s (first (authority s)))
                   parents (:parents index)]
               (protected! parents tip)
               (protected! parents id)
               (mark! s index)
               (loop [node tip]
                 (cond (= id node) true
                       (nil? node) false
                       :else (recur (get parents node)))))))
  (publish! [_ _ _] (throw (p/unsupported :publication "The vector seed is immutable" {}))))

(defn- initialize! [{:keys [store mmap-dir] :as owner} config fill]
  (when (seq (k/keys store opts)) (refuse! ::nonempty))
  (when-not (and (= :hnsw (:type config))
                 (true? (:crypto-hash? config true))
                 (not-any? #(contains? config %) [:store :store-config :mmap-dir :branch :mmap-path]))
    (refuse! ::invalid-config))
  ;; Fence native collection even if seeding the index fails.
  (let [rev (second (k/assoc store ::directory {:state ::initializing}
                             (assoc opts :expected-revision k/absent :with-revision? true)))]
    (k/assoc store :branches registry (assoc opts :expected-revision k/absent))
    (capture! (g/begin-generation-from-config
               (assoc config :store store :mmap-dir mmap-dir :crypto-hash? true))
              fill #(install! owner rev {:seed %}) nil)))

(defn- attach! [{:keys [store epoch workspace]} create? config fill]
  (when-not (and (uuid? epoch) (uuid? (kp/store-id store)) (k/conditional-write-domain store)
                 (string? workspace) (.isAbsolute (io/file workspace))
                 (not (Files/isSymbolicLink (.toPath (io/file workspace)))))
    (refuse! ::invalid-owner))
  (let [dir (.toPath (.getCanonicalFile (io/file workspace)))
        file (local-store store)]
    (when file
      (let [path (io/file (:path file))
            data (.toPath (.getCanonicalFile path))]
        (let [{:keys [lock-blob? sync-blob? in-place? allow-unsafe-directory-sync?]} (:config store)]
          (when-not (and (= :machine (k/conditional-write-domain store))
                         (true? lock-blob?) (true? sync-blob?) (false? in-place?)
                         (not allow-unsafe-directory-sync?)
                         (nil? (get-in store [:backing :filesystem]))
                         (nil? (get-in store [:backing :detected-old-blobs])))
            (refuse! ::unsafe-storage)))
        (when-not (and (= (:path file) (str data))
                       (not (.startsWith dir data)) (not (.startsWith data dir)))
          (refuse! ::invalid-layout))))
    (lease! dir create?
            (fn [lease]
              (let [inode (dir-id dir)
                    scope {:layout layout :epoch epoch :store (kp/store-id store) :file file
                           :workspace (str dir) :directory inode}
                    owner (->Owner store scope nil (str dir) dir inode lease
                                   (ReentrantReadWriteLock.) (atom #{}) (atom nil) (atom nil))]
                (when create? (initialize! owner config fill))
                (let [[roots rev] (authority owner)
                      s (assoc owner :seed (:seed roots))
                      index (rebuild s roots)]
                  (mark! s index)
                  (recover-files! s)
                  (reset! (:cache s) {:rev rev :index index})
                  (clean-mmaps! dir)
                  s))))))

(defn create!
  "Enroll a new empty dedicated store with an immutable vector seed.
   Supply {:store ... :epoch <fresh UUID> :workspace <fresh absolute path>},
   HNSW settings and optionally a synchronous function of a generation
   builder. Keep exclusive host control. Close the owner before the store."
  ([owner config] (create! owner config (constantly nil)))
  ([owner config fill] (attach! owner true config fill)))

(defn reopen!
  "Reacquire the original owner after the previous process has stopped."
  [owner]
  (attach! owner false nil nil))

(defn collect!
  "Collect unprotected generations in a configured, exclusively owned store."
  [{:keys [store] :as s}]
  (p/checkpoint-config s)
  (access s :exclusive
          (fn []
            (let [cutoff (ku/now)
                  index (rebuild s (first (authority s)))
                  live (mark! s index)
                  _ (replace-tip! s nil)
                  _ (recover-files! s)
                  gone (drain! (gc/sweep! store live cutoff 256 {:concurrency 1}))]
              (when-not (set? gone) (refuse! ::incomplete-sweep))
              gone))))
