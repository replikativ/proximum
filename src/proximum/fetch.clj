(ns proximum.fetch
  "Bounded parallel konserve fetch — the IO half of a restore, separated from
   the mutation half.

   Both of proximum's restore paths load their chunks EAGERLY (an HNSW search
   descends through arbitrary nodes, so unlike a B-tree there is no useful
   lazy subset), and both used to do it with one blocking `k/get` at a time:
   `chunks x RTT` with nothing overlapping, which against an object store is
   the entire cold-open cost. The addresses are all known up front — they come
   from the address map in the commit — so there is nothing to discover and no
   reason to wait: fetch them concurrently, bounded, and hand back the values.

   FETCH IN PARALLEL, APPLY SERIALLY. Only the konserve reads fan out; every
   caller applies the fetched values on its own single thread (`PES` chunk
   installation during transient init, mmap writes). Parallel IO against a
   konserve store is safe — independent keys, per-key locks — while parallel
   MUTATION of a half-built index is a bug nobody needs; this split keeps the
   speedup without buying the hazard.

   A per-call pool rather than a shared one: nothing to own, nothing to shut
   down on a failure path, and a restore is not hot enough for churn to
   matter. (The same reasoning, and the same shape, as
   persistent-sorted-set's warm fetch-wave.)"
  (:require [konserve.core :as k])
  (:import [java.util.concurrent Callable ExecutionException Executors ExecutorService Future TimeUnit]))

(def default-width
  "Concurrent in-flight fetches. Chosen to match persistent-sorted-set's warm
   default, which measured optimal against local MinIO at 64 (128 regressed).
   A starting point to measure against your store, not a constant to inherit."
  64)

(defn- require-all
  [tagged-keys values]
  (let [missing (into [] (comp (filter (fn [[_ value]] (nil? value))) (map first)) values)]
    (when (seq missing)
      (let [missing? (set missing)]
        (throw (ex-info "The store is missing chunks that this index needs"
                        {:reason :chunks-missing
                         :missing-chunks (count missing)
                         :chunks (count tagged-keys)
                         :store-keys (into [] (comp (filter (comp missing? first))
                                                    (map second)
                                                    (take 10))
                                           tagged-keys)
                         :hint "The store is damaged or incomplete. Load an earlier commit, or rebuild the index from its source data"}))))
    (into {} values)))

(defn fetch-all!
  "Fetch `[tag konserve-key]` pairs from `store` with at most `width` reads in
   flight; returns `{tag value}`. A commit names every chunk it needs, so a key
   that is missing throws: the index would otherwise answer with zero vectors
   or an incomplete graph.

   `width` <= 1 degrades to the serial behaviour this replaces — useful as a
   control, and as an escape hatch for a store that dislikes concurrency."
  ([store tagged-keys] (fetch-all! store tagged-keys default-width))
  ([store tagged-keys width]
   (let [tagged-keys (vec tagged-keys)]
     (cond
       (empty? tagged-keys) {}

       (<= (long (or width 1)) 1)
       (require-all tagged-keys
                    (mapv (fn [[tag kkey]]
                            [tag (k/get store kkey nil {:sync? true})])
                          tagged-keys))

       :else
       (let [^ExecutorService pool (Executors/newFixedThreadPool
                                    (int (min (long width) (count tagged-keys))))]
         (try
           (let [futures (.invokeAll pool
                                     (mapv (fn [[tag kkey]]
                                             (reify Callable
                                               (call [_]
                                                 [tag (k/get store kkey nil {:sync? true})])))
                                           tagged-keys))]
             (require-all tagged-keys
                          (mapv (fn [^Future f]
                                  (try
                                    (.get f)
                                    (catch ExecutionException e
                                      (throw (or (ex-cause e) e)))))
                                futures)))
           (finally
             (.shutdown pool)
             (.awaitTermination pool 300 TimeUnit/SECONDS))))))))
