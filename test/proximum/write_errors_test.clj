(ns proximum.write-errors-test
  "A store that refuses writes or has lost chunks must not go unnoticed."
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [proximum.compaction :as compaction]
            [proximum.core :as core]
            [proximum.crypto :as crypto]
            [proximum.generations :as generations]
            [proximum.protocols :as p]
            [proximum.vectors :as vectors]
            [proximum.versioning :as versioning])
  (:import [java.util.concurrent CompletableFuture]
           [java.util.function Function]
           [org.replikativ.proximum ProximumVectorStore]))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory
        "proximum-write-errors-"
        (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- delete-tree! [path]
  (doseq [f (reverse (file-seq (io/file path)))]
    (io/delete-file f true)))

(defn- memory-store []
  (k/create-store {:backend :memory :id (random-uuid)} {:sync? true}))

(defn- chunk-key? [kind key]
  (and (vector? key) (= kind (first key))))

(def ^:private original-assoc k/assoc)

(defn- failing-assoc
  "`k/assoc` that answers asynchronous chunk writes of `kind` with `outcome`: a
   Throwable, or nil for a write that died."
  [kind outcome]
  (fn [store key & args]
    (if (and (chunk-key? kind key) (not (:sync? (last args))))
      (let [ch (a/promise-chan)]
        (if outcome (a/put! ch outcome) (a/close! ch))
        ch)
      (apply original-assoc store key args))))

(def ^:private disk-full (java.io.IOException. "disk full"))

(defn- vector-of [i] (float-array [(float i) 1.0]))

(defn- insert-range [idx from to]
  (reduce (fn [idx i] (core/insert idx (vector-of i) i)) idx (range from to)))

(defn- new-index [store dir & {:as opts}]
  (core/create-index (merge {:type :hnsw :dim 2 :capacity 200 :chunk-size 10
                             :store store :mmap-dir dir}
                            opts)))

(defn- complete?
  "All of 0..n-1 are readable and found in a copy opened without a local cache."
  [store n]
  (let [dir (temp-dir)
        idx (core/load nil :store store :mmap-dir dir)]
    (try
      (and (= n (core/count-vectors idx))
           (every? #(= (vec (vector-of %)) (vec (core/get-vector idx %))) (range n))
           (= (set (range n))
              (set (map :id (core/search idx (vector-of 0) n {:ef 200})))))
      (finally
        (a/<!! (p/close! idx))
        (delete-tree! dir)))))

(defn- error-data [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (ex-data e))))

(deftest a-failed-chunk-write-fails-the-sync-and-can-be-retried
  (doseq [kind [:vectors :edges]
          crypto-hash? [false true]
          outcome [disk-full nil]]
    (testing (pr-str {:kind kind :crypto-hash? crypto-hash? :outcome (some? outcome)})
      (let [dir (temp-dir)
            store (memory-store)
            idx (a/<!! (p/sync! (insert-range (new-index store dir :crypto-hash? crypto-hash?)
                                              0 5)))
            head (k/get store :main nil {:sync? true})]
        (try
          (let [changed (insert-range idx 5 27)
                failure (with-redefs [k/assoc (failing-assoc kind outcome)]
                          (a/<!! (p/sync! changed)))]
            (is (= :chunk-write-failed (:reason (ex-data failure))))
            (when outcome
              (is (identical? outcome (ex-cause failure))))
            (is (= (:commit-id head)
                   (:commit-id (k/get store :main nil {:sync? true})))
                "the branch stays on its last complete commit")
            (is (complete? store 5))
            (testing "and the same index can be synced once the store recovers"
              (let [synced (a/<!! (p/sync! changed))]
                (is (= 27 (core/count-vectors synced)))
                (is (complete? store 27))
                (when crypto-hash?
                  (is (:valid? (crypto/verify-from-cold nil :main :store store)))))))
          (finally
            (a/<!! (p/close! idx))
            (delete-tree! dir)))))))

(deftest a-chunk-that-failed-in-the-background-is-written-again
  (testing "vector chunks are written as they fill up, long before sync!"
    (let [dir (temp-dir)
          store (memory-store)
          idx (new-index store dir)]
      (try
        (let [filled (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
                       (insert-range idx 0 25))
              synced (a/<!! (p/sync! filled))]
          (is (= 25 (core/count-vectors synced)))
          (is (complete? store 25)))
        (finally
          (a/<!! (p/close! idx))
          (delete-tree! dir))))))

(deftest a-partial-chunk-can-grow-after-its-write-failed
  (let [dir (temp-dir)
        store (memory-store)
        idx (new-index store dir)]
    (try
      (let [three (insert-range idx 0 3)]
        (is (instance? Throwable
                       (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
                         (a/<!! (p/flush! three)))))
        (is (= 6 (core/count-vectors (a/<!! (p/sync! (insert-range three 3 6))))))
        (is (complete? store 6)))
      (finally
        (a/<!! (p/close! idx))
        (delete-tree! dir)))))

(deftest a-sync-commits-only-what-it-has-awaited
  (doseq [crypto? [false true]]
    (testing (str "crypto-hash? " crypto?)
      (let [dir (temp-dir)
            store (memory-store)
            idx (insert-range (new-index store dir :crypto-hash? crypto?) 0 5)
            release (a/promise-chan)
            delayed (fn [store key & args]
                      (if (and (chunk-key? :vectors key) (not (:sync? (last args))))
                        (a/go (a/<! release)
                              (a/<! (apply original-assoc store key args)))
                        (apply original-assoc store key args)))
            syncing (with-redefs [k/assoc delayed] (p/sync! idx))
            ;; Fills the chunk that is being written, with a version that fails.
            more (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
                   (insert-range idx 5 10))]
        (try
          (a/put! release true)
          (is (= 5 (core/count-vectors (a/<!! syncing))))
          (is (complete? store 5))
          (when crypto?
            (is (:valid? (crypto/verify-from-cold nil :main :store store))))
          (is (some? more))
          (finally
            (a/<!! (p/close! idx))
            (delete-tree! dir)))))))

(deftest an-error-while-writing-a-chunk-forgets-nothing
  (let [bytes-of @#'vectors/read-chunk-bytes
        out-of-memory (fn [& _] (throw (OutOfMemoryError. "simulated")))]
    (testing "in the retry of a failed write"
      (let [dir (temp-dir)
            store (memory-store)
            idx (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
                  (insert-range (new-index store dir) 0 25))]
        (try
          (is (thrown? OutOfMemoryError
                       (with-redefs-fn {#'vectors/read-chunk-bytes out-of-memory}
                         #(p/sync! idx))))
          (is (not (instance? Throwable (a/<!! (p/sync! idx)))))
          (is (complete? store 25))
          (finally
            (a/<!! (p/close! idx))
            (delete-tree! dir)))))
    (testing "of a full chunk, while appending"
      (let [dir (temp-dir)
            store (memory-store)
            vs (vectors/create-store* store 2 10 200 (str dir "/vectors.bin") false)
            append! #(vectors/append! vs (vector-of %))]
        (try
          (run! append! (range 9))
          (is (thrown? OutOfMemoryError
                       (with-redefs-fn {#'vectors/read-chunk-bytes out-of-memory}
                         #(append! 9))))
          (run! append! (range 10 13))
          (is (identical? vs (a/<!! (vectors/sync! vs))))
          (is (= #{0 1} (set (keys @(:chunk-address-map vs)))))
          (is (= (vec (bytes-of vs 1 3 nil))
                 (vec (k/get store [:vectors :chunk (get @(:chunk-address-map vs) 1)]
                             nil {:sync? true}))))
          (finally
            (a/<!! (vectors/close! vs))
            (delete-tree! dir)))))))

(deftest a-generation-with-a-failed-chunk-is-not-sealed
  (doseq [kind [:vectors :edges]]
    (let [dir (temp-dir)
          store (memory-store)
          builder (generations/begin-generation-from-config
                   {:type :hnsw :dim 2 :capacity 32 :store store :mmap-dir dir})]
      (try
        (dotimes [i 5] (generations/put! builder i (vector-of i)))
        (is (= :chunk-write-failed
               (:reason (with-redefs [k/assoc (failing-assoc kind disk-full)]
                          (error-data #(generations/seal! builder))))))
        (is (= :failed @(:status builder)))
        (finally
          (a/<!! (generations/discard! builder))
          (delete-tree! dir))))))

(deftest a-missing-chunk-is-refused-when-opening
  (doseq [kind [:vectors :edges]
          fetch-width [1 8]]
    (testing (pr-str kind fetch-width)
      (let [dir (temp-dir)
            open-dir (temp-dir)
            store (memory-store)
            idx (a/<!! (p/sync! (insert-range (new-index store dir) 0 25)))
            commit (p/current-commit idx)
            source {:store store :mmap-dir open-dir}
            lost (first (filter #(chunk-key? kind %)
                                (map :key (k/keys store {:sync? true}))))]
        (try
          (is (complete? store 25))
          (k/dissoc store lost {:sync? true})
          (doseq [[operation open]
                  {"load" #(core/load nil :store store :mmap-dir open-dir
                                      :fetch-width fetch-width)
                   "load without a cache directory"
                   #(core/load nil :store store :fetch-width fetch-width)
                   "open-generation" #(generations/open-generation source commit)}]
            (let [failure (error-data open)]
              (is (= :chunks-missing (:reason failure)) operation)
              (is (= [lost] (:store-keys failure)) operation)))
          (is (empty? (filter #(re-find #"generation-" (.getName ^java.io.File %))
                              (file-seq (io/file open-dir))))
              "a refused generation leaves no cache file")
          (finally
            (a/<!! (p/close! idx))
            (delete-tree! dir)
            (delete-tree! open-dir)))))))

(deftest a-failure-passes-through-merge
  (let [dir (temp-dir)
        store (memory-store)
        idx (a/<!! (p/sync! (insert-range (new-index store dir) 0 5)))
        feature (a/<!! (p/sync! (insert-range (core/branch! idx :feature) 5 8)))]
    (try
      (is (= :chunk-write-failed
             (:reason (ex-data (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
                                 (a/<!! (versioning/merge! idx :feature {:ids :all})))))))
      (testing "also when it throws, and the source is closed"
        (let [source (atom nil)
              restore p/restore-index]
          (is (thrown? clojure.lang.ExceptionInfo
                       (with-redefs [p/restore-index (fn [& args]
                                                       (reset! source (apply restore args)))
                                     k/assoc (failing-assoc :vectors disk-full)
                                     vectors/append! (fn [& _] (throw (ex-info "x" {})))]
                         (versioning/merge! idx :feature {:ids :all}))))
          (is (some? @(:close-result (p/vector-storage @source))))))
      (finally
        (a/<!! (p/close! feature))
        (a/<!! (p/close! idx))
        (delete-tree! dir)))))

(deftest a-failure-passes-through-online-compaction-and-close
  (let [dir (temp-dir)
        idx (a/<!! (p/sync! (insert-range (new-index (memory-store) (str dir "/source")) 0 5)))
        state (compaction/start-online-compaction
               idx {:store-config {:backend :memory :id (random-uuid)}
                    :mmap-dir (str dir "/target")})]
    (try
      (with-redefs [k/assoc (failing-assoc :vectors disk-full)]
        (let [changed (core/insert state (vector-of 9) 9)]
          (is (= :chunk-write-failed (:reason (ex-data (a/<!! (p/sync! changed))))))
          (is (= :chunk-write-failed (:reason (ex-data (a/<!! (p/flush! changed))))))
          (let [failure (a/<!! (compaction/finish-online-compaction! changed))]
            (is (= {:error :compaction/failed :phase :sync}
                   (select-keys (ex-data failure) [:error :phase])))
            (is (= :chunk-write-failed (:reason (ex-data (ex-cause failure)))))))
        (is (instance? Throwable (a/<!! (p/close! idx)))
            "closing reports what it could not write"))
      (finally
        (delete-tree! dir)))))

(deftest a-refused-sync-is-reported-by-online-compaction
  (let [dir (temp-dir)
        idx (a/<!! (p/sync! (insert-range (new-index (memory-store) (str dir "/source")) 0 5)))
        _ (a/<!! (p/sync! (insert-range idx 5 7)))
        state (compaction/start-online-compaction
               idx {:store-config {:backend :memory :id (random-uuid)}
                    :mmap-dir (str dir "/target")})
        refused? #(= :main (:branch (ex-data %)))]
    (try
      ;; `idx` is behind its branch, which sync! refuses by throwing.
      (is (refused? (try (p/sync! idx) (catch clojure.lang.ExceptionInfo e e))))
      (is (refused? (a/<!! (p/sync! state))))
      (with-redefs-fn {#'vectors/flush-async! (fn [_] (throw (ex-info "x" {:branch :main})))}
        #(is (refused? (a/<!! (p/flush! state)))))
      (finally
        (a/<!! (p/close! (compaction/abort-online-compaction! state)))
        (delete-tree! dir)))))

(deftest flushing-during-online-compaction-returns-the-state
  (let [dir (temp-dir)
        idx (insert-range (new-index (memory-store) (str dir "/source")) 0 5)
        state (compaction/start-online-compaction
               idx {:store-config {:backend :memory :id (random-uuid)}
                    :mmap-dir (str dir "/target")})
        flushed (a/<!! (p/flush! state))]
    (try
      (is (= 5 (core/count-vectors flushed)))
      (finally
        (a/<!! (p/close! (compaction/abort-online-compaction! flushed)))
        (delete-tree! dir)))))

(deftest java-futures-complete-exceptionally
  (let [method (doto (.getDeclaredMethod ProximumVectorStore "channelToCompletableFuture"
                                         (into-array Class [Object Function]))
                 (.setAccessible true))
        converted (atom [])
        convert (reify Function (apply [_ value] (swap! converted conj value) value))
        failure-of (fn [value]
                     (let [ch (a/promise-chan)]
                       (if (nil? value) (a/close! ch) (a/put! ch value))
                       (try
                         (.get ^CompletableFuture
                          (.invoke method nil (object-array [ch convert])))
                         nil
                         (catch java.util.concurrent.ExecutionException e
                           (ex-cause (ex-cause e))))))]
    (is (identical? disk-full (failure-of disk-full)))
    (is (instance? IllegalStateException (failure-of nil)))
    (is (nil? (failure-of :index)))
    (is (= [:index] @converted) "a failure never replaces the wrapped index")))
