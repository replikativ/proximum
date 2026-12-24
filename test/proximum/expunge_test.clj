(ns proximum.expunge-test
  "Erasing deleted vectors from the store and the local mmap cache."
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [proximum.core :as core]
            [proximum.crypto :as crypto]
            [proximum.generations :as generations]
            [proximum.protocols :as p]
            [proximum.vectors :as vectors]
            [proximum.writing :as writing])
  (:import [java.nio ByteBuffer ByteOrder]
           [java.nio.file Files]
           [java.util Arrays]))

(def ^:private dim 4)

(defn- temp-dir []
  (str (Files/createTempDirectory
        "proximum-expunge-"
        (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- delete-tree! [path]
  (doseq [f (reverse (file-seq (io/file path)))]
    (io/delete-file f true)))

(defn- memory-store []
  (k/create-store {:backend :memory :id (random-uuid)} {:sync? true}))

(defn- vector-of
  "Every id has its own bytes, none of them zero."
  [i]
  (float-array [(+ 1.0 i) (- -1.0 i) (/ 1.0 (inc i)) 7.25]))

(defn- vector-bytes ^bytes [i]
  (let [buf (.order (ByteBuffer/allocate (* dim 4)) ByteOrder/LITTLE_ENDIAN)]
    (doseq [x (vector-of i)] (.putFloat buf x))
    (.array buf)))

(defn- ids-in
  "Which of `ids` have their vector somewhere in `data`."
  [^bytes data offset ids]
  (let [width (* dim 4)
        slots (into #{}
                    (map #(vec (Arrays/copyOfRange data (int %) (int (+ % width)))))
                    (range offset (- (alength data) (dec width)) width))]
    (into #{} (filter #(contains? slots (vec (vector-bytes %)))) ids)))

(defn- chunk-keys [keys]
  (filter #(and (vector? %) (= :vectors (first %))) keys))

(defn- ids-in-generation [store id ids]
  (into #{}
        (mapcat #(ids-in (k/get store % nil {:sync? true}) 0 ids))
        (chunk-keys (generations/reachable-keys {:store store} id))))

(defn- ids-in-file [path ids]
  (ids-in (Files/readAllBytes (.toPath (io/file path))) vectors/HEADER-SIZE ids))

(defn- config [store dir & {:as opts}]
  (merge {:type :hnsw :dim dim :capacity 200 :chunk-size 10 :seed 11
          :store store :mmap-dir dir}
         opts))

(defn- put-range! [builder from to]
  (doseq [i (range from to)]
    (generations/put! builder i (vector-of i)))
  builder)

(defn- seal! [builder]
  (generations/rooted! (generations/seal! builder)))

(defn- close! [& generations]
  (doseq [g generations]
    (is (nil? (a/<!! (generations/close-view! g))))))

(defn- search-all [index queries]
  (mapv (fn [i] (mapv (juxt :id :distance) (core/search index (vector-of i) 10 {:ef 100})))
        queries))

(deftest expunged-vectors-are-in-no-chunk-of-the-new-generation
  (doseq [crypto-hash? [false true]]
    (testing (str "crypto-hash? " crypto-hash?)
      (let [dir (temp-dir)
            store (memory-store)
            source {:store store :mmap-dir dir}
            before (seal! (put-range! (generations/begin-generation-from-config
                                       (config store dir :crypto-hash? crypto-hash?))
                                      0 35))
            before-id (generations/generation-id before)
            ;; a full chunk, the first and last slot of another, the partial one
            gone #{3 4 10 19 32}
            all (set (range 40))
            builder (generations/begin-generation (generations/generation-index before))]
        (try
          (doseq [i gone] (generations/delete! builder i))
          (put-range! builder 35 37)
          (let [expected (search-all (generations/builder-index builder) (range 0 37))
                chunks (fn [] (count (chunk-keys (map :key (k/keys store {:sync? true})))))
                chunks-before (chunks)
                _ (is (identical? builder (generations/expunge-deleted! builder)))
                chunks-after (chunks)
                after (seal! builder)
                after-id (generations/generation-id after)
                index (generations/generation-index after)]
            (is (= 3 (- chunks-after chunks-before))
                "only the three chunks with a deleted vector are written")
            (is (= chunks-after (chunks))
                "sealing has nothing left to write")
            (testing "in the store"
              (is (= (set (remove gone (range 37)))
                     (ids-in-generation store after-id all)))
              (is (= (set (range 35)) (ids-in-generation store before-id all))
                  "an older generation is immutable"))
            (testing "searches do not change"
              (is (= expected (search-all index (range 0 37)))))
            (testing "a reader of the older generation still sees its vectors"
              (is (= (vec (vector-of 3))
                     (vec (core/get-vector (generations/generation-index before) 3))))
              (is (contains? (ids-in-file (:mmap-path after) gone) 3)))
            (testing "the local file is erased when that reader is gone"
              (close! before)
              (is (= #{} (ids-in-file (:mmap-path after) gone)))
              (is (= (set (remove gone (range 37)))
                     (ids-in-file (:mmap-path after) all)))
              (is (= expected (search-all index (range 0 37)))))
            (testing "a private copy opened from the store agrees"
              (let [opened (generations/open-generation source after-id)]
                (is (= expected (search-all (:index opened) (range 0 37))))
                (close! opened)))
            (testing "the older generation can still be opened"
              (let [opened (generations/open-generation source before-id)]
                (is (= (vec (vector-of 3)) (vec (core/get-vector (:index opened) 3))))
                (close! opened)))
            (close! after))
          (finally
            (delete-tree! dir)))))))

(deftest later-generations-do-not-bring-a-vector-back
  (testing "a partial chunk grows from the local file, which still holds it"
    (let [dir (temp-dir)
          store (memory-store)
          first-gen (seal! (put-range! (generations/begin-generation-from-config
                                        (config store dir))
                                       0 5))
          second-builder (generations/begin-generation (generations/generation-index first-gen))
          _ (generations/delete! second-builder 2)
          second-gen (seal! (generations/expunge-deleted! second-builder))
          third-gen (seal! (put-range! (generations/begin-generation
                                        (generations/generation-index second-gen))
                                       5 8))]
      (try
        (is (contains? (ids-in-file (:mmap-path third-gen) #{2}) 2)
            "the first generation is open and needs it")
        (is (= #{0 1 3 4 5 6 7}
               (ids-in-generation store (generations/generation-id third-gen) (range 8))))
        (close! first-gen second-gen)
        (is (= #{} (ids-in-file (:mmap-path third-gen) #{2})))
        (finally
          (close! third-gen)
          (delete-tree! dir))))))

(deftest expunging-again-writes-only-what-is-new
  (let [dir (temp-dir)
        store (memory-store)
        builder (put-range! (generations/begin-generation-from-config (config store dir)) 0 30)
        expunge! (fn [builder]
                   (vectors/expunge! (p/vector-storage (generations/builder-index builder))
                                     (#'generations/deleted-node-ids
                                      (generations/builder-index builder))))]
    (try
      (is (zero? (expunge! builder)))
      (generations/delete! builder 1)
      (generations/delete! builder 11)
      (is (= 2 (expunge! builder)))
      (is (zero? (expunge! builder)))
      (let [sealed (seal! builder)
            opened (generations/open-generation {:store store :mmap-dir dir}
                                                (generations/generation-id sealed))
            child (generations/begin-generation (:index opened))]
        (is (zero? (expunge! child)) "a copy loaded from the store knows it too")
        (generations/delete! child 21)
        (is (= 1 (expunge! child)))
        (a/<!! (generations/discard! child))
        (close! opened sealed))
      (finally
        (delete-tree! dir)))))

(deftest replaced-and-unflushed-vectors-are-expunged
  (let [dir (temp-dir)
        store (memory-store)
        builder (put-range! (generations/begin-generation-from-config (config store dir)) 0 3)]
    (try
      ;; Replacing is a delete and an insert, so the old value has no id left.
      (generations/delete! builder 1)
      (generations/put! builder 1 (vector-of 20))
      (let [sealed (seal! (generations/expunge-deleted! builder))
            id (generations/generation-id sealed)]
        (is (= #{0 2 20} (ids-in-generation store id [0 1 2 20])))
        (is (= #{0 2 20}
               (into #{} (mapcat #(ids-in (k/get store % nil {:sync? true}) 0 [0 1 2 20]))
                     (chunk-keys (map :key (k/keys store {:sync? true})))))
            "it never reached the store")
        (close! sealed))
      (finally
        (delete-tree! dir)))))

(deftest every-entry-can-be-expunged
  (testing "including the graph's entry point"
    (let [dir (temp-dir)
          store (memory-store)
          builder (put-range! (generations/begin-generation-from-config (config store dir)) 0 25)]
      (try
        (dotimes [i 25] (generations/delete! builder i))
        (generations/expunge-deleted! builder)
        (is (= [] (vec (core/search (generations/builder-index builder) (vector-of 1) 5))))
        (put-range! builder 25 40)
        (let [sealed (seal! builder)]
          (is (= (set (range 25 40))
                 (ids-in-generation store (generations/generation-id sealed) (range 40))))
          (doseq [i (range 25 40)]
            (is (= i (:id (first (core/search (generations/generation-index sealed)
                                              (vector-of i) 1))))))
          (close! sealed))
        (finally
          (delete-tree! dir))))))

(deftest a-native-branch-keeps-its-vectors
  (testing "its cache file is shared with the generation, reused, and stamped"
    ;; Opening always reloads the last chunk, so this needs a second one.
    (let [dir (temp-dir)
          store (memory-store)
          native (a/<!! (p/sync! (reduce #(core/insert %1 (vector-of %2) %2)
                                         (core/create-index (config store dir))
                                         (range 15))))
          builder (generations/begin-generation native)]
      (try
        (generations/delete! builder 2)
        (generations/expunge-deleted! builder)
        ;; Nobody but the abandoned builder uses the file any more.
        (is (nil? (a/<!! (p/close! native))))
        (is (= #{} (ids-in-file (vectors/branch-mmap-path dir :main) #{2})))
        (a/<!! (generations/discard! builder))
        (let [reopened (core/load nil :store store :mmap-dir dir)]
          (is (= (vec (vector-of 2)) (vec (core/get-vector reopened 2)))
              "the file must not be trusted for the branch any more")
          (a/<!! (p/close! reopened)))
        (finally
          (delete-tree! dir))))))

(deftest a-branch-from-an-expunged-generation-is-clean
  (let [dir (temp-dir)
        store (memory-store)
        first-gen (seal! (put-range! (generations/begin-generation-from-config
                                      (config store dir))
                                     0 15))
        builder (generations/begin-generation (generations/generation-index first-gen))
        _ (generations/delete! builder 2)
        second-gen (seal! (generations/expunge-deleted! builder))
        branch (core/branch! (generations/generation-index second-gen) :feature)]
    (try
      (is (= (disj (set (range 15)) 2)
             (ids-in-file (vectors/branch-mmap-path dir :feature) (range 15))))
      (let [synced (a/<!! (p/sync! (core/insert branch (vector-of 15) 15)))]
        (is (= (disj (set (range 16)) 2)
               (ids-in-generation store (p/current-commit synced) (range 16)))))
      (finally
        (a/<!! (p/close! branch))
        (close! second-gen first-gen)
        (delete-tree! dir)))))

(deftest a-failed-rewrite-is-reported-and-can-be-continued
  (let [dir (temp-dir)
        store (memory-store)
        ;; More chunks than expunge! rewrites at a time.
        builder (put-range! (generations/begin-generation-from-config
                             (config store dir :capacity 300))
                            0 200)
        gone (set (range 5 200 10))
        original k/assoc
        writes (atom 0)]
    (try
      (is (not (instance? Throwable (a/<!! (p/flush! (generations/builder-index builder))))))
      (doseq [i gone] (generations/delete! builder i))
      (is (= :chunk-write-failed
             (try
               (with-redefs [k/assoc (fn [store key & args]
                                       (if (and (vector? key) (= :vectors (first key)))
                                         (do (swap! writes inc)
                                             (doto (a/promise-chan)
                                               (a/put! (java.io.IOException. "disk full"))))
                                         (apply original store key args)))]
                 (generations/expunge-deleted! builder)
                 nil)
               (catch clojure.lang.ExceptionInfo e (:reason (ex-data e))))))
      (is (< @writes 20) "it stops at the first batch that fails")
      (let [sealed (seal! (generations/expunge-deleted! builder))
            id (generations/generation-id sealed)]
        (is (= (set (remove gone (range 200)))
               (ids-in-generation store id (range 200))))
        (close! sealed))
      (finally
        (delete-tree! dir)))))

(defn- readable
  "Which of `ids` an index reads back with their own vector."
  [index ids]
  (into #{} (filter #(= (vec (vector-of %)) (vec (core/get-vector index %)))) ids))

(defn- native-index [store dir n]
  (a/<!! (p/sync! (reduce #(core/insert %1 (vector-of %2) %2)
                          (core/create-index (config store dir))
                          (range n)))))

(deftest a-second-handle-on-a-branch-keeps-its-vectors
  (testing "erased by an expunge"
    (let [dir (temp-dir)
          store (memory-store)
          native (native-index store dir 15)
          builder (generations/begin-generation native)
          _ (a/<!! (p/close! native))
          again (core/load nil :store store :mmap-dir dir)]
      (try
        (doseq [i [2 12]] (generations/delete! builder i))
        (generations/expunge-deleted! builder)
        (is (= (set (range 15)) (readable again (range 15))))
        (is (= 2 (:id (first (core/search again (vector-of 2) 1)))))
        ;; Vector 12 is in the partial chunk, which this writes again.
        (let [synced (a/<!! (p/sync! (core/insert again (vector-of 15) 15)))]
          (is (= (set (range 16))
                 (ids-in-generation store (p/current-commit synced) (range 16))))
          (a/<!! (p/close! synced)))
        (finally
          (a/<!! (generations/discard! builder))
          (delete-tree! dir)))))
  (testing "erased when the first handle closes"
    (let [dir (temp-dir)
          store (memory-store)
          native (native-index store dir 15)
          builder (generations/begin-generation native)]
      (try
        (generations/expunge-deleted! (generations/delete! builder 2))
        (let [again (core/load nil :store store :mmap-dir dir)
              _ (a/<!! (p/close! native))
              _ (is (= (set (range 15)) (readable again (range 15))))
              sealed (seal! (generations/expunge-deleted!
                             (generations/delete! (generations/begin-generation again) 2)))]
          (is (= (disj (set (range 15)) 2)
                 (ids-in-generation store (generations/generation-id sealed) (range 15))))
          (close! sealed)
          (a/<!! (p/close! again)))
        (finally
          (a/<!! (generations/discard! builder))
          (delete-tree! dir))))))

(deftest reopening-a-branch-does-not-bring-a-vector-back
  (let [dir (temp-dir)
        store (memory-store)
        native (native-index store dir 5)
        first-gen (seal! (generations/expunge-deleted!
                          (generations/delete! (generations/begin-generation native) 2)))]
    (try
      (a/<!! (p/close! native))
      (a/<!! (p/close! (core/load nil :store store :mmap-dir dir)))
      (let [second-gen (seal! (generations/put!
                               (generations/begin-generation
                                (generations/generation-index first-gen))
                               7 (vector-of 7)))]
        (is (= #{0 1 3 4 7}
               (ids-in-generation store (generations/generation-id second-gen) (range 10))))
        (close! first-gen second-gen))
      (finally
        (delete-tree! dir)))))

(deftest mmap-files-are-given-back
  (let [dir (temp-dir)
        store (memory-store)
        path (vectors/branch-mmap-path dir :main)
        path-of #(:mmap-path (p/vector-storage %))
        files #(set (map str (.listFiles (io/file dir))))
        native (native-index store dir 5)
        again (core/load nil :store store :mmap-dir dir)
        ;; Another store with an index of its own in the same directory.
        foreign (native-index (memory-store) dir 7)]
    (try
      (is (= 3 (count (into #{path} (map path-of) [native again foreign]))))
      (is (= (set (range 5)) (readable native (range 5)) (readable again (range 5))))
      (doseq [idx [again foreign native]] (a/<!! (p/close! idx)))
      (is (= #{path} (files)) "private files are deleted, the branch file stays")
      (let [next-handle (core/load nil :store store :mmap-dir dir)]
        (is (= path (path-of next-handle)))
        (a/<!! (p/close! next-handle)))
      (testing "also when opening fails"
        (is (thrown? clojure.lang.ExceptionInfo
                     (vectors/open-store* store dim 10 false path {0 (random-uuid)}
                                          5 nil 200 (random-uuid))))
        (let [next-handle (core/load nil :store store :mmap-dir dir)]
          (is (= path (path-of next-handle)))
          (a/<!! (p/close! next-handle))))
      (finally
        (delete-tree! dir)))))

(deftest closing-an-older-generation-while-branching
  (let [dir (temp-dir)
        store (memory-store)
        first-gen (seal! (put-range! (generations/begin-generation-from-config
                                      (config store dir))
                                     0 15))
        second-gen (seal! (generations/expunge-deleted!
                           (generations/delete!
                            (generations/begin-generation
                             (generations/generation-index first-gen))
                            2)))
        original vectors/copy-mmap-for-branch!
        branch (with-redefs [vectors/copy-mmap-for-branch!
                             (fn [& args]
                               (let [result (apply original args)]
                                 (close! first-gen)
                                 result))]
                 (core/branch! (generations/generation-index second-gen) :feature))]
    (try
      (is (= (disj (set (range 15)) 2)
             (ids-in-file (vectors/branch-mmap-path dir :feature) (range 15))))
      (finally
        (a/<!! (p/close! branch))
        (close! second-gen)
        (delete-tree! dir)))))

(deftest a-late-sync-does-not-vouch-for-an-erased-file
  (let [dir (temp-dir)
        store (memory-store)
        native (native-index store dir 15)
        builder (generations/begin-generation native)
        release (java.util.concurrent.CountDownLatch. 1)
        original writing/write-commit!]
    (try
      (generations/expunge-deleted! (generations/delete! builder 2))
      (with-redefs [writing/write-commit! (fn [& args]
                                            (.await release)
                                            (apply original args))]
        (let [changed (core/delete native 9)
              syncing (p/sync! changed)]
          ;; Nobody but the builder uses the file afterwards, so 2 is erased.
          (is (nil? (a/<!! (p/close! changed))))
          (.countDown release)
          (is (not (instance? Throwable (a/<!! syncing))))))
      (a/<!! (generations/discard! builder))
      (let [reopened (core/load nil :store store :mmap-dir dir)]
        (is (contains? (readable reopened [2]) 2))
        (a/<!! (p/close! reopened)))
      (finally
        (.countDown release)
        (delete-tree! dir)))))

(deftest an-error-while-expunging-forgets-nothing
  (doseq [crypto? [false true]]
    (testing (str "crypto-hash? " crypto?)
      (let [dir (temp-dir)
            store (memory-store)
            builder (put-range! (generations/begin-generation-from-config
                                 (config store dir :crypto-hash? crypto?))
                                0 30)
            address (if crypto? #'vectors/hash-chunk #'vectors/generate-chunk-address)
            original @address
            calls (atom 0)]
        (try
          (doseq [i [2 12 22]] (generations/delete! builder i))
          (is (thrown? OutOfMemoryError
                       (with-redefs-fn
                         {address (fn [& args]
                                    (if (= 2 (swap! calls inc))
                                      (throw (OutOfMemoryError. "simulated"))
                                      (apply original args)))}
                         #(generations/expunge-deleted! builder))))
          (let [sealed (seal! (generations/expunge-deleted! builder))]
            (is (= (disj (set (range 30)) 2 12 22)
                   (ids-in-generation store (generations/generation-id sealed) (range 30))))
            (close! sealed))
          (finally
            (delete-tree! dir)))))))

(deftest an-expunged-crypto-branch-still-verifies
  (let [dir (temp-dir)
        store (memory-store)
        idx (reduce #(core/insert %1 (vector-of %2) %2)
                    (core/create-index (config store dir :crypto-hash? true))
                    (range 15))
        idx (core/delete (a/<!! (p/sync! idx)) 3)]
    (try
      (is (= 1 (vectors/expunge! (p/vector-storage idx) [3])))
      (let [synced (a/<!! (p/sync! idx))]
        (is (:valid? (crypto/verify-from-cold nil :main :store store)))
        (is (not (contains? (ids-in-generation store (p/current-commit synced) [3]) 3)))
        (a/<!! (p/close! synced)))
      (finally
        (delete-tree! dir)))))
