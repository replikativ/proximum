(ns proximum.generations-test
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [hasch.core :as hasch]
            [konserve.core :as k]
            [konserve.gc-guard :as guard]
            [konserve.protocols :as kp]
            [konserve.store :as ks]
            [proximum.core :as core]
            [proximum.generations :as generations]
            [proximum.protocols :as p]
            [proximum.vectors :as vectors]
            [proximum.writing :as writing]))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory
        "proximum-generations-"
        (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- delete-tree! [path]
  (doseq [f (reverse (file-seq (io/file path)))]
    (io/delete-file f true)))

(defn- source-index [mmap-dir]
  (a/<!!
   (p/sync!
    (core/insert
     (core/create-index {:type :hnsw
                         :dim 2
                         :capacity 32
                         :crypto-hash? true
                         :store-config {:backend :memory :id (random-uuid)}
                         :mmap-dir mmap-dir})
     (float-array [0.0 0.0]) :base))))

(deftest rootless-bootstrap-creates-connects-and-validates-store
  (let [dir (temp-dir)
        store-id (random-uuid)
        store-config {:backend :memory :id store-id}
        config {:type :hnsw
                :dim 2
                :capacity 32
                :M 8
                :crypto-hash? true
                :store-config store-config
                :mmap-dir dir}
        first-builder (atom nil)
        second-builder (atom nil)]
    (try
      (is (false? (k/store-exists? store-config {:sync? true})))
      (reset! first-builder (generations/begin-generation-from-config config))
      (let [raw-store (p/raw-storage
                       (generations/builder-index @first-builder))]
        (is (true? (k/store-exists? store-config {:sync? true})))
        (is (nil? (k/get raw-store :index/config nil {:sync? true}))
            "a detached generation carries its own settings")
        (is (nil? (k/get raw-store :branches nil {:sync? true})))
        (a/<!! (generations/discard! @first-builder))
        (reset! first-builder nil)

        (testing "an existing store is connected, not recreated"
          (k/assoc raw-store :marker true {:sync? true})
          (reset! second-builder
                  (generations/begin-generation-from-config config))
          (is (true? (k/get (p/raw-storage
                             (generations/builder-index @second-builder))
                            :marker nil {:sync? true})))
          (is (nil? (k/get raw-store :branches nil {:sync? true})))
          (a/<!! (generations/discard! @second-builder))
          (reset! second-builder nil))

        (testing "native indexes still share one store-wide config and refuse drift"
          (let [native {:type :hnsw :dim 2 :capacity 32 :M 8 :crypto-hash? true
                        :store raw-store :mmap-dir dir}
                index (core/create-index native)
                stored-config (k/get raw-store :index/config nil {:sync? true})
                failure (try
                          (core/create-index (assoc native :dim 3))
                          nil
                          (catch clojure.lang.ExceptionInfo e e))]
            (try
              (is (= 2 (:dim stored-config)))
              (is (= :index-config-conflict
                     (:reason (ex-data failure))))
              (is (= stored-config
                     (k/get raw-store :index/config nil {:sync? true})))
              (finally
                (a/<!! (p/close! index)))))))
      (finally
        (when @first-builder
          (a/<!! (generations/discard! @first-builder)))
        (when @second-builder
          (a/<!! (generations/discard! @second-builder)))
        (delete-tree! dir)))))

(deftest generation-config-refuses-the-embedding-owners-live-store
  (let [dir (temp-dir)
        configured-id (random-uuid)
        raw-store (k/create-store {:backend :memory :id configured-id}
                                  {:sync? true})
        live-id (kp/store-id raw-store)
        config {:type :hnsw
                :dim 2
                :capacity 32
                :store raw-store
                ;; The prohibition is checked against `kp/store-id` on this
                ;; connected store, not against an independently supplied
                ;; `:store-config :id` alias.
                :forbidden-store-id live-id
                :mmap-dir dir}]
    (try
      (let [failure (try
                      (generations/begin-generation-from-config config)
                      nil
                      (catch clojure.lang.ExceptionInfo e e))]
        (is (= :proximum/generation-store-forbidden
               (:type (ex-data failure))))
        (is (= live-id (:store-id (ex-data failure))))
        (is (nil? (k/get raw-store :index/config nil {:sync? true})))
        (is (not (guard/in-flight? live-id))))
      (finally
        (delete-tree! dir)))))

(deftest empty-rootless-generation-roundtrip
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        store-id (kp/store-id raw-store)
        config {:type :hnsw
                :dim 2
                :capacity 32
                :crypto-hash? true
                :store raw-store
                :mmap-dir dir}
        builder (generations/begin-generation-from-config config)
        workspace-id (:workspace-id builder)]
    (try
      (testing "construction is guarded but publishes no Proximum ref"
        (is (guard/in-flight? store-id))
        (is (zero? (p/vector-count-total
                    (generations/builder-index builder))))
        (is (nil? (k/get raw-store :main nil {:sync? true})))
        (is (nil? (k/get raw-store :branches nil {:sync? true})))
        (is (nil? (k/get raw-store workspace-id nil {:sync? true})))
        (is (nil? (k/get raw-store :index/config nil {:sync? true}))))

      (let [sealed (generations/seal! builder)
            generation-id (generations/generation-id sealed)
            snapshot (k/get raw-store generation-id nil {:sync? true})
            roots (generations/reachable-keys config generation-id)
            opened (generations/open-generation config generation-id)]
        (try
          (testing "an empty generation is an immutable root with no native branch"
            (is (= #{} (:parents snapshot)))
            (is (some? snapshot))
            (is (zero? (p/vector-count-total
                        (generations/generation-index sealed))))
            (is (nil? (k/get raw-store :main nil {:sync? true})))
            (is (nil? (k/get raw-store :branches nil {:sync? true})))
            (is (nil? (k/get raw-store workspace-id nil {:sync? true}))))

          (testing "config-only reachability and exact restore are sufficient"
            (is (contains? roots generation-id))
            (is (not (contains? roots :index/config)))
            (is (every? #(not= ::missing
                               (k/get raw-store % ::missing {:sync? true}))
                        roots))
            (is (= generation-id (:generation-id opened)))
            (is (zero? (p/vector-count-total (:index opened)))))

          (generations/rooted! sealed)
          (is (identical? sealed (generations/rooted! sealed))
              "a second owner may acknowledge the same immutable generation")
          (is (not (guard/in-flight? store-id)))
          (finally
            (when (= :sealed-unrooted @(:status sealed))
              (generations/rooted! sealed))
            (a/<!! (generations/close-view! opened))
            (a/<!! (generations/close-view! sealed)))))
      (finally
        (when-not (#{:rooted :discarded} @(:status builder))
          (a/<!! (generations/discard! builder)))
        (delete-tree! dir)))))

(defn- seal-all! [config entries]
  (let [builder (generations/begin-generation-from-config config)]
    (doseq [[id vector] entries]
      (generations/put! builder id (float-array vector)))
    (generations/rooted! (generations/seal! builder))))

(defn- seal-one! [config id vector]
  (seal-all! config [[id vector]]))

(defn- reason [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (:reason (ex-data e)))))

(deftest differently-configured-generations-share-one-store
  (doseq [crypto-hash? [false true]]
    (testing (str "crypto-hash? " crypto-hash?)
      (let [dir (temp-dir)
            raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                      {:sync? true})
            base {:type :hnsw :capacity 32 :crypto-hash? crypto-hash?
                  :store raw-store :mmap-dir dir}
            config-a (assoc base :dim 2 :distance :euclidean)
            config-b (assoc base :dim 3 :distance :cosine :M 8 :seed 7)
            entries-a {:a [1.0 0.0] :a1 [0.0 1.0] :a2 [1.0 1.0] :a3 [2.0 1.0]}
            entries-b {:b [0.0 1.0 0.0] :b1 [1.0 0.0 0.0]
                       :b2 [0.0 0.0 1.0] :b3 [0.0 0.6 0.8]}
            sealed-a (seal-all! config-a entries-a)
            ;; A cosine index stores unit vectors.
            sealed-b (seal-all! config-b (assoc entries-b :b [0.0 2.0 0.0]))
            id-a (generations/generation-id sealed-a)
            id-b (generations/generation-id sealed-b)]
        (a/<!! (generations/close-view! sealed-a))
        (a/<!! (generations/close-view! sealed-b))
        (try
          ;; Only the store and a cache directory: the settings must come from
          ;; the generation itself.
          (let [source {:store raw-store :mmap-dir dir}
                a-view (generations/open-generation source id-a)
                b-view (generations/open-generation source id-b)]
            (try
              (is (= [1.0 0.0] (vec (core/get-vector (:index a-view) :a))))
              (is (= [0.0 1.0 0.0] (vec (core/get-vector (:index b-view) :b))))
              (is (= [:b] (mapv :id (core/search (:index b-view)
                                                 (float-array [0.0 1.0 0.0]) 1))))

              (testing "a descendant keeps the settings of its own source"
                (let [builder (generations/begin-generation (:index b-view))
                      _ (generations/put! builder :b4 (float-array [0.6 0.8 0.0]))
                      sealed (generations/rooted! (generations/seal! builder))
                      snapshot (fn [id] (k/get raw-store id nil {:sync? true}))]
                  (try
                    (is (= (:index-config (snapshot id-b))
                           (:index-config (snapshot (generations/generation-id sealed)))))
                    (finally
                      (a/<!! (generations/close-view! sealed))))))
              (finally
                (a/<!! (generations/close-view! a-view))
                (a/<!! (generations/close-view! b-view)))))

          (testing "each generation restores from exactly its reachable keys"
            (doseq [[id entries] [[id-a entries-a] [id-b entries-b]]]
              (let [copy (k/create-store {:backend :memory :id (random-uuid)}
                                         {:sync? true})]
                (doseq [key (generations/reachable-keys {:store raw-store} id)]
                  (k/assoc copy key (k/get raw-store key nil {:sync? true})
                           {:sync? true}))
                (let [view (generations/open-generation
                            {:store copy :mmap-dir dir} id)]
                  (try
                    ;; Search needs the edge chunks, lookup the vector chunks
                    ;; and both metadata trees.
                    (doseq [[external-id vector] entries]
                      (is (= (mapv float vector)
                             (vec (core/get-vector (:index view) external-id))))
                      (is (= (set (keys entries))
                             (set (map :id (core/search (:index view)
                                                        (float-array vector)
                                                        (count entries)))))))
                    (finally
                      (a/<!! (generations/close-view! view))))))))
          (finally
            (delete-tree! dir)))))))

(deftest native-branches-of-one-store-share-one-config
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        base {:type :hnsw :capacity 32 :store raw-store :mmap-dir dir}
        sealed-2 (seal-one! (assoc base :dim 2) :a [1.0 0.0])
        sealed-3 (seal-one! (assoc base :dim 3) :b [1.0 0.0 0.0])
        branch* (atom nil)]
    (try
      (reset! branch* (core/branch! (generations/generation-index sealed-2) :feature))
      (is (= 2 (:dim (k/get raw-store :index/config nil {:sync? true})))
          "the first native branch records its settings")
      (is (= :index-config-conflict
             (reason #(core/branch! (generations/generation-index sealed-3) :other))))
      (is (= :index-config-conflict
             (reason #(core/reset! @branch* (generations/generation-id sealed-3)))))
      (is (= #{:feature} (k/get raw-store :branches nil {:sync? true})))
      (is (= 2 (:dim (:index-config (k/get raw-store :feature nil {:sync? true})))))
      (finally
        (some-> @branch* p/close! a/<!!)
        (a/<!! (generations/close-view! sealed-2))
        (a/<!! (generations/close-view! sealed-3))
        (delete-tree! dir)))))

(deftest a-generation-is-written-as-its-store-writes
  (doseq [serializer [:FressianSerializer :BoringSerializer]
          crypto-hash? [false true]]
    (testing [serializer crypto-hash?]
      (let [dir (temp-dir)
            store-config {:backend :file :id (random-uuid) :path (str dir "/store")
                          :config {:encoding {:serializer serializer}}}
            entries (for [i (range 1200)] [i [(float i) (float (- i))]])
            config (fn [store mmap]
                     {:type :hnsw :dim 2 :capacity 2000 :crypto-hash? crypto-hash?
                      :store store :mmap-dir (str dir "/" mmap)})
            store (ks/create-store store-config {:sync? true})]
        (try
          (let [sealed (seal-all! (config store "written") entries)
                root (generations/generation-id sealed)
                _ (a/<!! (generations/close-view! sealed))
                _ (ks/release-store store-config store {:sync? true})
                again (ks/connect-store store-config {:sync? true})]
            (try
              (let [opened (generations/open-generation (config again "read") root)
                    index (generations/generation-index opened)]
                (try
                  (is (= 1200 (core/count-vectors index)))
                  (is (every? (fn [[id v]] (= v (vec (core/get-vector index id)))) entries))
                  (is (= 700 (:id (first (core/search index (float-array [700 -700]) 1)))))
                  (is (seq (generations/reachable-keys index root)))
                  (finally (a/<!! (generations/close-view! opened)))))
              (finally (ks/release-store store-config again {:sync? true}))))
          (finally (delete-tree! dir)))))))

(deftest an-empty-crypto-generation-does-not-replace-datahikes-empty-leaf
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        ;; Datahike's address of an empty leaf with :crypto-hash?.
        address (hasch/uuid [])
        builder (do (k/assoc raw-store address :datahike-leaf {:sync? true})
                    (generations/begin-generation-from-config
                     {:type :hnsw :dim 2 :capacity 32 :crypto-hash? true
                      :store raw-store :mmap-dir dir}))
        sealed (generations/rooted! (generations/seal! builder))]
    (try
      (is (= :datahike-leaf (k/get raw-store address nil {:sync? true})))
      (is (not (contains? (generations/reachable-keys
                           {:store raw-store} (generations/generation-id sealed))
                          address)))
      (finally
        (a/<!! (generations/close-view! sealed))
        (delete-tree! dir)))))

(deftest a-store-of-another-database-keeps-its-data
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        node-id (random-uuid)
        owner {:branches #{:db}
               :db {:eavt-key node-id}
               node-id {:keys [1 2 3]}}
        config {:type :hnsw :dim 2 :capacity 32 :store raw-store :mmap-dir dir}
        _ (doseq [[key value] owner]
            (k/assoc raw-store key value {:sync? true}))
        sealed (seal-one! config :a [1.0 0.0])
        index (generations/generation-index sealed)
        generation-id (generations/generation-id sealed)]
    (try
      (doseq [[operation f]
              {"gc!" #(core/gc! index (java.util.Date. 0)
                                {:generation-ids
                                 #{(generations/generation-id sealed)}})
               "create-index" #(core/create-index config)
               "branch!" #(core/branch! index :feature)
               "delete-branch!" #(core/delete-branch! index :db)
               "reset!" #(core/reset! index generation-id)}]
        (is (= :store-owned-by-another-database (reason f)) operation))
      (is (nil? (k/get raw-store :index/config nil {:sync? true})))
      (doseq [[key value] owner]
        (is (= value (k/get raw-store key nil {:sync? true}))))
      (finally
        (a/<!! (generations/close-view! sealed))
        (delete-tree! dir)))))

(deftest generations-without-their-own-config-use-the-store-wide-one
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        source {:store raw-store :mmap-dir dir}
        sealed (seal-one! (assoc source :type :hnsw :dim 2 :capacity 32 :M 8)
                          :a [1.0 0.0])
        id (generations/generation-id sealed)
        snapshot (k/get raw-store id nil {:sync? true})]
    (a/<!! (generations/close-view! sealed))
    (try
      ;; The layout written before snapshots carried their settings.
      (k/assoc raw-store :index/config
               (dissoc (:index-config snapshot) :ml :ef-construction :ef-search)
               {:sync? true})
      (k/assoc raw-store id (dissoc snapshot :index-config) {:sync? true})
      (is (contains? (generations/reachable-keys source id) :index/config))
      (testing "older versions would open a different configuration with this one"
        (is (= :generation-config-conflict
               (reason #(generations/begin-generation-from-config
                         (assoc source :type :hnsw :dim 2 :distance :cosine))))))
      (let [view (generations/open-generation source id)
            builder (generations/begin-generation (:index view))
            _ (generations/put! builder :b (float-array [0.0 1.0]))
            child (generations/rooted! (generations/seal! builder))
            child-id (generations/generation-id child)]
        (try
          (is (= [1.0 0.0] (vec (core/get-vector (:index view) :a))))
          (is (= (:index-config snapshot)
                 (:index-config (k/get raw-store child-id nil {:sync? true})))
              "the next generation carries the complete settings")
          (is (not (contains? (generations/reachable-keys source child-id)
                              :index/config)))
          (finally
            (a/<!! (generations/close-view! child))
            (a/<!! (generations/close-view! view)))))
      (testing "a generation without any settings is refused"
        (k/dissoc raw-store :index/config {:sync? true})
        (is (= :generation-config-not-found
               (reason #(generations/reachable-keys source id)))))
      (finally
        (delete-tree! dir)))))

(deftest rootless-construction-failure-releases-guard
  (let [dir (temp-dir)
        raw-store (k/create-store {:backend :memory :id (random-uuid)}
                                  {:sync? true})
        store-id (kp/store-id raw-store)
        failure (ex-info "injected rootless construction failure"
                         {:reason :injected-failure})]
    (try
      (is (identical?
           failure
           (try
             (with-redefs [p/create-index (fn [_] (throw failure))]
               (generations/begin-generation-from-config
                {:type :hnsw
                 :dim 2
                 :capacity 32
                 :store raw-store
                 :mmap-dir dir}))
             nil
             (catch Throwable e e))))
      (is (not (guard/in-flight? store-id)))
      (is (nil? (k/get raw-store :main nil {:sync? true})))
      (is (nil? (k/get raw-store :branches nil {:sync? true})))
      (finally
        (delete-tree! dir)))))

(deftest branch-free-generation-roundtrip
  (let [dir (temp-dir)
        source (source-index dir)
        store (p/raw-storage source)
        store-id (kp/store-id store)
        original-head (k/get store :main nil {:sync? true})
        original-branches (k/get store :branches nil {:sync? true})
        builder (generations/begin-generation source)]
    (try
      (generations/put! builder :new (float-array [1.0 0.0]) {:kind :new})
      (testing "the private builder does not mutate its source's logical state"
        (is (nil? (core/get-vector source :new)))
        (is (not (identical? (p/vector-storage source)
                             (p/vector-storage (generations/builder-index builder)))))
        (is (= 1 (vectors/count-vectors (p/vector-storage source))))
        (is (= 2 (vectors/count-vectors
                  (p/vector-storage (generations/builder-index builder))))))

      (let [sealed (generations/seal! builder)
            generation-id (generations/generation-id sealed)
            roots (generations/reachable-keys source generation-id)
            opened (generations/open-generation source generation-id)]
        (try
          (testing "seal writes only the immutable generation"
            (is (= original-head (k/get store :main nil {:sync? true})))
            (is (= original-branches (k/get store :branches nil {:sync? true})))
            (is (some? (k/get store generation-id nil {:sync? true})))
            (is (= [1.0 0.0]
                   (vec (core/get-vector (generations/generation-index sealed) :new))))
            (is (nil? (core/get-vector source :new))))

          (testing "an exact-id restore has an independent cache"
            (is (= generation-id (:generation-id opened)))
            (is (= [1.0 0.0] (vec (core/get-vector (:index opened) :new))))
            (is (not= (:mmap-path sealed) (:mmap-path opened))))

          (testing "reachability is exact and sufficient at the storage-key boundary"
            (is (contains? roots generation-id))
            (is (not (contains? roots :index/config)))
            (is (every? #(not= ::missing
                               (k/get store % ::missing {:sync? true}))
                        roots)))

          ;; Model the embedding owner durably recording generation-id.
          (is (guard/in-flight? store-id))
          (generations/rooted! sealed)
          (is (not (guard/in-flight? store-id)))
          (finally
            (when (= :sealed-unrooted @(:status sealed))
              (generations/rooted! sealed))
            (a/<!! (generations/close-view! opened))
            (a/<!! (generations/close-view! sealed)))))
      (finally
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest linear-generation-derivation-is-zero-copy-and-exclusive
  (let [dir (temp-dir)
        source (source-index dir)
        builder* (atom nil)]
    (try
      (let [builder (generations/begin-generation source)
            _ (reset! builder* builder)
            source-vectors (p/vector-storage source)
            child-vectors (p/vector-storage (generations/builder-index builder))]
        (is (not (identical? source-vectors child-vectors))
            "logical writer state is never shared")
        (is (identical? (:mmap-resource source-vectors)
                        (:mmap-resource child-vectors))
            "one linear descendant shares the contiguous local cache")
        (is (= (:mmap-path source-vectors) (:mmap-path child-vectors)))
        (generations/put! builder :child (float-array [1.0 0.0]))
        (is (nil? (core/get-vector source :child)))
        (is (= :linear-generation-already-derived
               (try
                 (generations/begin-generation source)
                 nil
                 (catch clojure.lang.ExceptionInfo failure
                   (:reason (ex-data failure))))))
        (a/<!! (generations/discard! builder))
        (reset! builder* nil)

        (testing "discard releases the source reservation"
          (let [replacement (generations/begin-generation source)]
            (reset! builder* replacement)
            (generations/put! replacement :replacement
                              (float-array [2.0 0.0]))
            (is (= [2.0 0.0]
                   (vec (core/get-vector
                         (generations/builder-index replacement)
                         :replacement)))))))
      (finally
        (when @builder*
          (a/<!! (generations/discard! @builder*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest linear-generation-chain-retains-cache-until-final-descendant-closes
  (let [dir (temp-dir)
        source (source-index dir)
        first* (atom nil)
        second* (atom nil)]
    (try
      (let [first-builder (generations/begin-generation source)
            _ (generations/put! first-builder :first (float-array [1.0 0.0]))
            first (generations/seal! first-builder)
            _ (reset! first* first)
            _ (generations/rooted! first)
            second-builder (generations/begin-generation
                            (generations/generation-index first))
            _ (generations/put! second-builder :second (float-array [2.0 0.0]))
            second (generations/seal! second-builder)
            _ (reset! second* second)
            _ (generations/rooted! second)
            resource (:mmap-resource
                      (p/vector-storage (generations/generation-index second)))]
        (is (= 3 @(:refs resource)))
        (is (nil? (core/get-vector source :first)))
        (is (nil? (core/get-vector
                   (generations/generation-index first) :second)))

        ;; Closing an intermediate ancestor cannot invalidate the final
        ;; descendant or make an older ancestor eligible to fork into the same
        ;; suffix. Each logical generation contributes one resource ref.
        (a/<!! (generations/close-view! first))
        (reset! first* nil)
        (is (= 2 @(:refs resource)))
        (is (= :linear-generation-already-derived
               (try
                 (generations/begin-generation source)
                 nil
                 (catch clojure.lang.ExceptionInfo failure
                   (:reason (ex-data failure))))))
        (is (= [1.0 0.0]
               (vec (core/get-vector
                     (generations/generation-index second) :first))))
        (is (= [2.0 0.0]
               (vec (core/get-vector
                     (generations/generation-index second) :second))))

        (a/<!! (generations/close-view! second))
        (reset! second* nil)
        (is (= 1 @(:refs resource)))
        (testing "closing the final descendant rolls the tip back past closed ancestors"
          (let [replacement (generations/begin-generation source)]
            (a/<!! (generations/discard! replacement)))))
      (finally
        (when @second*
          (a/<!! (generations/close-view! @second*)))
        (when @first*
          (a/<!! (generations/close-view! @first*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest reused-linear-cache-does-not-change-durable-history
  (let [dir (temp-dir)
        source (source-index dir)
        first* (atom nil)
        replacement* (atom nil)
        opened-first* (atom nil)
        opened-replacement* (atom nil)]
    (try
      (let [first-builder (generations/begin-generation source)
            _ (generations/put! first-builder :first (float-array [1.0 0.0]))
            first (generations/seal! first-builder)
            _ (reset! first* first)
            _ (generations/rooted! first)
            first-id (generations/generation-id first)]
        ;; Release the tip, then derive an alternative child from the source.
        ;; It deliberately reuses and overwrites the same physical vector slot.
        (a/<!! (generations/close-view! first))
        (reset! first* nil)
        (let [replacement-builder (generations/begin-generation source)
              _ (generations/put! replacement-builder :replacement
                                  (float-array [2.0 0.0]))
              replacement (generations/seal! replacement-builder)
              _ (reset! replacement* replacement)
              _ (generations/rooted! replacement)
              replacement-id (generations/generation-id replacement)
              opened-first (generations/open-generation source first-id)
              _ (reset! opened-first* opened-first)
              opened-replacement
              (generations/open-generation source replacement-id)
              _ (reset! opened-replacement* opened-replacement)]
          (is (= [1.0 0.0]
                 (vec (core/get-vector
                       (generations/generation-index opened-first) :first))))
          (is (nil? (core/get-vector
                     (generations/generation-index opened-first) :replacement)))
          (is (= [2.0 0.0]
                 (vec (core/get-vector
                       (generations/generation-index opened-replacement)
                       :replacement))))
          (is (nil? (core/get-vector
                     (generations/generation-index opened-replacement)
                     :first)))))
      (finally
        (doseq [generation [@opened-replacement* @opened-first* @replacement*
                            @first*]]
          (when generation
            (a/<!! (generations/close-view! generation))))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest retained-generation-views-have-independent-lifetimes
  (let [dir (temp-dir)
        source (source-index dir)
        builder (generations/begin-generation source)
        sealed* (atom nil)
        view* (atom nil)
        retained* (atom nil)]
    (try
      (generations/put! builder :new (float-array [1.0 0.0]))
      (let [sealed (generations/seal! builder)
            _ (reset! sealed* sealed)
            generation-id (generations/generation-id sealed)
            view (generations/open-generation source generation-id)
            _ (reset! view* view)
            retained (generations/retain-generation-view view)
            _ (reset! retained* retained)
            mmap-path (:mmap-path view)]
        (generations/rooted! sealed)
        (is (identical? (:index view) (:index retained)))
        (is (= mmap-path (:mmap-path retained)))
        (a/<!! (generations/close-view! view))
        (a/<!! (generations/close-view! view))
        (is (.exists (io/file mmap-path))
            "one logical close cannot delete another DB value's mmap")
        (is (= [1.0 0.0]
               (vec (core/get-vector (generations/generation-index retained)
                                     :new))))
        (a/<!! (generations/close-view! retained))
        (is (not (.exists (io/file mmap-path)))
            "the last lease closes the native handle and removes its cache"))
      (finally
        (when (and @retained* (not @(:closed? @retained*)))
          (a/<!! (generations/close-view! @retained*)))
        (when (and @view* (not @(:closed? @view*)))
          (a/<!! (generations/close-view! @view*)))
        (when @sealed*
          (a/<!! (generations/close-view! @sealed*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest sealed-generation-can-transfer-its-live-query-view
  (let [dir (temp-dir)
        source (source-index dir)
        builder (generations/begin-generation source)
        sealed* (atom nil)
        view* (atom nil)]
    (try
      (generations/put! builder :new (float-array [1.0 0.0]))
      (let [sealed (generations/seal! builder)
            _ (reset! sealed* sealed)
            view (generations/take-generation-view! sealed)
            _ (reset! view* view)
            mmap-path (:mmap-path sealed)]
        (is (identical? (generations/generation-index sealed)
                        (generations/generation-index view)))
        (is (= mmap-path (:mmap-path view)))
        (is (= :generation-view-already-transferred
               (:reason
                (ex-data
                 (try
                   (generations/take-generation-view! sealed)
                   nil
                   (catch clojure.lang.ExceptionInfo failure failure))))))

        ;; The sealed value now owns only guard acknowledgement. Closing it
        ;; after publication cannot invalidate the transferred query handle.
        (generations/rooted! sealed)
        (a/<!! (generations/close-view! sealed))
        (is (= [1.0 0.0]
               (vec (core/get-vector (generations/generation-index view)
                                     :new))))
        (is (.exists (io/file mmap-path)))

        (a/<!! (generations/close-view! view))
        (is (.exists (io/file mmap-path))
            "the native source branch owns the shared reusable cache")
        (is (= 1 @(:refs (:mmap-resource
                          (p/vector-storage source))))))
      (finally
        (when (and @sealed* (= :sealed-unrooted @(:status @sealed*)))
          (generations/discard! @sealed*))
        (when (and @view* (not @(:closed? @view*)))
          (a/<!! (generations/close-view! @view*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest aborted-transferred-generation-separates-guard-and-view-cleanup
  (let [dir (temp-dir)
        source (source-index dir)
        store-id (kp/store-id (p/raw-storage source))
        builder (generations/begin-generation source)
        sealed* (atom nil)
        view* (atom nil)]
    (try
      (generations/put! builder :new (float-array [1.0 0.0]))
      (let [sealed (generations/seal! builder)
            _ (reset! sealed* sealed)
            view (generations/take-generation-view! sealed)
            _ (reset! view* view)
            mmap-path (:mmap-path view)]
        (is (guard/in-flight? store-id))
        (a/<!! (generations/discard! sealed))
        (is (not (guard/in-flight? store-id)))
        (is (.exists (io/file mmap-path))
            "discard releases the guard but not transferred ownership")
        (is (= [1.0 0.0]
               (vec (core/get-vector (generations/generation-index view)
                                     :new))))
        (a/<!! (generations/close-view! view))
        (is (.exists (io/file mmap-path))
            "the native source branch owns the shared reusable cache")
        (is (= 1 @(:refs (:mmap-resource
                          (p/vector-storage source))))))
      (finally
        (when (and @sealed* (= :sealed-unrooted @(:status @sealed*)))
          (generations/discard! @sealed*))
        (when (and @view* (not @(:closed? @view*)))
          (a/<!! (generations/close-view! @view*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest publication-hold-does-not-retain-the-native-generation
  (let [dir (temp-dir)
        source (source-index dir)
        store-id (kp/store-id (p/raw-storage source))
        builder (generations/begin-generation source)
        view* (atom nil)
        hold* (atom nil)]
    (try
      (generations/put! builder :new (float-array [1.0 0.0]))
      (let [sealed (generations/seal! builder)
            view (generations/take-generation-view! sealed)
            _ (reset! view* view)
            hold (generations/take-publication-hold! sealed)
            _ (reset! hold* hold)]
        (is (= (generations/generation-id sealed) (:generation-id hold)))
        (is (nil? (:index hold)))
        (is (nil? (:mmap-path hold)))
        (is (guard/in-flight? store-id))
        (is (= :generation-publication-hold-transferred
               (:reason
                (ex-data
                 (try
                   (generations/take-publication-hold! sealed)
                   nil
                   (catch clojure.lang.ExceptionInfo failure failure))))))
        (a/<!! (generations/close-view! sealed))
        (is (guard/in-flight? store-id)
            "ordinary sealed-handle cleanup does not complete its transferred hold")
        (let [original-done guard/done!
              attempts (atom 0)
              failure (ex-info "injected durable completion failure"
                               {:reason :injected-completion-failure})]
          (is (identical?
               failure
               (try
                 (with-redefs [guard/done!
                               (fn [sid token]
                                 (if (= 1 (swap! attempts inc))
                                   (throw failure)
                                   (original-done sid token)))]
                   (generations/root-publication! hold))
                 nil
                 (catch Throwable thrown thrown))))
          (is (false? @(:completed? hold)))
          (is (guard/in-flight? store-id))
          (with-redefs [guard/done! original-done]
            (generations/root-publication! hold)))
        (generations/root-publication! hold)
        (is (not (guard/in-flight? store-id)))
        (is (= [1.0 0.0]
               (vec (core/get-vector (generations/generation-index view)
                                     :new)))))
      (finally
        (when (and @hold* (not @(:completed? @hold*)))
          (generations/abort-publication! @hold*))
        (when (and @view* (not @(:closed? @view*)))
          (a/<!! (generations/close-view! @view*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest seal-failure-never-publishes-or-mutates-source
  (let [dir (temp-dir)
        source (source-index dir)
        store (p/raw-storage source)
        store-id (kp/store-id store)
        original-head (k/get store :main nil {:sync? true})
        builder (generations/begin-generation source)]
    (try
      (generations/put! builder :never-visible (float-array [2.0 0.0]))
      (let [failure (ex-info "injected immutable-generation write failure"
                             {:reason :injected-failure})]
        (is (identical?
             failure
             (try
               (with-redefs [writing/write-generation! (fn [& _] (throw failure))]
                 (generations/seal! builder))
               nil
               (catch Throwable e e)))))
      (is (= :failed @(:status builder)))
      (is (guard/in-flight? store-id))
      (is (= original-head (k/get store :main nil {:sync? true})))
      (is (nil? (core/get-vector source :never-visible)))
      (finally
        (a/<!! (generations/discard! builder))
        (is (not (guard/in-flight? store-id)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest generation-builder-batch-insertion-is-atomic
  (let [dir (temp-dir)
        source (source-index dir)
        builder (generations/begin-generation source)]
    (try
      (generations/put-batch!
       builder
       [(float-array [1.0 0.0]) (float-array [2.0 0.0])]
       [:one :two]
       {:parallelism 2})
      (is (= [1.0 0.0]
             (vec (core/get-vector (generations/builder-index builder) :one))))
      (is (= [2.0 0.0]
             (vec (core/get-vector (generations/builder-index builder) :two))))
      (let [before (core/count-vectors (generations/builder-index builder))]
        (is (= :dimension-mismatch
               (try
                 (generations/put-batch!
                  builder
                  [(float-array [3.0 0.0]) (float-array [4.0])]
                  [:three :invalid])
                 nil
                 (catch clojure.lang.ExceptionInfo failure
                   (:reason (ex-data failure))))))
        (is (= before
               (core/count-vectors (generations/builder-index builder)))
            "a malformed later vector prevents the entire batch from appending"))
      (finally
        (a/<!! (generations/discard! builder))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))

(deftest contaminated-source-handle-is-rejected
  (let [dir (temp-dir)
        source (source-index dir)
        ;; Current Proximum descendants share the source VectorStore.  This is
        ;; the condition the generation boundary must detect, not bless.
        descendant (core/insert source (float-array [3.0 0.0]) :descendant)]
    (try
      (is (= 1 (p/vector-count-total source)))
      (is (= 2 (vectors/count-vectors (p/vector-storage source))))
      (is (= :generation-source-storage-mutated
             (try
               (generations/begin-generation source)
               nil
               (catch clojure.lang.ExceptionInfo e
                 (:reason (ex-data e))))))
      (finally
        ;; One close only: these two legacy values share the same VectorStore.
        (a/<!! (p/close! descendant))
        (delete-tree! dir)))))

(deftest a-source-with-an-open-generation-cannot-be-appended-to
  ;; The builder shares the source's mmap and continues at the source's count.
  ;; An insert through the source claimed the same next slot and replaced the
  ;; builder's vector with its own.
  (let [dir (temp-dir)
        source (source-index dir)
        builder* (atom nil)]
    (try
      (let [builder (generations/begin-generation source)]
        (reset! builder* builder)
        (generations/put! builder :child (float-array [1.0 2.0]))
        (is (= :vector-store-not-linear-tip
               (try
                 (core/insert source (float-array [5.0 6.0]) :intruder)
                 nil
                 (catch clojure.lang.ExceptionInfo failure
                   (:reason (ex-data failure))))))
        (is (= [1.0 2.0]
               (vec (core/get-vector (generations/builder-index builder) :child)))
            "the builder's vector is still its own")
        (a/<!! (generations/discard! builder))
        (reset! builder* nil)
        (testing "once the generation is closed the source is writable again"
          (let [after (core/insert source (float-array [5.0 6.0]) :later)]
            (is (= [5.0 6.0] (vec (core/get-vector after :later)))))))
      (finally
        (when @builder*
          (a/<!! (generations/discard! @builder*)))
        (a/<!! (p/close! source))
        (delete-tree! dir)))))
