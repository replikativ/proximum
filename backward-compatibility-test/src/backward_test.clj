(ns backward-test
  "Cross-release persistence fixture; loaded only by the compatibility script."
  (:require [clojure.core.async :as async]
            [clojure.edn :as edn]
            [proximum.core :as proximum]
            [proximum.generations :as generations]))

(def ^:private store-id
  #uuid "17e4f444-3d70-4a41-a6c8-d3a12a63e6d0")

(defn- store-config []
  {:backend :file
   :path (str (System/getenv "BACK_COMPAT_ROOT") "/store")
   :id store-id})

(defn- mmap-dir []
  (str (System/getenv "BACK_COMPAT_ROOT") "/"
       (System/getenv "BACK_COMPAT_MMAP")))

(defn- f32s [x y z w]
  (float-array [(float x) (float y) (float z) (float w)]))

(def ^:private base-vectors
  [["north" (f32s 1 0 0 0)]
   ["east" (f32s 0 1 0 0)]])

(defn- add-vectors [index entries]
  (reduce (fn [current [id vector]]
            (proximum/insert current vector id {:source "compat"}))
          index
          entries))

(defn- generation-source []
  {:store-config {:backend :file
                  :path (str (System/getenv "BACK_COMPAT_ROOT") "/generations")
                  :id #uuid "5d0e6d0a-4c0e-4a63-9a53-0f3f3c0a7a11"}
   :mmap-dir (mmap-dir)})

(defn- generation-id-file []
  (str (System/getenv "BACK_COMPAT_ROOT") "/generation-id.edn"))

(defn- write-generation []
  (let [builder (generations/begin-generation-from-config
                 (assoc (generation-source)
                        :type :hnsw :dim 4 :capacity 64 :M 8
                        :distance :cosine :crypto-hash? true))]
    (doseq [[id vector] base-vectors]
      (generations/put! builder id vector {:source "release"}))
    (let [sealed (generations/rooted! (generations/seal! builder))]
      (spit (generation-id-file) (pr-str (generations/generation-id sealed)))
      (async/<!! (generations/close-view! sealed)))))

(defn- verify-generation []
  (let [source (generation-source)
        id (edn/read-string (slurp (generation-id-file)))
        view (generations/open-generation source id)
        builder (generations/begin-generation (:index view))
        _ (generations/put! builder "current" (f32s 0 0 0 1) {:source "current"})
        child (generations/rooted! (generations/seal! builder))
        child-id (generations/generation-id child)]
    (assert (= 2 (proximum/count-vectors (:index view))))
    (assert (contains? (generations/reachable-keys source id) id))
    (async/<!! (generations/close-view! child))
    (async/<!! (generations/close-view! view))
    (let [reopened (generations/open-generation source child-id)]
      (assert (= 3 (proximum/count-vectors (:index reopened))))
      (assert (= "north" (:id (first (proximum/search (:index reopened)
                                                      (f32s 2 0 0 0) 1)))))
      (async/<!! (generations/close-view! reopened)))))

(defn write [_]
  (write-generation)
  (let [created (proximum/create-index {:type :hnsw
                                        :dim 4
                                        :capacity 64
                                        :store-config (store-config)
                                        :mmap-dir (mmap-dir)})
        main (async/<!! (proximum/sync! (add-vectors created base-vectors)))
        feature-base (proximum/branch! main :feature)
        feature (async/<!! (proximum/sync!
                            (proximum/insert feature-base
                                             (f32s 0 0 1 0)
                                             "feature"
                                             {:source "release"})))]
    (proximum/close! feature)
    (proximum/close! main)))

(defn verify [_]
  (verify-generation)
  (let [main (proximum/load (store-config) :branch :main :mmap-dir (mmap-dir))
        feature (proximum/load (store-config) :branch :feature :mmap-dir (mmap-dir))]
    (try
      (assert (= 2 (proximum/count-vectors main)))
      (assert (= 3 (proximum/count-vectors feature)))
      (assert (some? (proximum/get-vector main "north")))
      (assert (nil? (proximum/get-vector main "feature")))
      (assert (some? (proximum/get-vector feature "feature")))
      (let [updated (proximum/insert main
                                     (f32s 0 0 0 1)
                                     "current"
                                     {:source "current"})
            synced (async/<!! (proximum/sync! updated))]
        (proximum/close! synced))
      (finally
        (proximum/close! feature)
        (proximum/close! main))))
  (let [main (proximum/load (store-config) :branch :main :mmap-dir (mmap-dir))
        feature (proximum/load (store-config) :branch :feature :mmap-dir (mmap-dir))]
    (try
      (assert (= 3 (proximum/count-vectors main)))
      (assert (some? (proximum/get-vector main "current")))
      (assert (= 3 (proximum/count-vectors feature)))
      (assert (nil? (proximum/get-vector feature "current")))
      (finally
        (proximum/close! feature)
        (proximum/close! main)))))
