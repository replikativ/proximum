(ns proximum.private-worlds-test
  (:require [clojure.core.async :as a]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [konserve.core :as k]
            [proximum.core :as px]
            [proximum.edges :as edges]
            [proximum.generations :as g]
            [proximum.storage :as storage]
            [proximum.world-model :as model]
            [proximum.yggdrasil.checkpoints :as cp]
            [yggdrasil.protocols :as p])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def settings {:type :hnsw :dim 2 :capacity 4096 :M 8 :seed 42})
(def opts {:sync? true})
(defn- configured [s] (p/with-checkpoints s {:exclusive? true}))
(defn- reason [f] (try (f) nil (catch Exception e (or (:type (ex-data e)) (:reason (ex-data e))))))
(defn- read-vector [idx key] (some-> (px/get-vector idx key) vec))
(defn- add! [s slot base id]
  (first (p/write-at! s slot base
                      (fn [builder]
                        (g/put! builder id (float-array [id (- id)]) {:row id})
                        :ok))))

(defn- trial [backend f]
  (let [dir (.toFile (Files/createTempDirectory "proximum-worlds" (make-array FileAttribute 0)))
        config {:backend backend :id (random-uuid) :path (str dir "/store")}
        store (storage/create-store-sync config)]
    (try
      (f {:store store :epoch (random-uuid) :workspace (str dir "/cache")})
      (finally
        (k/release-store config store opts)
        (doseq [file (reverse (file-seq dir))] (io/delete-file file))))))

(deftest generated-protection-traces
  (doseq [backend [:file :memory]]
    (testing (name backend)
      (trial
       backend
       (fn [args]
         (with-open [s (configured (cp/create! args settings))]
           (let [rng (java.util.Random. 7560)
                 choose (fn [items] (nth items (.nextInt rng (count items))))
                 seed (p/checkpoint-id s)]
             (loop [i 1 m (model/initial seed) ids [seed]]
               (when (<= i 72)
                 (let [slot (str "n" (.nextInt rng 8))
                       op (if (get (:roots m) slot)
                            (choose [:release :release :edit :retain])
                            (choose [:retain :edit :edit]))
                       parent (choose ids)
                       proposal [op slot parent ::unassigned]
                       expected (model/step m proposal)
                       result (try
                                (case op
                                  :release (p/release! s [slot])
                                  :retain (p/retain! s slot parent)
                                  :edit (add! s slot parent i))
                                (catch clojure.lang.ExceptionInfo e
                                  (case (:type (ex-data e))
                                    ::p/root-exists :collision
                                    ::p/version-gone :gone
                                    (throw e))))
                       after (if (keyword? expected)
                               (do (is (= expected result)) m)
                               (do
                                 (is (if (= op :edit) (uuid? result) (nil? result)))
                                 (model/step m [op slot parent result [i [(double i) (double (- i))]]])))
                       next-ids (cond-> ids (uuid? result) (conj result))
                       protected (choose (filterv (model/live after) next-ids))
                       values (get-in after [:values protected])]
                   (is (= (set (keys (dissoc (:roots after) :seed))) (p/root-names s)))
                   (when (zero? (mod i 12)) (cp/collect! s))
                   (p/with-checkpoint s protected
                     (fn [idx]
                       (is (= (count values) (px/count-vectors idx)))
                       (doseq [[key value] values] (is (= value (read-vector idx key))))))
                   (is (= (model/incoming after) (get-in @(:cache s) [:index :refs])))
                   (recur (inc i) after next-ids))))
             (p/release! s (p/root-names s))
             (cp/collect! s)
             (is (empty? (p/root-names s)))
             (is (= 0 (p/with-checkpoint s seed px/count-vectors))))))))))

(deftest exact-history-and-physical-collection
  (trial
   :file
   (fn [{:keys [store workspace] :as args}]
     (let [[key seed b c]
           (with-open [s (configured (cp/create! args settings))]
             (let [seed (p/checkpoint-id s)
                   b (first (p/write-at! s "first" seed
                                         (fn [w]
                                           (doseq [i (range 1100)]
                                             (g/put! w i (float-array [i (- i)]) {:row i}))
                                           :ok)))
                   c (first (p/write-at! s "next" b
                                         (fn [w]
                                           (g/delete! w 25)
                                           (g/put! w 1100 (float-array [1100 -1100]))
                                           :ok)))
                   d (add! s "sibling" seed 42)]
               (is (not (p/includes-checkpoint? s c d)))
               (is (p/includes-checkpoint? s c b))
               (p/release! s ["sibling" "first"])
               (is (= ::p/version-gone (reason #(p/retain! s "missing" d))))
               (Thread/sleep 5)
               (cp/collect! s)
               (is (not (k/exists? store d opts)))
               (is (= #{b} (:parents (p/snapshot-meta s c))))
               (is (= (p/as-of s c) {:identity (p/checkpoint-key s) :version c}))
               [(p/checkpoint-key s) seed b c]))]
       (is (= ::cp/invalid-directory (reason #(cp/reopen! (assoc args :epoch (random-uuid))))))
       (with-open [s (configured (cp/reopen! args))]
         (is (= key (p/checkpoint-key s)))
         (is (= seed (p/checkpoint-id s)))
         (is (= #{"next"} (p/root-names s)))
         (is (= [25.0 -25.0] (p/with-checkpoint s b #(read-vector % 25))))
         (is (nil? (p/with-checkpoint s c #(read-vector % 25))))
         (is (= [1100.0 -1100.0] (p/with-checkpoint s c #(read-vector % 1100))))
         (is (= 700 (p/with-checkpoint s b #(:row (px/get-metadata % 700)))))
         (is (= 700 (p/with-checkpoint s b #(:id (first (px/search % (float-array [700 -700]) 1))))))
         (p/release! s ["next"])
         (cp/collect! s)
         (is (= ::p/version-gone (reason #(p/as-of s b))))
         (is (= ::p/version-gone (reason #(p/retain! s "rescue" b))))
         (is (= #{"lease"} (set (.list (io/file workspace))))))))))

(deftest native-fence-and-lease
  (trial
   :file
   (fn [{:keys [store workspace] :as args}]
     (let [s (configured (cp/create! args settings))
           seed (p/checkpoint-id s)]
       (try
         (is (not (p/supports-conditional-publication? s)))
         (is (= ::p/unsupported (reason #(p/publish! s seed seed))))
         (is (= ::p/unsupported (reason #(p/with-checkpoints s {}))))
         (is (= ::cp/busy (reason #(cp/reopen! args))))
         (is (= :store-owned-by-another-database (reason #(storage/ensure-native-store! store "gc!"))))
         (p/with-checkpoint s seed
           (fn [_]
             (is (= ::cp/busy (reason #(.close s))))
             (is (= ::cp/busy (reason #(cp/collect! s))))))
         (finally (.close s)))
       (is (= ::cp/closed (reason #(p/checkpoint-id s))))
       (is (= ::cp/nonempty (reason #(cp/create! (assoc args :workspace (str workspace "-2")) settings))))
       (with-open [again (configured (cp/reopen! args))]
         (.close s)
         (is (= ::cp/busy (reason #(cp/reopen! args))))
         (is (= seed (p/checkpoint-id again))))))))

(deftest failures-leave-cleanable-reservations
  (trial
   :file
   (fn [{:keys [workspace] :as args}]
     (with-open [s (configured (cp/create! args settings))]
       (let [seed (p/checkpoint-id s)]
         (is (= ::cp/callback
                (reason #(p/write-at! s "attempt" seed
                                      (fn [w]
                                        (g/put! w :x (float-array [1 2]))
                                        (throw (ex-info "nested collision" {:type ::p/root-exists})))))))
         (is (= #{"attempt"} (p/root-names s)))
         (is (= ::p/root-exists (reason #(p/write-at! s "attempt" seed identity))))
         (p/release! s ["attempt" "attempt"])
         (is (= #{"lease"} (set (.list (io/file workspace)))))
         (is (= ::p/invalid-root (reason #(p/retain! s "../name" seed)))))))))

(deftest overlapping-writers-have-independent-vector-slots
  (trial
   :file
   (fn [args]
     (with-open [s (configured (cp/create! args settings))]
       (let [seed (p/checkpoint-id s)
             ready (promise) resume (promise)
             a (future (p/write-at! s "one" seed
                                    (fn [w]
                                      (g/put! w 1 (float-array [1 0]))
                                      (deliver ready true)
                                      (deref resume 10000 :timeout))))]
         (try
           (is (= true (deref ready 10000 :timeout)))
           (is (= ::cp/busy (reason #(p/release! s ["one"]))))
           (is (= ::cp/busy (reason #(cp/collect! s))))
           (let [b (add! s "two" seed 2)]
             (deliver resume :ok)
             (let [[id answer] @a]
               (is (= :ok answer))
               (is (= [1.0 0.0] (p/with-checkpoint s id #(read-vector % 1))))
               (is (= [2.0 -2.0] (p/with-checkpoint s b #(read-vector % 2))))
               (is (nil? (p/with-checkpoint s b #(read-vector % 1))))))
           (finally (deliver resume :done) @a)))))))

(deftest lost-acknowledgement-reconciles-by-revision
  (doseq [landed? [false true]]
    (trial
     :file
     (fn [args]
       (with-open [s (configured (cp/create! args settings))]
         (let [seed (p/checkpoint-id s)
               before (model/initial seed)
               candidate (atom nil)
               put @#'cp/install!]
           (with-redefs-fn
             {#'cp/install! (fn [o rev roots]
                              (if (= seed (get roots "a"))
                                (put o rev roots)
                                (do
                                  (reset! candidate (get roots "a"))
                                  (when landed? (put o rev roots))
                                  (throw (ex-info "lost" {:type ::lost})))))}
             #(is (= ::lost (reason (fn [] (add! s "a" seed 42))))))
           (let [roots (first (#'cp/authority s))]
             (is ((model/after-crash before "a" seed @candidate) roots))
             (is (= (if landed? @candidate seed) (get roots "a"))))
           (p/retain! s "review" (if landed? @candidate seed))
           (p/release! s ["a"])
           (cp/collect! s)
           (if landed?
             (is (= [42.0 -42.0] (p/with-checkpoint s @candidate #(read-vector % 42))))
             (is (= ::p/version-gone (reason #(p/retain! s "rescue" @candidate)))))))))))

(deftest missing-vector-chunk-prevents-recovery-and-sweep
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (with-open [s (configured (cp/create! args settings))]
       (let [base (p/checkpoint-id s)
             b (add! s "b" base 1)
             d (add! s "d" base 2)
             key (first (filter #(and (vector? %) (= :vectors (first %)))
                                (g/reachable-keys {:store store} b)))]
         (p/release! s ["d"])
         (is (some? key))
         (k/dissoc store key opts)
         (is (= ::p/version-gone (reason #(p/as-of s b))))
         (is (= ::p/version-gone (reason #(p/retain! s "rescue" b))))
         (is (= ::p/version-gone (reason #(p/includes-checkpoint? s b base))))
         (is (= ::p/version-gone (reason #(cp/collect! s))))
         (is (k/exists? store d opts))))
     (is (= ::p/version-gone (reason #(cp/reopen! args)))))))

(deftest only-the-linear-tip-reuses-its-mmap
  (trial
   :file
   (fn [{:keys [workspace] :as args}]
     (with-open [s (configured (cp/create! args settings))]
       (let [cold (atom [])
             open g/open-generation
             base (p/checkpoint-id s)]
         (with-redefs [g/open-generation (fn [s id] (swap! cold conj id) (open s id))]
           (let [tip (reduce (fn [parent i]
                               (let [next (add! s (str "step" i) parent i)]
                                 (when (pos? i)
                                   (p/release! s [(str "step" (dec i))]))
                                 next))
                             base (range 128))]
             (is (= [base] @cold))
             (is (= 2 (count (.list (io/file workspace)))))
             (let [last-warm (add! s "limit" tip 128)
                   _ (is (nil? @(:tip s)))
                   _ (is (= #{"lease"} (set (.list (io/file workspace)))))
                   resumed (add! s "resumed" last-warm 129)
                   peer (add! s "peer" base 900)]
               (is (= [base last-warm base] @cold))
               (is (= 130 (p/with-checkpoint s resumed px/count-vectors)))
               (is (= 2 (count (.list (io/file workspace)))))
               (is (= 128 (p/with-checkpoint s tip px/count-vectors)))
               (is (nil? (p/with-checkpoint s peer #(read-vector % 127))))
               (is (= [900.0 -900.0] (p/with-checkpoint s peer #(read-vector % 900)))))
             (p/release! s ["peer" "step127" "limit" "resumed"])
             (is (= #{"lease"} (set (.list (io/file workspace))))))))))))

(deftest interrupted-seed-stays-fenced
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (is (= ::cancelled
            (reason #(cp/create! args settings
                                 (fn [w]
                                   (g/put! w :x (float-array [1 2]))
                                   (throw (ex-info "cancelled" {:type ::cancelled})))))))
     (is (= :store-owned-by-another-database (reason #(storage/ensure-native-store! store "gc!"))))
     (is (= ::cp/invalid-directory (reason #(cp/reopen! args)))))))

(deftest ordinary-data-is-never-enrolled
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (k/assoc store :branches #{:main} opts)
     (let [head {:branch-vector-count 3 :commit-id (random-uuid)}]
       (k/assoc store :main head opts)
       (is (= ::cp/nonempty (reason #(cp/create! args settings))))
       (is (= ::cp/registry (reason #(cp/reopen! args))))
       (is (= #{:main} (k/get store :branches nil opts)))
       (is (= head (k/get store :main nil opts)))
       (is (not (k/exists? store ::cp/directory opts)))))))

(deftest broken-history-prevents-inclusion
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (with-open [s (configured (cp/create! args settings))]
       (let [base (p/checkpoint-id s)
             b (add! s "b" base 1)
             c (add! s "c" b 2)]
         (p/release! s ["b"])
         (k/dissoc store b opts)
         (is (= ::p/version-gone (reason #(p/includes-checkpoint? s c base))))
         (is (= ::p/version-gone (reason #(p/retain! s "rescue" b))))
         (is (= ::p/version-gone (reason #(add! s "bad" c 3))))
         (is (nil? @(:tip s)))
         (is (= ::p/version-gone (reason #(cp/collect! s))))
         (is (= #{"c"} (p/root-names s)))))
     (is (= ::p/version-gone (reason #(cp/reopen! args)))))))

(deftest staging-and-mmap-directories-must-be-separate
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (let [nested (str (get-in store [:backing :base]) "/mmap")]
       (is (= ::cp/invalid-layout (reason #(cp/create! (assoc args :workspace nested) settings))))
       (is (not (.exists (io/file nested))))
       (is (empty? (k/keys store opts)))))))

(deftest unsafe-files-fail-before-enrollment
  (trial
   :file
   (fn [{:keys [store] :as args}]
     (let [unsafe (assoc-in args [:store :config :sync-blob?] false)]
       (is (= ::cp/unsafe-storage (reason #(cp/create! unsafe settings))))
       (is (empty? (k/keys store opts)))))))

(deftest failed-setup-drains-submitted-edge-writes
  (trial
   :file
   (fn [args]
     (with-open [s (configured (cp/create! args settings))]
       (let [put k/assoc
             flush-edges edges/flush-dirty-chunks-async!
             pending (a/promise-chan)
             accepted (promise)
             raised (promise)
             seed (p/checkpoint-id s)]
         (with-redefs [k/assoc (fn [store key & more]
                                 (if (and (vector? key) (= :edges (first key)))
                                   (do (deliver accepted true) pending)
                                   (apply put store key more)))
                       edges/flush-dirty-chunks-async!
                       (fn [& args]
                         (apply flush-edges args)
                         (deliver raised true)
                         (throw (ex-info "after dispatch" {:type ::injected})))]
           (let [attempt (future
                           (reason #(p/write-at! s "fail" seed
                                                 (fn [w]
                                                   (g/put! w :a (float-array [1 2]))
                                                   (g/put! w :b (float-array [3 4]))
                                                   :ok))))]
             (try
               (is (= true (deref raised 10000 :timeout)))
               (is (= true (deref accepted 1000 :timeout)))
               (is (= :waiting (deref attempt 200 :waiting)))
               (is (= ::cp/busy (reason #(cp/collect! s))))
               (finally (a/put! pending [nil :ok])))
             (is (= ::injected (deref attempt 10000 :timeout)))))
         (p/release! s ["fail"])
         (cp/collect! s)
         (is (empty? (p/root-names s))))))))
