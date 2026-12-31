(ns proximum.world-recovery
  "Disposable writer and recovery processes, invoked by recovery.sh."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [konserve.core :as k]
            [org.replikativ.spindel.core :as sp :refer [task]]
            [org.replikativ.spindel.stores :as stores]
            [org.replikativ.spindel.stores.store :as store]
            [org.replikativ.spindel.stores.yggdrasil :as y]
            [proximum.core :as px]
            [proximum.generations :as g]
            [proximum.yggdrasil.checkpoints :as cp]
            [yggdrasil.protocols :as p]))

(defn- check [value]
  (when-not value (throw (ex-info "Recovery check failed" {}))))

(defn- close! [world]
  (check (= :deleted (:status (stores/await-closed (stores/close! world) 30000)))))

(defn- vectors [index]
  (into {} (for [id [:a :b :c :d]
                 :let [v (px/get-vector index id)] :when v]
             [id (vec v)])))

(defn- put! [w id a b]
  (g/put! w id (float-array [a b]))
  :ok)

(defn- write! [world edit]
  (check (= :ok (sp/value (sp/with-world world (task (stores/write :vectors edit)))
                          30000 ::timeout))))

(defn- cut [provider world]
  {:vectors {:identity (store/-identity provider) :version (:vectors (stores/versions world))}})

(defn- journal! [dir record]
  (spit (io/file dir "review.edn") (pr-str record)))

(defn- halt! [] (.halt (Runtime/getRuntime) 17))

(defn- author! [dir owner phase]
  (let [provider (y/world-store owner {:exclusive? true})
        root (sp/world)
        seed (stores/register! root :vectors provider)
        parent (stores/fork! root)
        _ (write! parent #(put! % :b 0 2))
        child (stores/fork! parent)
        basis (cut provider parent)
        expected (:vectors (stores/versions parent))
        journal {:seed seed :session stores/session :review-basis basis}
        install @#'cp/install!]
    (journal! dir journal)
    ;; The final directory CAS replaces the reservation at the parent.
    (with-redefs-fn
      {#'cp/install!
       (fn [s rev roots]
         (let [id (first (remove #{seed expected} (vals roots)))]
           (when id
             (journal! dir (assoc journal :candidate id))
             (when (= phase "sealed") (halt!)))
           (let [r (install s rev roots)]
             (when (and id (= phase "installed")) (halt!))
             r)))}
      #(write! child (fn [w] (put! w :c 3 3))))
    (check (= phase "retained"))
    (let [review @(stores/retain! (stores/changes child))]
      (check (= :retained (:status review)))
      (journal! dir (assoc journal :begin (cut provider child)))
      (close! child)
      (close! parent)
      (halt!))))

(defn- restore! [root provider configured {:keys [begin review-basis session]}]
  (let [child (stores/fork! root {:begin begin :review-basis review-basis})
        {:keys [status changes holder]} @(stores/retain! (stores/changes child))
        ab {:a [1.0 0.0] :b [0.0 2.0]}
        abc (assoc ab :c [3.0 3.0])]
    (check (= :retained status))
    (close! child)
    (stores/remove-session! provider session)
    (cp/collect! configured)
    (check (= ab (stores/view-change changes :vectors :before vectors)))
    (check (= abc (stores/view-change changes :vectors :after vectors)))
    (let [target (stores/fork! root {:begin review-basis})]
      (write! target #(put! % :d -4 -4))
      (let [prepared @(stores/prepare!
                       changes target
                       (fn [{:keys [writer target]}]
                         (check (= (assoc ab :d [-4.0 -4.0]) (vectors target)))
                         (put! writer :c 3 3)))]
        (check (= :retained (:status prepared)))
        (check (= :landed (:status @(stores/land-in-fork! target (:changes prepared)))))
        (close! (:holder prepared))
        (check (= (assoc abc :d [-4.0 -4.0]) (stores/view-in target :vectors vectors))))
      (close! target))
    (close! holder)))

(defn- recover! [dir owner phase]
  (let [{:keys [candidate session seed] :as journal} (edn/read-string (slurp (io/file dir "review.edn")))
        provider (y/world-store owner {:exclusive? true})
        root (sp/world)
        configured (p/with-checkpoints owner {:exclusive? true})]
    (check (= #{"lease"} (set (.list (io/file dir "mmap")))))
    (check (= seed (stores/register! root :vectors provider)))
    (check (seq (get (stores/leftovers provider) session)))
    (case phase
      "retained" (restore! root provider configured journal)
      ("installed" "sealed")
      (do
        (check (uuid? candidate))
        (check (k/exists? (:store owner) candidate {:sync? true}))
        (Thread/sleep 5)
        (cp/collect! configured)
        (if (= phase "installed")
          (check (= [3.0 3.0] (:c (p/with-checkpoint configured candidate vectors))))
          (check (not (k/exists? (:store owner) candidate {:sync? true}))))
        (stores/remove-session! provider session)))
    (check (= {:a [1.0 0.0]} (stores/view-in root :vectors vectors)))
    (close! root)
    (cp/collect! configured)
    (check (empty? (p/root-names configured)))
    (check (= #{"lease"} (set (.list (io/file dir "mmap")))))
    (prn {:phase phase :status :recovered})))

(defn -main [mode phase dir]
  (let [file (io/file dir "host.edn")
        create? (= "author" mode)
        _ (when create?
            (spit file (pr-str {:id (random-uuid) :epoch (random-uuid)})))
        {:keys [id epoch]} (edn/read-string (slurp file))
        config {:backend :file :id id :path (str dir "/store")}
        store ((if create? k/create-store k/connect-store) config {:sync? true})
        opts {:store store :epoch epoch :workspace (str dir "/mmap")}]
    (try
      (with-open [owner (if create?
                          (cp/create! opts {:dim 2 :capacity 256 :type :hnsw} #(put! % :a 1 0))
                          (cp/reopen! opts))]
        ((if create? author! recover!) dir owner phase))
      (finally
        (k/release-store config store {:sync? true})
        (shutdown-agents)))))
