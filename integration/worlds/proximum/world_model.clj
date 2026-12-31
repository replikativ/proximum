(ns proximum.world-model
  "Executable specification. Store full snapshots and recompute the live
   closure after each transition, independently of the incremental index.")

(defn initial [seed]
  {:parents {seed nil} :values {seed {}} :roots {:seed seed}})

(defn live [{:keys [roots parents]}]
  (into #{} (mapcat #(take-while some? (iterate parents %))) (vals roots)))

(defn step [state [op slot id new-id entry]]
  (let [roots (:roots state)]
    (case op
      :release (update state :roots dissoc slot)
      (:retain :edit)
      (cond
        (contains? roots slot) :collision
        (not (contains? (live state) id)) :gone
        (= op :retain) (assoc-in state [:roots slot] id)
        :else (-> state
                  (assoc-in [:roots slot] new-id)
                  (assoc-in [:parents new-id] id)
                  (assoc-in [:values new-id] (conj (get-in state [:values id]) entry)))))))

(defn incoming [{:keys [roots parents] :as state}]
  (frequencies (concat (vals roots) (keep parents (live state)))))

(defn after-crash
  "A failed attempt can leave its reservation or its installed value."
  [state slot base candidate]
  (let [reserve (step state [:retain slot base])]
    (if (map? reserve)
      #{(:roots reserve) (assoc (:roots reserve) slot candidate)}
      #{(:roots state)})))
