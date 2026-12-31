(ns proximum.writes
  "Asynchronous chunk writes whose failures reach the caller.

   Konserve delivers a failed asynchronous write as a Throwable on its channel.
   Taking from that channel without looking at the value loses the failure, and
   a commit would then name chunks that do not exist.

   Every operation of Proximum that returns a channel delivers either its
   result or a Throwable. Only `generations/discard!` ignores failures: they
   concern the abandoned work."
  (:require [clojure.core.async :as a]
            [konserve.core :as k]))

(def ^:dynamic *submitted*
  "Optional private-operation journal for draining accepted writes on
   synchronous setup failure, even before a flush can return its handles."
  nil)

(defn start!
  "Write an immutable chunk asynchronously and return the pending write, a map
   of `info` and `:result`. The result is a promise channel, so that several
   waiters see the same outcome: `:ok` or a Throwable."
  [store store-key data info]
  (let [result (a/promise-chan)]
    (try
      (a/take! (k/assoc store store-key data {:immutable? true} {:sync? false})
               (fn [value]
                 (a/put! result
                         (cond
                           (instance? Throwable value) value
                           ;; Konserve returns [old new]. An empty channel means
                           ;; that the write died, for example of an Error.
                           (nil? value) (ex-info "Chunk write ended without a result"
                                                 {:store-key store-key})
                           :else :ok))))
      (catch Throwable failure
        (a/put! result failure)))
    (let [write (assoc info :store-key store-key :result result)]
      (when *submitted* (swap! *submitted* conj write))
      write)))

(defn failure
  "The Throwable of a finished, failed write; nil while it runs or when it
   succeeded."
  [write]
  (let [outcome (a/poll! (:result write))]
    (when (instance? Throwable outcome) outcome)))

(defn await-all
  "A channel that delivers `:ok` once every write has succeeded, or an ex-info
   once all have finished and some have failed."
  [writes]
  (a/go-loop [remaining (seq writes)
              failed []]
    (if remaining
      (let [write (first remaining)
            outcome (a/<! (:result write))]
        (recur (next remaining)
               (cond-> failed
                 (instance? Throwable outcome) (conj [(:store-key write) outcome]))))
      (if (seq failed)
        (ex-info "Index chunks could not be written to the store"
                 {:reason :chunk-write-failed
                  :failed-writes (count failed)
                  :store-keys (mapv first (take 10 failed))}
                 (second (first failed)))
        :ok))))
