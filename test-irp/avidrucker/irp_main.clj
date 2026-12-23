(ns avidrucker.irp-main
  "Runs the W3C charts of the statecharts repository with their sessions and events in a database. After every step the
   session is written and read back."
  (:require
    [avidrucker.statecharts-sql :as sql]
    [avidrucker.test-db :refer [with-postgres with-sqlite]]
    [clojure.java.io :as io]
    [clojure.string :as str]
    [clojure.test :as t]
    [com.fulcrologic.statecharts :as sc]
    [com.fulcrologic.statecharts.irp.runner :as runner]
    [com.fulcrologic.statecharts.simple :as simple]
    [com.fulcrologic.statecharts.util :as util]
    [next.jdbc :as jdbc]))

(def ^:private in-memory-env simple/simple-env)
(def ^:private mpq-next-due-ms runner/next-due-ms)

(defn- test-namespaces []
  (->> (file-seq (io/file "statecharts/src/test/com/fulcrologic/statecharts/irp"))
    (map #(.getName ^java.io.File %))
    (filter #(re-matches #"test_\w+\.cljc" %))
    (map #(symbol (str "com.fulcrologic.statecharts.irp." (-> % (str/replace ".cljc" "") (str/replace "_" "-")))))
    (sort)))

(defn- run-on [db with-db namespaces]
  (with-db
    (fn [ds]
      ;; The store reads the runner's clock, and the runner asks the database when the next event is due, so it can
      ;; skip ahead to delayed events instead of waiting for them in real time.
      (let [store (sql/new-store {:datasource ds :now-ms #(util/now-ms)})]
        (alter-var-root #'simple/simple-env
          (constantly (fn sql-env
                        ([] (sql-env {}))
                        ([extra] (in-memory-env (merge {::sc/working-memory-store store ::sc/event-queue store} extra))))))
        ;; Only the sync processor's env has the store; the async flavors keep the library's own queue.
        (alter-var-root #'runner/next-due-ms
          (constantly (fn [queue]
                        (if (identical? queue store)
                          (:due (jdbc/execute-one! ds ["SELECT MIN(due) AS due FROM statechart_events"]))
                          (mpq-next-due-ms queue)))))
        (try
          (let [result   (apply t/run-tests namespaces)
                sessions (:n (jdbc/execute-one! ds ["SELECT COUNT(*) AS n FROM statechart_sessions"]))]
            (println db "-" (count namespaces) "charts," sessions "sessions in the database," (dissoc result :type))
            ;; Without the second part, a swap that stopped working would go unnoticed.
            (and (t/successful? result) (< 90 sessions)))
          (finally
            (alter-var-root #'simple/simple-env (constantly in-memory-env))
            (alter-var-root #'runner/next-due-ms (constantly mpq-next-due-ms))))))))

(defn -main [& _]
  (let [namespaces (test-namespaces)]
    (apply require namespaces)
    (let [ok? (every? true? [(run-on "SQLite" with-sqlite namespaces) (run-on "Postgres" with-postgres namespaces)])]
      (shutdown-agents)
      (System/exit (if ok? 0 1)))))
