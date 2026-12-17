(ns avidrucker.test-db
  "Databases for the tests. Postgres is found through DATABASE_URL (a JDBC URL). Without a server its tests are skipped,
   unless REQUIRE_POSTGRES is set, as in CI."
  (:require
    [clojure.java.io :as io]
    [clojure.string :as str]
    [clojure.test :refer [testing]]
    [next.jdbc :as jdbc]
    [taoensso.timbre :as log])
  (:import
    (java.nio.file Files)
    (java.nio.file.attribute FileAttribute)))

(log/set-min-level! :fatal)

(def ^:private url
  (or (System/getenv "DATABASE_URL") "jdbc:postgresql://localhost:5432/statecharts_dev?user=postgres&password=postgres"))

(def ^:private postgres?
  (delay (try
           (with-open [_ (jdbc/get-connection url)] true)
           (catch Exception e
             (if (System/getenv "REQUIRE_POSTGRES") (throw e) (println "Skipping Postgres:" (ex-message e)))
             false))))

(defn with-sqlite
  "Calls `(f datasource)` with a new, empty database file."
  [f]
  (let [dir (.toFile (Files/createTempDirectory "statecharts-sql" (make-array FileAttribute 0)))]
    (try
      (f (jdbc/get-datasource (str "jdbc:sqlite:" (io/file dir "db"))))
      (finally
        (run! #(.delete ^java.io.File %) (reverse (file-seq dir)))))))

(defn with-postgres
  "Calls `(f datasource)` with a new, empty schema. Does nothing without a server."
  [f]
  (when @postgres?
    (let [schema (str "t_" (str/replace (str (random-uuid)) "-" ""))]
      (with-open [admin (jdbc/get-connection url)]
        (jdbc/execute! admin [(str "CREATE SCHEMA " schema)])
        (try
          ;; A test that waits for a lock should fail, not hang.
          (f (jdbc/get-datasource (str url "&currentSchema=" schema "&options=-c%20lock_timeout=5000")))
          (finally
            (jdbc/execute! admin [(str "DROP SCHEMA " schema " CASCADE")])))))))

(defmacro on-each-db
  "Runs `body` with `ds` bound to an empty database of each kind."
  [[ds] & body]
  `(doseq [[name# with-db#] [["SQLite" with-sqlite] ["Postgres" with-postgres]]]
     (testing name#
       (with-db# (fn [~ds] ~@body)))))
