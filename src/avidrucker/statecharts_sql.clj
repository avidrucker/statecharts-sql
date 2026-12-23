(ns avidrucker.statecharts-sql
  "Keeps the sessions and events of `com.fulcrologic/statecharts` in SQLite or Postgres.

   ```
   (def store (sql/new-store {:datasource (next.jdbc/get-datasource \"jdbc:sqlite:orders.db\")}))
   (def env   (sql/new-env store))
   (sql/register! env ::order order-chart)
   (sql/start! env ::order {:session-id \"order-1\"})
   (sql/send! env \"order-1\" :paid)
   (sql/tick! env) ; delivers what is due. Call it again and again, in as many processes as you like.
   ```

   One delivery is one transaction. It takes the event out, and saves the new working memory and whatever the chart
   sent. So a crash loses nothing, and repeats nothing that is in the database. Work outside the database, such as an
   HTTP request in a script, may be repeated.

   A session's events are delivered one at a time, in the order in which they are due, also with many workers. An event
   whose delivery fails is tried again after a growing delay, while the later events of its session wait. After
   `:max-attempts` failures it moves to `dead-letters` and the session goes on.

   Only the synchronous processor works: a transaction belongs to one thread."
  (:require
    [clojure.edn :as edn]
    [clojure.string :as str]
    [clojure.walk :as walk]
    [com.fulcrologic.statecharts :as sc]
    [com.fulcrologic.statecharts.event-queue.event-processing :as ep]
    [com.fulcrologic.statecharts.event-queue.manually-polled-queue :as mpq]
    [com.fulcrologic.statecharts.events :as evts]
    [com.fulcrologic.statecharts.protocols :as sp]
    [com.fulcrologic.statecharts.simple :as simple]
    [com.fulcrologic.statecharts.util :refer [new-uuid]]
    [next.jdbc :as jdbc]
    [next.jdbc.result-set :as rs]
    [taoensso.timbre :as log])
  (:import
    (clojure.lang IDeref IPending)
    (java.sql Connection SQLException)
    (java.util.concurrent CompletionStage)))

;; -----------------------------------------------------------------------------
;; Values as text
;; -----------------------------------------------------------------------------

(defn- comparable
  "Returns `x` with the numbers changed that are not equal to themselves after reading: floats and NaN."
  [x]
  (walk/postwalk (fn [v]
                   (cond
                     (instance? Float v) (Double/parseDouble (str v))
                     (and (double? v) (Double/isNaN v)) ::nan
                     :else v))
    x))

(defn read-edn [s] (edn/read-string s))

(def ^:private lone-char #"\x00|[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]")

(defn- write-exactly
  "Returns `x` as EDN. Throws if reading it would not give `x` again."
  [x]
  (let [s (binding [*print-length*         nil
                    *print-level*          nil
                    *print-meta*           false
                    *print-dup*            false
                    *print-readably*       true
                    *print-namespace-maps* false]
            ;; The databases can't store these characters, but EDN can escape them: NUL, and half of a UTF-16
            ;; pair without the other half, which the drivers would turn into "?".
            (str/replace (pr-str x) lone-char #(format "\\u%04x" (int (.charAt ^String % 0)))))
        y (try
            (read-edn s)
            (catch Exception e
              (throw (ex-info (str "This value can't be stored as EDN: " (ex-message e)) {:value x} e))))]
    (when-not (or (= x y) (= (comparable x) (comparable y)))
      (throw (ex-info "This value changes when it is stored as EDN" {:value x :read y})))
    s))

(defn- storable? [x] (try (write-exactly x) true (catch Exception _ false)))

(defn- describe-errors
  "Replaces each exception in `x` by `{:class :message :data}`. The data is left out if it can't be stored."
  [x]
  (walk/prewalk (fn [v]
                  (if (instance? Throwable v)
                    (let [data (ex-data v)]
                      (cond-> {:class (.getName (class v)) :message (ex-message v)}
                        (and data (storable? data)) (assoc :data data)))
                    v))
    x))

(declare write-edn)

(defn- canonical
  "Returns `id` written the same way as every id equal to it: whole numbers as longs where they fit, and the entries of
   maps and sets in the order of their text."
  [id]
  (let [by-text (fn [a b] (compare (pr-str a) (pr-str b)))]
    (walk/postwalk
      (fn [v]
        (cond
          (or (instance? clojure.lang.BigInt v) (instance? java.math.BigInteger v)
            (instance? Integer v) (instance? Short v) (instance? Byte v))
          (let [b (bigint v)] (if (<= Long/MIN_VALUE b Long/MAX_VALUE) (long b) b))
          (and (map? v) (not (record? v))) (into (sorted-map-by by-text) v)
          (set? v) (into (sorted-set-by by-text) v)
          :else v))
      id)))

(defn- id-edn
  "Returns a session id or send id as the text the tables keep. Equal ids give equal text, e.g. 1 and 1N."
  [id]
  (write-edn (canonical id)))

(defn write-edn
  "Returns `x` as EDN. Throws if reading it would not give `x` again, e.g. because it contains a function. It is better to
   fail here than to lose the session later.

   The one exception are exceptions: the data of an `:error.execution` event contains them, and a chart may keep it. They
   are stored as a map of `:class`, `:message` and, if possible, `:data`."
  [x]
  (try
    (write-exactly x)
    (catch Exception e
      (let [described (describe-errors x)]
        (if (= described x) (throw e) (write-exactly described))))))

;; -----------------------------------------------------------------------------
;; Connections and transactions
;; -----------------------------------------------------------------------------

(def ^:private ^:dynamic *tx*
  "The transaction of the current delivery: `{:store-id :thread :conn :error :interrupted}`."
  nil)

(defn- current-tx
  "Returns the open transaction of `store`, if this thread has one. The thread matters, because `future` passes dynamic
   bindings on, and a connection can't be used by two threads."
  [{:keys [store-id]}]
  (when (and *tx* (= store-id (:store-id *tx*)) (identical? (Thread/currentThread) (:thread *tx*)))
    *tx*))

(defn- execute
  "Runs a statement. Remembers a database error in the transaction, because the statechart processor catches what
   happens in a `send`, and the delivery must not be committed without it."
  [{:keys [conn error]} sql-params]
  (try
    (jdbc/execute! conn sql-params {:builder-fn rs/as-unqualified-lower-maps})
    (catch SQLException e
      (when error (compare-and-set! error nil e))
      (throw e))))

(defn- one [tx sql-params] (first (execute tx sql-params)))

(defn- changed
  "Runs a statement and returns the number of rows that it changed."
  [tx sql-params]
  (:next.jdbc/update-count (one tx sql-params) 0))

(defn- postgres? [store] (= :postgres (:dialect store)))

(defn- open ^Connection [{:keys [datasource] :as store}]
  (let [conn (jdbc/get-connection datasource)]
    (try
      (.setAutoCommit conn true)
      (when-not (postgres? store)
        (jdbc/execute-one! conn ["PRAGMA busy_timeout = 10000"]))
      conn
      (catch Throwable t
        (.close conn)
        (throw t)))))

(defn- begin! [store ^Connection conn]
  (if (postgres? store)
    (doto conn
      ;; Each statement has to see what others committed before it.
      (.setTransactionIsolation Connection/TRANSACTION_READ_COMMITTED)
      (.setAutoCommit false))
    ;; Takes the write lock at once. Waiting for it later could fail.
    (jdbc/execute-one! conn ["BEGIN IMMEDIATE"])))

(defn- commit! [store ^Connection conn]
  (if (postgres? store) (.commit conn) (jdbc/execute-one! conn ["COMMIT"])))

(defn- rollback! [store ^Connection conn]
  (try
    (if (postgres? store) (.rollback conn) (jdbc/execute-one! conn ["ROLLBACK"]))
    (catch SQLException e
      (log/debug e "Rollback failed. The database does it when the connection closes."))))

(defn- transact
  "Calls `(f tx)` in a transaction, or in the one that this thread already has."
  [store f]
  (if-let [tx (current-tx store)]
    (f tx)
    (with-open [conn (open store)]
      (let [tx {:store-id (:store-id store) :thread (Thread/currentThread) :conn conn :error (atom nil)
                :interrupted (atom nil)}]
        (begin! store conn)
        (try
          (let [result (binding [*tx* tx] (f tx))]
            (when-let [e @(:error tx)] (throw e))
            (commit! store conn)
            result)
          (catch Throwable t
            (rollback! store conn)
            (throw t)))))))

(defn- on-connection
  "Calls `(f tx)` for a single statement."
  [store f]
  (if-let [tx (current-tx store)]
    (f tx)
    (with-open [conn (open store)] (f {:conn conn}))))

;; -----------------------------------------------------------------------------
;; Tables
;; -----------------------------------------------------------------------------

(defn- table-statements [store]
  (let [serial (if (postgres? store) "BIGSERIAL PRIMARY KEY" "INTEGER PRIMARY KEY AUTOINCREMENT")]
    [;; All ids are EDN, so that a keyword, a UUID and a string stay what they are.
     "CREATE TABLE IF NOT EXISTS statechart_sessions (
        id       TEXT PRIMARY KEY,
        memory   TEXT NOT NULL,
        retry_at BIGINT NOT NULL DEFAULT 0)"
     (str "CREATE TABLE IF NOT EXISTS statechart_events (
        id       " serial ",
        target   TEXT NOT NULL,
        sender   TEXT NOT NULL,
        send_id  TEXT,
        due      BIGINT NOT NULL,
        event    TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0)")
     "CREATE INDEX IF NOT EXISTS statechart_events_due ON statechart_events (due, id)"
     "CREATE INDEX IF NOT EXISTS statechart_events_target ON statechart_events (target, due, id)"
     "CREATE INDEX IF NOT EXISTS statechart_events_sender ON statechart_events (sender)"
     (str "CREATE TABLE IF NOT EXISTS statechart_dead_letters (
        id       " serial ",
        target   TEXT NOT NULL,
        event    TEXT NOT NULL,
        attempts INTEGER NOT NULL,
        error    TEXT NOT NULL,
        at       BIGINT NOT NULL)")]))

(defn- use-wal!
  "Readers then don't block the writer. This doesn't always wait for a lock, so that workers that open a new file at the
   same moment would fail. Hence the loop."
  [store]
  (with-open [conn (open store)]
    (let [deadline (+ (System/nanoTime) 10000000000)]
      (while (not (try
                    (jdbc/execute-one! conn ["PRAGMA journal_mode = WAL"])
                    true
                    (catch SQLException e
                      (when (or (not= 5 (bit-and 0xff (.getErrorCode e))) (pos? (- (System/nanoTime) deadline)))
                        (throw e))
                      (Thread/sleep 5)
                      false)))))))

(defn create-tables!
  "Creates the tables that are missing. Safe to call from several processes at once."
  [store]
  (when-not (postgres? store) (use-wal! store))
  (transact store
    (fn [tx]
      (when (postgres? store)
        (execute tx ["SELECT 1 FROM (SELECT pg_advisory_xact_lock(hashtext('statechart_sessions'))) x"]))
      (doseq [statement (table-statements store)]
        (execute tx [statement])))))

;; -----------------------------------------------------------------------------
;; Delivery
;; -----------------------------------------------------------------------------

(defn- sql-state [^SQLException e] (or (.getSQLState e) ""))

(def ^:private trouble-classes
  "SQLSTATE classes that blame the database or the connection, not the event: connection exceptions, invalid
   transaction state, invalid catalog or schema, the schema or privileges (e.g. a missing column), insufficient
   resources, objects not ready, operator intervention, system and internal errors. Errors about the data, such as
   class 22 or 54, blame the event."
  #{"08" "25" "3D" "3F" "42" "53" "55" "57" "58" "XX"})

(def ^:private sqlite-trouble
  "SQLite result codes that blame the database, not the event: the generic error (e.g. no such column), busy, locked,
   out of memory, read only, I/O error, corrupt, full, can't open, not a database. A trigger's refusal is a constraint
   error (19), which blames the event. The SQLite driver gives no SQLSTATE."
  #{1 5 6 7 8 10 11 13 14 26})

(defn- interrupt? [t]
  (or (instance? InterruptedException t) (instance? java.io.InterruptedIOException t)
    (instance? java.nio.channels.ClosedByInterruptException t)))

(defn- failure-kind
  "What to do after a delivery threw `t`:

   * `:conflict` - another worker was in the way, so try again at once.
   * `:abort` - it is not the event's fault, e.g. the database is gone or the thread should stop. `tick!` throws.
   * `:failed` - count it as a failed attempt. Any other error, so that one event can't stop every session."
  [{:keys [^Connection conn] :as tx} t]
  (let [db-error (or (some-> (:error tx) deref) (when (instance? SQLException t) t))
        state    (some-> db-error sql-state)]
    (cond
      (or (interrupt? t) (instance? OutOfMemoryError t)) :abort
      (nil? db-error) :failed
      (str/starts-with? state "40") :conflict
      (or (nil? conn) (.isClosed conn)) :abort
      (contains? trouble-classes (subs state 0 (min 2 (count state)))) :abort
      (and (= "" state) (contains? sqlite-trouble (bit-and 0xff (.getErrorCode ^SQLException db-error)))) :abort
      :else :failed)))

(defn- record-failure!
  [{:keys [max-attempts backoff-ms now-ms]} tx session {:keys [id event attempts]} t]
  (let [now     (now-ms) ; not when the delivery began, which may be long ago
        attempt (inc attempts)
        dead?   (>= attempt max-attempts)
        error   (str/replace (str (.getName (class t)) ": " (ex-message t)) "\u0000" "")
        wait    (min 3600000 (* backoff-ms (bit-shift-left 1 (min 20 (dec attempt)))))]
    (log/warn t "Delivery to session" session "failed, attempt" attempt "of" max-attempts
      (if dead? "- giving up" (str "- next in " wait " ms")))
    (if dead?
      (do
        (execute tx ["INSERT INTO statechart_dead_letters (target, event, attempts, error, at) VALUES (?, ?, ?, ?, ?)"
                     session event attempt error now])
        (execute tx ["DELETE FROM statechart_events WHERE id = ?" id]))
      (execute tx ["UPDATE statechart_events SET attempts = ? WHERE id = ?" attempt id]))
    (execute tx ["UPDATE statechart_sessions SET retry_at = ? WHERE id = ?" (if dead? 0 (+ now (max 1 wait))) session])))

(defn- lock-next-session!
  "Locks the session of the first event that may be delivered, and returns its id. Other workers pass it over. This only
   finds the session: another worker may have finished with that event a moment ago, which a statement that started
   before can't see."
  [store tx now only]
  (:id (one tx (cond-> [(str "SELECT s.id FROM statechart_events e JOIN statechart_sessions s ON s.id = e.target "
                          "WHERE e.due <= ? AND s.retry_at <= ? "
                          (when only "AND s.id = ? ")
                          "ORDER BY e.due, e.id LIMIT 1"
                          (when (postgres? store) " FOR NO KEY UPDATE OF s SKIP LOCKED"))
                        now now]
                 only (conj only)))))

(defn- next-event
  [tx now session]
  (one tx [(str "SELECT e.id, e.event, e.attempts FROM statechart_events e "
             "JOIN statechart_sessions s ON s.id = e.target "
             "WHERE s.id = ? AND e.due <= ? AND s.retry_at <= ? ORDER BY e.due, e.id LIMIT 1")
           session now now]))

(defn- promise? [x] (or (instance? CompletionStage x) (and (instance? IPending x) (instance? IDeref x))))

(defn- deliver-next!
  "Delivers one event. Returns `:delivered`, `:failed`, `:conflict`, or nil if nothing is due."
  [{:keys [now-ms thaw] :as store} env handler only]
  (transact store
    (fn [tx]
      (let [now (now-ms)]
        (when-let [session (lock-next-session! store tx now only)]
          ;; From here on nobody else changes the session, so this sees its present state.
          (if-let [{:keys [id event] :as row} (next-event tx now session)]
            (do
              (execute tx ["SAVEPOINT delivery"])
              (try
                (if (zero? (changed tx ["DELETE FROM statechart_events WHERE id = ?" id]))
                  ;; Cancelled, or delivered by another worker, since this statement began.
                  :conflict
                  (do
                    (when (promise? (handler env (thaw event)))
                      (throw (ex-info "SQL storage needs a synchronous processor, but the handler returned a promise" {})))
                    ;; The processor turns an interrupt in a script into :error.execution; it must undo the delivery.
                    (when-let [t @(:interrupted tx)] (throw t))
                    (when-let [e @(:error tx)] (throw e))
                    (execute tx ["UPDATE statechart_sessions SET retry_at = 0 WHERE id = ? AND retry_at <> 0" session])
                    :delivered))
                (catch Throwable t
                  (let [kind (failure-kind tx t)]
                    (when (= :abort kind) (throw t))
                    (execute {:conn (:conn tx)} ["ROLLBACK TO SAVEPOINT delivery"])
                    (reset! (:error tx) nil)
                    (when (= :failed kind) (record-failure! store tx session row t))
                    kind))))
            :conflict))))))

(defn- forget-retries!
  "Ends the wait of sessions whose failed event is gone, e.g. cancelled. Otherwise their later events would wait for a
   retry that never comes."
  [tx]
  (execute tx [(str "UPDATE statechart_sessions SET retry_at = 0 WHERE retry_at <> 0 AND NOT EXISTS "
                 "(SELECT 1 FROM statechart_events e WHERE e.target = statechart_sessions.id AND e.attempts > 0)")]))

(def ^:private orphan-ms
  "How long an event waits for a session that doesn't exist. `simple/start!` sends a new session's events before it saves
   the session, so it must not be dropped at once."
  60000)

(defn- delete-orphans! [{:keys [now-ms] :as store}]
  (let [condition (str "FROM statechart_events WHERE due <= ? AND NOT EXISTS "
                    "(SELECT 1 FROM statechart_sessions s WHERE s.id = statechart_events.target)")
        before    (- (now-ms) orphan-ms)]
    (on-connection store
      (fn [tx]
        ;; Look first, because a deletion takes SQLite's write lock also when there is nothing to delete.
        (when (one tx [(str "SELECT id " condition " LIMIT 1") before])
          (execute tx [(str "DELETE " condition) before]))))))

(defn next-due
  "Returns when the next event can be delivered, in ms since the epoch, or nil. Another process may send an earlier one."
  [store]
  (on-connection store
    #(:due (one % [(str "SELECT MIN(" (if (postgres? store) "GREATEST" "MAX") "(e.due, s.retry_at)) AS due "
                     "FROM statechart_events e JOIN statechart_sessions s ON s.id = e.target")]))))

(defn- anything-due?
  "False if there is nothing to deliver. Always true for Postgres, where looking is as expensive as trying. With SQLite,
   trying takes the write lock, and idle workers would hold up the others."
  [{:keys [now-ms] :as store}]
  (or (postgres? store)
    (let [due (next-due store)]
      (and (some? due) (<= due (now-ms))))))

;; -----------------------------------------------------------------------------
;; The store
;; -----------------------------------------------------------------------------

(defrecord SqlStore [datasource dialect store-id now-ms freeze thaw max-attempts backoff-ms]
  sp/WorkingMemoryStore
  (get-working-memory [this _ session-id]
    (on-connection this
      (fn [tx]
        (some-> (one tx [(str "SELECT memory FROM statechart_sessions WHERE id = ?"
                           ;; Wait for a worker that is busy with it. Then nobody changes it until the commit.
                           (when (and (postgres? this) (current-tx this)) " FOR NO KEY UPDATE"))
                         (id-edn session-id)])
          :memory
          thaw))))
  (save-working-memory! [this _ session-id wmem]
    (let [memory (freeze wmem)]
      (on-connection this
        #(execute % [(str "INSERT INTO statechart_sessions (id, memory) VALUES (?, ?) "
                       "ON CONFLICT (id) DO UPDATE SET memory = excluded.memory")
                     (id-edn session-id) memory])))
    true)
  (delete-working-memory! [this _ session-id]
    (let [id (id-edn session-id)]
      (transact this
        (fn [tx]
          (execute tx ["DELETE FROM statechart_sessions WHERE id = ?" id])
          ;; An invocation may use this id again, and must not get what was meant for this one.
          (execute tx ["DELETE FROM statechart_events WHERE target = ?" id]))))
    true)

  sp/EventQueue
  (send! [this _ {:keys [event data type target source-session-id send-id invoke-id delay origin origintype]}]
    (if (and (mpq/supported-type? type) (or (some? target) (some? source-session-id)))
      (let [target (if (some? target) target source-session-id)
            sender (if (some? source-session-id) source-session-id target)
            origin (if (some? origin) origin source-session-id)
            ;; The same event that the library's own queue makes.
            event  (evts/new-event
                     (cond-> {:name       event
                              :type       (or type ::sc/chart)
                              :target     target
                              :data       (if (nil? data) {} data)
                              :origintype (or origintype type ::sc/chart)}
                       (some? source-session-id) (assoc ::sc/source-session-id source-session-id)
                       (some? origin) (assoc :origin origin)
                       (some? send-id) (assoc :sendid send-id ::sc/send-id send-id)
                       (some? invoke-id) (assoc :invokeid invoke-id)))
            row    [(id-edn target) (id-edn sender) (when (some? send-id) (id-edn send-id))
                    (+ (now-ms) 0) #_"TEMPORARY prove arm: delay ignored" (freeze event)]]
        (on-connection this
          #(execute % (into ["INSERT INTO statechart_events (target, sender, send_id, due, event) VALUES (?, ?, ?, ?, ?)"]
                        row)))
        true)
      false))
  (cancel! [this _ session-id send-id]
    (when (some? send-id)
      (transact this
        (fn [tx]
          (when (pos? (changed tx ["DELETE FROM statechart_events WHERE sender = ? AND send_id = ?"
                                   (id-edn session-id) (id-edn send-id)]))
            (forget-retries! tx)))))
    true)
  (receive-events! [this env handler] (sp/receive-events! this env handler {}))
  (receive-events! [this env handler {:keys [session-id]}]
    (delete-orphans! this)
    (let [only (when (some? session-id) (id-edn session-id))]
      (loop [delivered 0]
        (case (when (anything-due? this) (deliver-next! this env handler only))
          :delivered (recur (inc delivered))
          (:failed :conflict) (recur delivered)
          delivered))))

  sp/DelayedEventDiscard
  (discard-delayed-events! [this _ session-id]
    ;; Only events not due yet. A failed event was due, so no retry wait can end here.
    (on-connection this
      #(execute % ["DELETE FROM statechart_events WHERE sender = ? AND due > ?" (id-edn session-id) (now-ms)]))
    true))

(defn- dialect [datasource]
  (with-open [conn (jdbc/get-connection datasource)]
    (let [product (.getDatabaseProductName (.getMetaData ^Connection conn))]
      (case product
        "PostgreSQL" :postgres
        "SQLite" :sqlite
        (throw (ex-info (str "Unsupported database: " product) {:product product}))))))

(defn new-store
  "Creates a working memory store that is also an event queue. Creates its tables if they are missing.

   * `:datasource` - REQUIRED. A `javax.sql.DataSource` for Postgres or a SQLite file. For Postgres use a connection
     pool. An in-memory SQLite database doesn't work, because each connection would get its own.
   * `:max-attempts` - How often to try an event before it goes to the `dead-letters`. Defaults to 5.
   * `:backoff-ms` - The delay after the first failure. It doubles each time, up to an hour. Defaults to 1000.
   * `:freeze`, `:thaw` - Functions from working memory or an event to a string, and back. Default to EDN. `:freeze` must
     throw if a value can't be stored.
   * `:now-ms` - A function that returns the time. All workers need the same time. Defaults to the system clock."
  [{:keys [datasource max-attempts backoff-ms freeze thaw now-ms]
    :or   {max-attempts 5 backoff-ms 1000 freeze write-edn thaw read-edn now-ms #(System/currentTimeMillis)}}]
  (doto (map->SqlStore {:datasource   datasource
                        :dialect      (dialect datasource)
                        :store-id     (new-uuid)
                        :max-attempts max-attempts
                        :backoff-ms   backoff-ms
                        :freeze       freeze
                        :thaw         thaw
                        :now-ms       now-ms})
    (create-tables!)))

;; -----------------------------------------------------------------------------
;; Using it
;; -----------------------------------------------------------------------------

(defn- noticing-interrupts
  "Wraps an execution model so that an interrupt in a script undoes the delivery, instead of becoming an
   :error.execution event that would be committed."
  [model]
  (reify sp/ExecutionModel
    (run-expression! [_ env expr]
      (try
        (sp/run-expression! model env expr)
        (catch Throwable t
          (when (and (interrupt? t) *tx* (identical? (Thread/currentThread) (:thread *tx*)))
            (some-> (:interrupted *tx*) (compare-and-set! nil t)))
          (throw t))))))

(defn new-env
  "Returns a `simple/simple-env` that keeps its sessions and events in `store`. `extra-env` is merged into it."
  ([store] (new-env store {}))
  ([store extra-env]
   (update (simple/simple-env (merge {::sc/working-memory-store store ::sc/event-queue store} extra-env))
     ::sc/execution-model noticing-interrupts)))

(defn unstable-elements
  "Returns the elements of `chart` that a stored session refers to by an id that was generated when the chart was built.
   Another process generates another id, and would e.g. never stop a child chart that this one started."
  [chart]
  (filterv (fn [{:keys [node-type id explicit-id? idlocation]}]
             (case node-type
               :invoke (not (or explicit-id? idlocation))
               (:state :parallel :final :history)
               (boolean (and (keyword? id) (nil? (namespace id))
                          (re-matches (re-pattern (str (name node-type) "\\d{3,}")) (name id))))
               false))
    (vals (::sc/elements-by-id chart))))

(defn register!
  "Like `simple/register!`, but throws if the chart has an element without an id that stored sessions need.

   An id like `:state100` looks generated, and a chart can't tell whether it was. If you wrote it yourself, list it in
   `:explicit-ids`."
  ([env chart-key chart] (register! env chart-key chart {}))
  ([env chart-key chart {:keys [explicit-ids]}]
   (when-let [elements (seq (remove #(contains? (set explicit-ids) (:id %)) (unstable-elements chart)))]
     (throw (ex-info (str "Stored sessions need an :id on every state and history, and an :id or :idlocation on every "
                       "invoke. Missing in " chart-key)
              {:chart-key chart-key
               :elements  (mapv #(select-keys % [:node-type :id :src :parent]) elements)})))
   (simple/register! env chart-key chart)))

(defn start!
  "Starts a session in one transaction, and returns its id. Throws if there already is a session with that id, also if it
   has ended. `remove-session!` makes the id available again.

   * `:session-id` - Defaults to a random UUID.
   * `:data` - A map that is put into the data model."
  ([env chart-key] (start! env chart-key {}))
  ([{::sc/keys [processor working-memory-store] :as env} chart-key {:keys [session-id data]}]
   (let [session-id (if (some? session-id) session-id (new-uuid))]
     (transact working-memory-store
       (fn [tx]
         ;; Reserves the id. A worker that starts the same session waits here, and then finds it taken.
         (when (zero? (changed tx ["INSERT INTO statechart_sessions (id, memory) VALUES (?, ?) ON CONFLICT (id) DO NOTHING"
                                   (id-edn session-id) ((:freeze working-memory-store) nil)]))
           (throw (ex-info (str "There already is a session " (pr-str session-id)) {:session-id session-id})))
         (sp/save-working-memory! working-memory-store env session-id
           (sp/start! processor env chart-key {::sc/session-id      session-id
                                               ::sc/invocation-data (or data {})}))))
     session-id)))

(defn send!
  "Sends an event to a session. A later `tick!` delivers it, here or in another process. An event for a session that
   doesn't exist waits a minute, because a session that is being started gets its first events before it is saved. A
   session with that id that starts within the minute gets it; after that, the event is dropped.

   * `:data` - The data of the event.
   * `:delay` - Milliseconds to wait."
  ([env session-id event] (send! env session-id event {}))
  ([{::sc/keys [event-queue] :as env} session-id event {:keys [data delay]}]
   (sp/send! event-queue env {:event event :target session-id :data data :delay delay})))

(defn tick!
  "Delivers every event that is due, also those that the deliveries send. Returns how many succeeded. Throws if the
   database doesn't work, and then the delivery at hand is undone."
  [{::sc/keys [event-queue] :as env}]
  (sp/receive-events! event-queue env ep/standard-statechart-event-handler {}))

(defn working-memory
  "Returns the working memory of a session, or nil."
  [{::sc/keys [working-memory-store] :as env} session-id]
  (sp/get-working-memory working-memory-store env session-id))

(defn remove-session!
  "Deletes a session and the events that wait for it, without running exit handlers. Sessions stay in the database after
   they end, until you call this."
  [{::sc/keys [working-memory-store] :as env} session-id]
  (sp/delete-working-memory! working-memory-store env session-id))

(defn dead-letters
  "Returns the events that were given up, oldest first, as `{:keys [session-id event attempts error at]}`. `:event` is a
   string if it can't be read."
  [{:keys [thaw] :as store}]
  (mapv (fn [{:keys [target event attempts error at]}]
          {:session-id (read-edn target)
           :event      (try (thaw event) (catch Exception _ event))
           :attempts   attempts
           :error      error
           :at         at})
    (on-connection store #(execute % ["SELECT * FROM statechart_dead_letters ORDER BY id"]))))
