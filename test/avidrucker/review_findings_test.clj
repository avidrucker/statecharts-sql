(ns avidrucker.review-findings-test
  "Findings of an independent review. Each has a control arm, which passed before the fix, and a prove arm, which failed
   before it (see the pull request)."
  (:require
    [avidrucker.statecharts-sql :as sql]
    [avidrucker.test-db :refer [on-each-db with-postgres with-sqlite]]
    [clojure.string :as str]
    [clojure.test :refer [deftest is]]
    [com.fulcrologic.statecharts :as sc]
    [com.fulcrologic.statecharts.chart :refer [statechart]]
    [com.fulcrologic.statecharts.data-model.operations :as ops]
    [com.fulcrologic.statecharts.data-model.working-memory-data-model :as wmdm]
    [com.fulcrologic.statecharts.elements :refer [data-model script Send state transition]]
    [com.fulcrologic.statecharts.event-queue.event-processing :as ep]
    [com.fulcrologic.statecharts.protocols :as sp]
    [com.fulcrologic.statecharts.simple :as simple]
    [next.jdbc :as jdbc])
  (:import
    (java.lang.reflect InvocationHandler InvocationTargetException Proxy)
    (java.sql Connection SQLException)
    (java.util.concurrent CountDownLatch TimeUnit)
    (javax.sql DataSource)))

(defn- open-env [ds chart options]
  (let [env (sql/new-env (sql/new-store (assoc options :datasource ds)))]
    (sql/register! env ::chart chart)
    env))

(defn- store [env] (::sc/event-queue env))
(defn- data [env session] (dissoc (::wmdm/data-model (sql/working-memory env session)) :_event :_sessionid :_name))
(defn- states [env session] (::sc/configuration (sql/working-memory env session)))
(defn- change [f] (script {:expr (fn [_ data] (f data))}))

(defn- collector []
  (statechart {}
    (data-model {:expr {:seen []}})
    (state {:id :a}
      (transition {:event :e}
        (change (fn [{:keys [seen _event]}] [(ops/assign :seen (conj seen (-> _event :data :i)))]))))))

;; -----------------------------------------------------------------------------
;; F1: an event whose delivery the database refuses for a reason outside SQLSTATE 40/22 is never counted, never
;; dead-lettered, and makes every tick! throw, so no other session gets anything.
;; -----------------------------------------------------------------------------

(def ^:private forwarder
  (statechart {}
    (state {:id :a}
      (transition {:event :go :target :b}
        (Send {:event :hi :targetexpr (fn [_ {:keys [far]}] far)})))
    (state {:id :b})))

(def ^:private too-long-for-a-btree
  ;; 8000 random letters: Postgres can't compress it below the 2704-byte limit of a btree entry.
  (let [r  (java.util.Random. 42)
        cs "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"]
    (apply str (repeatedly 8000 #(.charAt cs (.nextInt r (count cs)))))))

(defn- run-forwarders
  "Session :bad forwards to `far`, :good to a short id. Both get :go, :bad first. Returns what one tick! did."
  [ds far]
  (let [env (open-env ds forwarder {:max-attempts 1})]
    (sql/start! env ::chart {:session-id :bad :data {:far far}})
    (sql/start! env ::chart {:session-id :good :data {:far "elsewhere"}})
    (sql/send! env :bad :go)
    (sql/send! env :good :go)
    {:tick  (try (sql/tick! env) (catch SQLException e (str "threw " (.getSQLState e))))
     :tick2 (try (sql/tick! env) (catch SQLException e (str "threw " (.getSQLState e))))
     :good  (states env :good)
     :dead (count (sql/dead-letters (store env)))}))

(deftest control-a-send-to-a-short-unknown-id-is-fine
  (with-postgres
    (fn [ds] (is (= {:tick 2 :tick2 0 :good #{:b} :dead 0} (run-forwarders ds "nowhere"))))))

(deftest prove-one-send-postgres-cannot-index-stops-every-session
  ;; Expected per README: the delivery fails, is dead-lettered after :max-attempts (1), and :good goes on.
  (with-postgres
    (fn [ds] (is (= {:tick 1 :tick2 0 :good #{:b} :dead 1} (run-forwarders ds too-long-for-a-btree))))))

(defn- refuse-poison!
  "Makes the database refuse an event whose target mentions poison, as a stand-in for any data the database rejects."
  [ds postgres?]
  (if postgres?
    (do (jdbc/execute! ds [(str "CREATE FUNCTION refuse() RETURNS trigger AS $$ BEGIN "
                             "IF NEW.target LIKE '%poison%' THEN RAISE EXCEPTION 'refused' USING ERRCODE = '22023'; "
                             "END IF; RETURN NEW; END $$ LANGUAGE plpgsql")])
        (jdbc/execute! ds ["CREATE TRIGGER refuse BEFORE INSERT ON statechart_events FOR EACH ROW EXECUTE FUNCTION refuse()"]))
    (jdbc/execute! ds [(str "CREATE TRIGGER refuse BEFORE INSERT ON statechart_events "
                         "WHEN NEW.target LIKE '%poison%' BEGIN SELECT RAISE(ABORT, 'refused'); END")])))

(defn- run-refused [ds postgres?]
  (sql/new-store {:datasource ds})
  (refuse-poison! ds postgres?)
  (run-forwarders ds "poison"))

(deftest control-postgres-data-refusal-is-a-counted-failure
  (with-postgres (fn [ds] (is (= {:tick 1 :tick2 0 :good #{:b} :dead 1} (run-refused ds true))))))

(deftest prove-sqlite-data-refusal-is-a-counted-failure
  ;; sqlite-jdbc gives no SQLState, so every SQLite error is :abort.
  (with-sqlite (fn [ds] (is (= {:tick 1 :tick2 0 :good #{:b} :dead 1} (run-refused ds false))))))

;; -----------------------------------------------------------------------------
;; F2: an interrupt is meant to abort a delivery (failure-kind :abort), but one that arrives while a script runs is
;; turned into :error.execution by the processor, and the delivery is committed.
;; -----------------------------------------------------------------------------

(defn- interrupted-run
  "Interrupts the worker while it is in the script (`where` :script) or in the handler before the processor (:handler),
   or not at all (:none)."
  [ds where]
  (let [started (CountDownLatch. 1)
        done    (promise)
        nap     (fn [] (.countDown started) (when-not (= :none where) (Thread/sleep 30000)))
        chart   (statechart {}
                  (state {:id :a}
                    (transition {:event :go :target :b}
                      (script {:expr (fn [_ _] (when (= :script where) (nap)) nil)})))
                  (state {:id :b} (transition {:event :error.execution :target :oops}))
                  (state {:id :oops}))
        env     (open-env ds chart {})
        handler (fn [env event] (when-not (= :script where) (nap)) (ep/standard-statechart-event-handler env event))
        worker  (Thread. (fn []
                           (try (sp/receive-events! (store env) env handler {})
                             (catch Throwable _ nil)
                             (finally (deliver done true)))))]
    (sql/start! env ::chart {:session-id :s})
    (sql/send! env :s :go)
    (.start worker)
    (.await started 20 TimeUnit/SECONDS)
    (when-not (= :none where) (.interrupt worker))
    (deref done 20000 :stuck)
    {:states (states env :s) :still-queued (some? (sql/next-due (store env)))}))

(deftest control-without-interrupt-the-event-is-delivered
  (on-each-db [ds] (is (= {:states #{:b} :still-queued false} (interrupted-run ds :none)))))

(deftest control-interrupt-in-the-handler-undoes-the-delivery
  (on-each-db [ds] (is (= {:states #{:a} :still-queued true} (interrupted-run ds :handler)))))

(deftest prove-interrupt-in-a-script-undoes-the-delivery
  (on-each-db [ds] (is (= {:states #{:a} :still-queued true} (interrupted-run ds :script)))))

;; -----------------------------------------------------------------------------
;; F3 (Postgres): a cancel that commits after a worker picked the event, but before it deleted it, is ignored: the
;; DELETE's row count is not checked and the cancelled event is delivered.
;; -----------------------------------------------------------------------------

(defn- hooked
  "A DataSource whose connections call `(hook sql)` before they prepare a statement."
  [^DataSource ds hook]
  (reify DataSource
    (getConnection [_]
      (let [conn (.getConnection ds)]
        (Proxy/newProxyInstance (.getClassLoader Connection) (into-array Class [Connection])
          (reify InvocationHandler
            (invoke [_ _ method args]
              (when (= "prepareStatement" (.getName method)) (hook (aget ^objects args 0)))
              (try (.invoke method conn args)
                (catch InvocationTargetException e (throw (.getCause e)))))))))))

(defn- cancel-race
  "Session :s sends :e to :t with a delay and send-id :x. `timing` of the sender's cancel: :never, :before the tick,
   or :during it, just before the worker deletes the event it picked."
  [ds timing]
  (let [clock  (atom 1000)
        armed  (atom false)
        other  (sql/new-store {:datasource ds :now-ms (fn [] @clock)})
        cancel #(sp/cancel! other nil :s :x)
        env    (open-env (hooked ds (fn [sql]
                                     (when (and (str/starts-with? sql "DELETE FROM statechart_events WHERE id")
                                             (compare-and-set! armed true false))
                                       (cancel))))
                 (collector) {:now-ms (fn [] @clock)})]
    (doseq [s [:s :t]] (sql/start! env ::chart {:session-id s}))
    (sp/send! (store env) env {:event :e :data {:i 1} :source-session-id :s :target :t :send-id :x :delay 10})
    (swap! clock + 10)
    (case timing :never nil :before (cancel) :during (reset! armed true))
    (sql/tick! env)
    {:seen (:seen (data env :t)) :hook-left-armed @armed}))

(deftest control-never-cancelled-is-delivered
  (with-postgres (fn [ds] (is (= {:seen [1] :hook-left-armed false} (cancel-race ds :never))))))

(deftest control-cancelled-before-the-tick-is-not-delivered
  (with-postgres (fn [ds] (is (= {:seen [] :hook-left-armed false} (cancel-race ds :before))))))

(deftest prove-a-cancel-that-committed-first-is-ignored
  (with-postgres
    (fn [ds] (is (= {:seen [] :hook-left-armed false} (cancel-race ds :during))))))

;; -----------------------------------------------------------------------------
;; F4: a string with a lone UTF-16 surrogate passes write-edn's round-trip check, but the drivers encode it as '?'.
;; -----------------------------------------------------------------------------

(defn- round-trip
  "Stores `s` in a new session, named after it, and reads it back."
  [ds s]
  (let [env (open-env ds (statechart {} (state {:id :a})) {})
        id  (str "session of " (count s) " " (hash s))]
    (sql/start! env ::chart {:session-id id :data {:s s}})
    (:s (data env id))))

(deftest control-a-surrogate-pair-comes-back
  (on-each-db [ds] (is (= "x\ud83d\ude00y" (round-trip ds "x\ud83d\ude00y")))))

(deftest prove-a-lone-surrogate-comes-back
  (on-each-db [ds]
    (is (= "x\ud800y" (round-trip ds "x\ud800y")))
    (is (= "\udc00 and \u0000" (round-trip ds "\udc00 and \u0000")))))

;; -----------------------------------------------------------------------------
;; F5: equal session ids that print differently (1 and 1N; also maps and sets) are different sessions.
;; -----------------------------------------------------------------------------

(defn- start-twice [ds id1 id2]
  (let [env (open-env ds (collector) {})]
    (sql/start! env ::chart {:session-id id1})
    (sql/send! env id2 :e {:data {:i 1}})
    (sql/tick! env)
    {:equal  (= id1 id2)
     :second (try (sql/start! env ::chart {:session-id id2}) :started (catch clojure.lang.ExceptionInfo _ :taken))
     :seen   (:seen (data env id1))}))

(deftest control-the-same-id-is-taken
  (on-each-db [ds]
    (is (= {:equal true :second :taken :seen [1]} (start-twice ds 1 1)))))

(deftest prove-an-equal-id-is-taken
  (on-each-db [ds]
    (is (= {:equal true :second :taken :seen [1]} (start-twice ds 1 1N)))
    (is (= {:equal true :second :taken :seen [1]} (start-twice ds (array-map :a 1 :b 2) (array-map :b 2 :a 1))))
    ;; The largest long, and the first number beyond it.
    (is (= {:equal true :second :taken :seen [1]} (start-twice ds Long/MAX_VALUE (bigint Long/MAX_VALUE))))
    (is (= {:equal true :second :taken :seen [1]}
          (start-twice ds 9223372036854775808N (biginteger 9223372036854775808N))))))

;; -----------------------------------------------------------------------------
;; F6: register! refuses explicit ids that merely look generated.
;; -----------------------------------------------------------------------------

(defn- registered? [chart & options]
  (try (apply sql/register! (simple/simple-env) ::c chart options) true (catch clojure.lang.ExceptionInfo _ false)))

(deftest control-an-id-that-looks-generated-is-refused
  ;; :state100 looks like an id the chart made up, so it is refused unless the caller says otherwise.
  (is (registered? (statechart {} (state {:id :state1}) (state {:id :stage100}))))
  (is (not (registered? (statechart {} (state {:id :state100}))))))

(deftest prove-an-explicit-state100-can-be-vouched-for
  (is (registered? (statechart {} (state {:id :state100})) {:explicit-ids #{:state100}})))

;; -----------------------------------------------------------------------------
;; F7: send!'s docstring said an event for a session that doesn't exist is dropped. It is kept for a minute, because a
;; session that is being started gets its first events before it is saved. The docstring now says so.
;; -----------------------------------------------------------------------------

(defn- early-event [ds send-first? wait]
  (let [clock (atom 1000)
        env   (open-env ds (collector) {:now-ms (fn [] @clock)})
        id    [:later send-first? wait]]
    (when send-first? (sql/send! env id :e {:data {:i 1}}))
    (swap! clock + wait)
    (sql/tick! env)
    (sql/start! env ::chart {:session-id id})
    (when-not send-first? (sql/send! env id :e {:data {:i 1}}))
    (sql/tick! env)
    (:seen (data env id))))

(deftest control-an-event-to-an-existing-session-arrives
  (on-each-db [ds] (is (= [1] (early-event ds false 0)))))

(deftest prove-an-event-waits-a-minute-for-its-session
  (on-each-db [ds]
    (is (= [1] (early-event ds true 59999)) "within the minute")
    (is (= [] (early-event ds true 60001)) "after it")))

;; -----------------------------------------------------------------------------
;; F8: after a failure, the session waits for the retry even if the failed event was cancelled meanwhile.
;; -----------------------------------------------------------------------------

(defn- wait-after-cancel [ds cancel?]
  (let [clock (atom 1000)
        chart (statechart {}
                (data-model {:expr {:seen []}})
                (state {:id :a}
                  (transition {:event :bad} (change (fn [_] [(ops/assign :object (Object.))])))
                  (transition {:event :e}
                    (change (fn [{:keys [seen _event]}] [(ops/assign :seen (conj seen (-> _event :data :i)))])))))
        env   (open-env ds chart {:now-ms (fn [] @clock) :backoff-ms 100})
        q     (store env)]
    (sql/start! env ::chart {:session-id :s})
    (sp/send! q env {:event :bad :source-session-id :s :target :s :send-id :x})
    (sql/tick! env)
    (when cancel? (sp/cancel! q env :s :x))
    (sql/send! env :s :e {:data {:i 1}})
    {:ticked   (sql/tick! env)
     :next-due (sql/next-due q)
     :seen     (:seen (data env :s))}))

(deftest control-a-pending-retry-holds-up-the-session
  (on-each-db [ds] (is (= {:ticked 0 :next-due 1100 :seen []} (wait-after-cancel ds false)))))

(deftest prove-nothing-to-retry-nothing-to-wait-for
  (on-each-db [ds] (is (= {:ticked 1 :next-due nil :seen [1]} (wait-after-cancel ds true)))))
