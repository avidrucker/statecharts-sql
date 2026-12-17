(ns avidrucker.statecharts-sql-test
  (:require
    [avidrucker.statecharts-sql :as sql]
    [avidrucker.test-db :refer [on-each-db with-postgres with-sqlite]]
    [clojure.test :refer [deftest is testing]]
    [com.fulcrologic.statecharts :as sc]
    [com.fulcrologic.statecharts.chart :refer [statechart]]
    [com.fulcrologic.statecharts.data-model.operations :as ops]
    [com.fulcrologic.statecharts.data-model.working-memory-data-model :as wmdm]
    [com.fulcrologic.statecharts.elements :refer [data-model final history invoke on-entry parallel script Send state
                                                  transition]]
    [com.fulcrologic.statecharts.event-queue.event-processing :as ep]
    [com.fulcrologic.statecharts.protocols :as sp]
    [com.fulcrologic.statecharts.simple :as simple]
    [next.jdbc :as jdbc]
    [next.jdbc.result-set :as rs])
  (:import
    (java.util.concurrent CountDownLatch CyclicBarrier TimeUnit)))

(defn- open-env
  "What one worker process has: its own store and charts."
  [ds chart options]
  (let [env (sql/new-env (sql/new-store (assoc options :datasource ds)))]
    (sql/register! env ::chart chart)
    env))

(defn- store [env] (::sc/event-queue env))
(defn- data [env session] (dissoc (::wmdm/data-model (sql/working-memory env session)) :_event :_sessionid :_name))
(defn- states [env session] (::sc/configuration (sql/working-memory env session)))
(defn- change [f] (script {:expr (fn [_ data] (f data))}))
(defn- fixed [clock] {:now-ms (fn [] @clock)})

(def ^:private poison
  "`:bad` stores something that can't be saved, so its delivery fails. An exception in a script would not do: the
   processor turns it into `:error.execution`."
  (transition {:event :bad} (change (fn [_] [(ops/assign :object (Object.))]))))

(defn- collector
  "Adds the number of each `:e` to `:seen`. Two deliveries at once would lose one."
  [pause-ms]
  (statechart {}
    (data-model {:expr {:seen []}})
    (state {:id :a}
      poison
      (transition {:event :e}
        (change (fn [{:keys [seen _event]}]
                  (Thread/sleep (long pause-ms))
                  [(ops/assign :seen (conj seen (-> _event :data :i)))]))))))

;; -----------------------------------------------------------------------------
;; Workers
;; -----------------------------------------------------------------------------

(deftest many-workers-keep-every-sessions-order
  (on-each-db [ds]
    (let [sessions (mapv #(keyword (str "s" %)) (range 4))
          numbers  (vec (range 20))
          env      (open-env ds (collector 1) {})]
      (doseq [s sessions] (sql/start! env ::chart {:session-id s}))
      (doseq [i numbers s sessions] (sql/send! env s :e {:data {:i i}}))
      (let [workers (mapv (fn [_]
                            (future
                              (let [worker (open-env ds (collector 1) {})]
                                (loop [n 0]
                                  (if (sql/next-due (store worker)) (recur (+ n (sql/tick! worker))) n)))))
                      (range 6))]
        (is (= (* 4 20) (reduce + (map #(deref % 60000 -1000) workers))) "each event once"))
      (doseq [s sessions] (is (= numbers (:seen (data env s)))))
      (is (= [] (sql/dead-letters (store env)))))))

(deftest postgres-workers-pass-over-a-busy-session
  ;; SQLite has one writer at a time, so there the others do wait.
  (with-postgres
    (fn [ds]
      (let [started (CountDownLatch. 1)
            finish  (CountDownLatch. 1)
            chart   (statechart {}
                      (state {:id :a}
                        (transition {:event :slow :target :b}
                          (change (fn [_] (.countDown started) (.await finish 20 TimeUnit/SECONDS) nil)))
                        (transition {:event :fast :target :b}))
                      (state {:id :b}))
            env     (open-env ds chart {})]
        (doseq [s [:one :two]] (sql/start! env ::chart {:session-id s}))
        (doseq [[s e] [[:one :slow] [:one :fast] [:two :fast]]] (sql/send! env s e))
        (let [other (future (sql/tick! (open-env ds chart {})))]
          (is (.await started 20 TimeUnit/SECONDS))
          (try
            (is (= 1 (sql/tick! env)) "only the event of :two")
            (is (sql/send! env :one :later) "sending doesn't wait either")
            (is (= [#{:a} #{:b}] [(states env :one) (states env :two)]))
            (finally (.countDown finish)))
          (is (= 3 (deref other 20000 nil)))
          (is (= #{:b} (states env :one))))))))

(deftest a-crash-loses-nothing-and-repeats-nothing
  (on-each-db [ds]
    (let [crash? (atom true)
          chart  (statechart {}
                   (data-model {:expr {:n 0 :echoes 0}})
                   (state {:id :a}
                     (transition {:event :e}
                       (change (fn [{:keys [n]}] [(ops/assign :n (inc n))]))
                       (Send {:event :echo}))
                     (transition {:event :echo}
                       (change (fn [{:keys [echoes]}] [(ops/assign :echoes (inc echoes))])))))
          env    (open-env ds chart {})
          dying  (fn [env event]
                   (ep/standard-statechart-event-handler env event)
                   ;; Everything is done, but not committed. This stands for a process that is killed.
                   (when @crash? (throw (InterruptedException. "killed"))))]
      (sql/start! env ::chart {:session-id :s})
      (sql/send! env :s :e)
      (is (thrown? InterruptedException (sp/receive-events! (store env) env dying {})))
      (is (= {:n 0 :echoes 0} (data env :s)))
      (reset! crash? false)
      (is (= 2 (sp/receive-events! (store env) env dying {})) "at once: nobody waits for the dead worker")
      (is (= {:n 1 :echoes 1} (data env :s)))
      (is (= [0 nil] [(sql/tick! env) (sql/next-due (store env))])))))

(deftest a-conflict-between-workers-is-no-failure
  ;; Two sessions that look at each other, in opposite order, at the same moment: Postgres ends one of them.
  (with-postgres
    (fn [ds]
      (let [barrier (CyclicBarrier. 2)
            tries   (atom 0)
            env     (open-env ds (collector 0) {:max-attempts 1})
            look    (fn [env {:keys [target] :as event}]
                      (when (<= (swap! tries inc) 2) (.await barrier 10 TimeUnit/SECONDS))
                      (sql/working-memory env (if (= target :x) :y :x))
                      (ep/standard-statechart-event-handler env event))]
        (doseq [s [:x :y]]
          (sql/start! env ::chart {:session-id s})
          (sql/send! env s :e {:data {:i 1}}))
        (let [workers (mapv (fn [_] (future (sp/receive-events! (store env) env look {}))) (range 2))]
          (is (= 2 (reduce + (map #(deref % 30000 -100) workers)))))
        (is (< 2 @tries) "there was a conflict")
        (is (= [[1] [1]] [(:seen (data env :x)) (:seen (data env :y))]))
        (is (= [] (sql/dead-letters (store env))))))))

(deftest a-future-does-not-use-the-transaction
  ;; `future` passes dynamic bindings on, and two threads can't share a connection.
  (on-each-db [ds]
    (let [go    (promise)
          sent  (promise)
          chart (fn []
                  (statechart {}
                    (state {:id :a} (transition {:event :go :target :b}))
                    (state {:id :b}
                      (invoke {:id :job :type :future :src (fn [_] @go {:answer 42})})
                      (transition {:event :done.invoke.job :target :c}
                        (change (fn [{:keys [_event]}] (deliver sent true)
                                  [(ops/assign :answer (-> _event :data :answer))]))))
                    (state {:id :c})))
          env   (open-env ds (chart) {})]
      (sql/start! env ::chart {:session-id :s})
      (sql/send! env :s :go)
      (is (= 1 (sql/tick! env)))
      (deliver go true)
      (loop [n 0]
        (when (and (not (realized? sent)) (< n 200))
          (Thread/sleep 20)
          (sql/tick! env)
          (recur (inc n))))
      (is (= {:answer 42} (data env :s))))))

;; -----------------------------------------------------------------------------
;; Failures
;; -----------------------------------------------------------------------------

(deftest failures-are-spaced-out-and-counted
  (on-each-db [ds]
    (let [clock (atom 1000)
          env   (open-env ds (collector 0) (assoc (fixed clock) :max-attempts 4 :backoff-ms 100))]
      (doseq [s [:s :other]] (sql/start! env ::chart {:session-id s}))
      (sql/send! env :s :bad)
      (sql/send! env :s :e {:data {:i 7}})
      (sql/send! env :other :e {:data {:i 1}})
      (is (= 1 (sql/tick! env)))
      (is (= [[] [1]] [(:seen (data env :s)) (:seen (data env :other))]) "only its own session waits")
      (doseq [due [1100 1300 1700]]
        (is (= due (sql/next-due (store env))))
        (reset! clock (dec due))
        (is (= 0 (sql/tick! env)))
        (is (= due (sql/next-due (store env))))
        (is (= [] (sql/dead-letters (store env))))
        (reset! clock due)
        (when (< due 1700) (is (= 0 (sql/tick! env)))))
      (is (= 1 (sql/tick! env)) "given up, and the session goes on at once")
      (is (= {:seen [7]} (data env :s)))
      (let [[{:keys [session-id event attempts error at]} & more] (sql/dead-letters (store env))]
        (is (nil? more))
        (is (= [:s :bad 4 1700] [session-id (:name event) attempts at]))
        (is (re-find #"can't be stored" error))))))

(deftest the-delay-counts-from-the-failure
  (on-each-db [ds]
    (let [clock (atom 1000)
          env   (open-env ds (collector 0) (assoc (fixed clock) :backoff-ms 100))]
      (sql/start! env ::chart {:session-id :s})
      (sql/send! env :s :e)
      (sp/receive-events! (store env) env (fn [_ _] (swap! clock + 5000) (throw (ex-info "slow" {}))) {})
      (is (= 6100 (sql/next-due (store env)))))))

(deftest an-event-that-cannot-be-read-is-a-failure
  (on-each-db [ds]
    (let [env (open-env ds (collector 0) {:max-attempts 1})]
      (sql/start! env ::chart {:session-id :s})
      (sql/send! env :s :e {:data {:i 1}})
      (jdbc/execute! ds ["UPDATE statechart_events SET event = '{:broken'"])
      (sql/send! env :s :e {:data {:i 2}})
      (is (= 1 (sql/tick! env)))
      (is (= {:seen [2]} (data env :s)))
      (is (= ["{:broken"] (map :event (sql/dead-letters (store env))))))))

(deftest a-database-error-in-a-send-undoes-the-delivery
  ;; The processor catches what happens in a `send`. Without care, the session would go on without the event.
  (on-each-db [ds]
    (let [chart (statechart {}
                  (state {:id :a} (transition {:event :go :target :b} (Send {:event :next :delay 5})))
                  (state {:id :b} (transition {:event :next :target :c}))
                  (state {:id :c}))
          clock (atom 1000)
          env   (open-env ds chart (fixed clock))]
      (sql/start! env ::chart {:session-id :s})
      (sql/send! env :s :go)
      ;; The database works, but doesn't take new events.
      (jdbc/execute! ds ["ALTER TABLE statechart_events RENAME COLUMN send_id TO renamed"])
      (is (thrown? java.sql.SQLException (sql/tick! env)))
      (is (= #{:a} (states env :s)))
      (jdbc/execute! ds ["ALTER TABLE statechart_events RENAME COLUMN renamed TO send_id"])
      (is (= 1 (sql/tick! env)) "not the event's fault, so it didn't count and needs no waiting")
      (is (= #{:b} (states env :s)))
      (swap! clock + 5)
      (sql/tick! env)
      (is (= #{:c} (states env :s))))))

(deftest a-promise-is-refused
  (on-each-db [ds]
    (let [env (open-env ds (collector 0) {:max-attempts 1})]
      (sql/start! env ::chart {:session-id :s})
      (doseq [result [(promise) (java.util.concurrent.CompletableFuture/completedFuture 1)]]
        (sql/send! env :s :e)
        (is (= 0 (sp/receive-events! (store env) env (fn [_ _] result) {}))))
      (is (every? #(re-find #"synchronous" (:error %)) (sql/dead-letters (store env))))
      (is (= 2 (count (sql/dead-letters (store env)))))
      (sql/send! env :s :e)
      (is (= 1 (sp/receive-events! (store env) env (fn [_ _] (map inc [1])) {})) "a lazy sequence is no promise"))))

;; -----------------------------------------------------------------------------
;; Sessions and events
;; -----------------------------------------------------------------------------

(deftest a-session-needs-a-new-id
  (on-each-db [ds]
    (let [env (open-env ds (collector 0) {})]
      (is (= :s (sql/start! env ::chart {:session-id :s :data {:extra 1}})))
      (sql/send! env :s :e {:data {:i 1}})
      (sql/tick! env)
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"already is a session :s" (sql/start! env ::chart {:session-id :s})))
      (is (= {:seen [1] :extra 1} (data env :s)) "the first one is as it was")
      (is (= {:seen [] :extra nil} (merge {:extra nil} (data env (sql/start! env ::chart)))))
      (sql/send! env :s :e {:data {:i 2}})
      (sql/remove-session! env :s)
      (is (nil? (sql/working-memory env :s)))
      (sql/start! env ::chart {:session-id :s})
      (is (= 0 (sql/tick! env)) "events for the old one are gone")
      (is (= {:seen []} (data env :s))))))

(deftest only-one-worker-can-start-a-session
  (on-each-db [ds]
    (let [env     (open-env ds (collector 0) {})
          barrier (CyclicBarrier. 6)
          tries   (mapv (fn [_] (future (.await barrier)
                                  (try (sql/start! env ::chart {:session-id :s}) (catch clojure.lang.ExceptionInfo _ :taken))))
                    (range 6))]
      (is (= {:s 1 :taken 5} (frequencies (map #(deref % 30000 :stuck) tries)))))))

(deftest a-start-that-fails-leaves-nothing
  (on-each-db [ds]
    (let [env (open-env ds (statechart {}
                             (state {:id :a}
                               (on-entry {} (Send {:event :e}) (change (fn [_] [(ops/assign :object (Object.))])))))
                {})]
      (is (thrown? clojure.lang.ExceptionInfo (sql/start! env ::chart {:session-id :s})))
      (is (nil? (sql/working-memory env :s)))
      (is (= [] (jdbc/execute! ds ["SELECT * FROM statechart_events"]))))))

(deftest simple-start-works-too
  ;; It sends the first events before it saves the session.
  (on-each-db [ds]
    (let [clock (atom 1000)
          env   (open-env ds (statechart {}
                               (state {:id :a} (on-entry {} (Send {:event :e})) (transition {:event :e :target :b}))
                               (state {:id :b}))
                  (fixed clock))]
      (sql/send! env :s :e)
      (is (= 0 (sql/tick! env)) "waits for the session")
      (simple/start! env ::chart :s)
      (is (= 2 (sql/tick! env)))
      (is (= #{:b} (states env :s)))
      (sql/send! env :nobody :e)
      (swap! clock + 60000)
      (sql/tick! env)
      (is (= [] (jdbc/execute! ds ["SELECT * FROM statechart_events"])) "but not forever"))))

(deftest values-come-back-as-they-were
  (on-each-db [ds]
    (let [values {:keyword  :a/b
                  :symbol   'x/y
                  :string   "\u0000 ' \" \\ é \ud83d\ude00"
                  :uuid     #uuid "7d1a7ae5-3a5e-4d0c-8b3f-1f1a3a1d7a11"
                  :inst     #inst "2026-12-17T18:39:00.000-00:00"
                  :numbers  [1 1.5 1N 1.5M 1/3 5e-324 ##Inf]
                  :sets     #{1 #{2}}
                  :map      {[1 2] {nil false}}
                  :lazy     (map inc (range 200))
                  :float    (float 0.1)
                  :char     \a}
          env    (open-env ds (statechart {} (state {:id :a})) {})]
      (doseq [id [:k/w "text ' \u0000" 42 #uuid "7d1a7ae5-3a5e-4d0c-8b3f-1f1a3a1d7a12" 'symbol [1 :two]]]
        (sql/start! env ::chart {:session-id id :data values})
        (is (= (update values :float #(Double/parseDouble (str %))) (data env id)) (pr-str id)))
      (is (Double/isNaN (sql/read-edn (sql/write-edn ##NaN)))))))

(deftest values-that-would-change-are-refused
  (doseq [bad [inc (Object.) #"regex" (keyword "a b") (java.time.Instant/now) (int-array 1) {:deep [{:in #{(atom 1)}}]}]]
    (is (thrown? clojure.lang.ExceptionInfo (sql/write-edn bad)) (str bad))))

(deftest errors-are-stored-as-descriptions
  (on-each-db [ds]
    (let [boom (fn [_] (throw (ex-info "boom" {:n 1 :f inc})))
          env  (open-env ds (statechart {}
                              (state {:id :a}
                                (on-entry {} (change boom))
                                (transition {:event :error.execution :target :b}))
                              (state {:id :b}
                                (transition {:event :again} (change (fn [_] (throw (ex-info "other" {:n 2})))))
                                (transition {:event :error.execution :target :c}
                                  (change (fn [{:keys [_event]}] [(ops/assign :kept (-> _event :data :error))]))))
                              (state {:id :c}))
                 {})]
      (sql/start! env ::chart {:session-id :s})
      (is (= #{:b} (states env :s)) "an error while it starts")
      (sql/send! env :s :again)
      (is (= 1 (sql/tick! env)))
      (is (= {:kept {:class "clojure.lang.ExceptionInfo" :message "other" :data {:n 2}}} (data env :s))))))

(deftest print-settings-of-the-host-do-not-matter
  (binding [*print-length* 2 *print-level* 1 *print-meta* true *print-namespace-maps* true *print-readably* false]
    (is (= {:a/b [1 2 3 {:c "d"}]} (sql/read-edn (sql/write-edn (with-meta {:a/b [1 2 3 {:c "d"}]} {:m 1})))))))

(deftest cancelling-and-ending-touch-only-the-senders-events
  (on-each-db [ds]
    (let [clock (atom 1000)
          env   (open-env ds (collector 0) (fixed clock))
          q     (store env)
          send! (fn [sender target id delay]
                  (sp/send! q env {:event :e :data {:i id} :source-session-id sender :target target :send-id id :delay delay}))
          left  (fn [] (set (map (comp :sendid sql/read-edn :event)
                              (jdbc/execute! ds ["SELECT event FROM statechart_events"]
                                {:builder-fn rs/as-unqualified-lower-maps}))))]
      (doseq [s [:x :y]] (sql/start! env ::chart {:session-id s}))
      (send! :x :x :a 10) (send! :x :y :b 10) (send! :y :x :c 10) (send! :x :y :now 0) (send! :y :x :a 10)
      (sp/cancel! q env :x :a)
      (is (= 4 (count (jdbc/execute! ds ["SELECT 1 FROM statechart_events"]))) "the one of :y has the same id")
      (is (= #{:a :b :c :now} (left)))
      (sp/cancel! q env :x nil)
      (is (= #{:a :b :c :now} (left)))
      (sp/discard-delayed-events! q env :x)
      (is (= #{:a :c :now} (left)) "what is due already is still delivered")
      (is (false? (sp/send! q env {:event :e :target :x :type :http})) "for another event processor")
      (is (false? (sp/send! q env {:event :e})) "for nobody"))))

(deftest one-session-can-be-served-alone
  (on-each-db [ds]
    (let [env (open-env ds (collector 0) {})]
      (doseq [s [:x :y]]
        (sql/start! env ::chart {:session-id s})
        (sql/send! env s :e {:data {:i 1}}))
      (is (= 1 (sp/receive-events! (store env) env ep/standard-statechart-event-handler {:session-id :y})))
      (is (= [[] [1]] [(:seen (data env :x)) (:seen (data env :y))])))))

;; -----------------------------------------------------------------------------
;; Charts and tables
;; -----------------------------------------------------------------------------

(deftest charts-need-ids-that-another-process-knows
  (let [env  (simple/simple-env)
        kid  {:type :statechart :src ::kid}
        ok   (statechart {}
               (parallel {:id :p}
                 (state {:id :state1} (invoke (assoc kid :id :k)))
                 (state {:id :b} (history {:id :h} :c) (invoke (assoc kid :idlocation [:kid])) (state {:id :c})))
               (final {:id :z}))
        bad  [(statechart {} (state {:id :a} (invoke kid)))
              (statechart {} (state {:id :a} (history {} :b) (state {:id :b})))
              (statechart {} (state {}))
              (statechart {} (parallel {} (state {:id :a})))
              (statechart {} (state {:id :a}) (final {}))]]
    (sql/register! env ::ok ok)
    (doseq [chart bad]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"need an :id" (sql/register! env ::bad chart))))))

(deftest workers-may-create-the-tables-at-once
  (on-each-db [ds]
    (let [barrier (CyclicBarrier. 8)]
      (is (= [:ok] (distinct (map #(deref % 30000 :stuck)
                               (mapv (fn [_] (future (.await barrier) (sql/new-store {:datasource ds}) :ok)) (range 8)))))))))

(defn- open-while-locked
  "Another process has just created the file and is busy with it for a moment."
  [lock]
  (with-sqlite
    (fn [ds]
      (with-open [other (jdbc/get-connection ds)]
        (jdbc/execute! other ["CREATE TABLE other (x)"])
        (jdbc/execute! other [(str "BEGIN " lock)])
        (let [opened (future (try (sql/new-store {:datasource ds}) :ok (catch Exception e (ex-message e))))]
          (is (= :waiting (deref opened 300 :waiting)))
          (jdbc/execute! other ["COMMIT"])
          (is (= :ok (deref opened 10000 :stuck))))))))

(deftest control-opening-waits-for-an-exclusive-lock (open-while-locked "EXCLUSIVE"))
(deftest prove-opening-waits-for-a-write-lock (open-while-locked "IMMEDIATE"))
