(ns avidrucker.scenarios-test
  "Plays `storage_scenarios.json`, which says what every durable store must do. statecharts-py and statecharts-rs play the
   same file. Its charts are SCXML, so they are written again here."
  (:require
    [avidrucker.statecharts-sql :as sql]
    [avidrucker.test-db :refer [on-each-db]]
    [clojure.data.json :as json]
    [clojure.java.io :as io]
    [clojure.test :refer [deftest is testing]]
    [com.fulcrologic.statecharts :as sc]
    [com.fulcrologic.statecharts.chart :refer [statechart]]
    [com.fulcrologic.statecharts.data-model.operations :as ops]
    [com.fulcrologic.statecharts.data-model.working-memory-data-model :as wmdm]
    [com.fulcrologic.statecharts.elements :refer [cancel data-model done-data final history invoke on-entry on-exit
                                                  script Send state transition]]))

(defn- change [f] (script {:expr (fn [_ data] (f data))}))
(defn- note [value] (change (fn [data] [(ops/assign :seen (conj (:seen data) (value data)))])))
(def ^:private event-name #(-> % :_event :name name))
(def ^:private nothing-seen (data-model {:expr {:seen []}}))

(def ^:private ticker
  (statechart {}
    (data-model {:expr {:n 0}})
    (state {:id :k}
      (on-entry {} (Send {:event :tick :delay 1000}))
      (transition {:event :tick :cond (fn [_ {:keys [n]}] (< n 2)) :target :k}
        (change (fn [{:keys [n]}] [(ops/assign :n (inc n))]))
        (Send {:event :progress :target :_parent}))
      (transition {:event :tick :target :kz}))
    (final {:id :kz} (done-data {:expr (fn [_ {:keys [n]}] {:total n})}))))

;; Functions, so that each "process" builds its own charts, as a real one does.
(def ^:private charts
  {"data comes back exactly as it was"
   #(statechart {}
      (data-model {:expr {:f     227.08497622071621
                          :small 5e-324
                          :t     "é😀 \"quoted\" line\n"
                          :l     [1 [2.5 nil] {:k true}]
                          :copy  0}})
      (state {:id :a}
        (transition {:event :go :target :b} (change (fn [{:keys [f]}] [(ops/assign :copy f)]))))
      (state {:id :b}))

   "timers fire on time, earliest first, and a cancelled one never"
   #(statechart {}
      nothing-seen
      (state {:id :a}
        (on-entry {}
          (Send {:event :late :delay 3000})
          (Send {:event :early :delay 1000})
          (Send {:event :never :delay 2000 :id :x}))
        (transition {:event :stop} (cancel {:sendid :x}))
        (transition {:event [:late :early :never]} (note event-name))))

   "overdue timers come before a newer event"
   #(statechart {}
      nothing-seen
      (state {:id :a}
        (on-entry {} (Send {:event :t2 :delay 2000}) (Send {:event :t1 :delay 1000}))
        (transition {:event [:t1 :t2 :new]} (note event-name))))

   "history and leaving a state survive"
   #(statechart {}
      (data-model {:expr {:exits 0}})
      (state {:id :p :initial :p1}
        (on-exit {} (change (fn [{:keys [exits]}] [(ops/assign :exits (inc exits))])))
        (history {:id :h :type :deep} :p1)
        (state {:id :p1} (transition {:event :next :target :p2}))
        (state {:id :p2})
        (transition {:event :out :target :o}))
      (state {:id :o} (transition {:event :back :target :h})))

   "a child chart runs on, reports, and finishes"
   #(statechart {}
      nothing-seen
      (state {:id :a}
        (invoke {:id :kid :type :statechart :src ::ticker})
        (transition {:event :progress} (note (constantly "p")))
        (transition {:event :done.invoke.kid :target :b} (note (fn [data] (-> data :_event :data :total)))))
      (state {:id :b}))

   "leaving the state stops the child and its timers"
   #(statechart {}
      nothing-seen
      (state {:id :a}
        ;; Generated when it starts, and found again in the data.
        (invoke {:idlocation [:kid] :type :statechart :src ::ticker})
        (transition {:event :progress} (note (constantly "p")))
        (transition {:event :out :target :b}))
      (state {:id :b}
        (transition {:event [:progress :tick :done.invoke]} (note event-name))))

   ;; An endless loop, as in the other ports, is cut short here and is no failure. Data that can't be stored is one.
   "a failing event is given up after five attempts, and holds up only its own session"
   #(statechart {}
      (data-model {:expr {:n 0}})
      (state {:id :a}
        (transition {:event :loop} (change (fn [_] [(ops/assign :bad (Object.))])))
        (transition {:event :ok} (change (fn [{:keys [n]}] [(ops/assign :n (inc n))])))))

   "events to a finished session are dropped"
   #(statechart {}
      (state {:id :a}
        (on-entry {} (Send {:event :t :delay 1000}))
        (transition {:event :end :target :z}))
      (final {:id :z}))})

(def ^:private scenarios
  (:scenarios (json/read-str (slurp (io/resource "storage_scenarios.json")) :key-fn keyword)))

(defn- observed [wmem wanted]
  (let [data (::wmdm/data-model wmem)]
    (cond-> {:running (not (false? (::sc/running? wmem)))}
      (:states wanted) (assoc :states (sort (map name (::sc/configuration wmem))))
      (:data wanted) (assoc :data (select-keys data (keys (:data wanted)))))))

(defn- play [ds {:keys [name steps]}]
  (let [begin 1000000
        clock (atom begin)]
    (doseq [[number step] (map-indexed vector steps)
            :let [[op arg] (first step)
                  ;; A new process for every step.
                  store (sql/new-store {:datasource ds :now-ms (fn [] @clock)})
                  env   (sql/new-env store)]]
      (sql/register! env ::ticker ticker)
      (sql/register! env ::chart ((charts name)))
      (testing (str name ", step " number " " step)
        (case op
          :start (sql/start! env ::chart {:session-id arg})
          (:send :queue) (sql/send! env (first arg) (keyword (second arg)))
          (:sleep :advance) (swap! clock + arg)
          :expect (doseq [[session wanted] arg
                          :let [;; This library leaves all states when a session ends.
                                wanted (merge {:running true}
                                         (cond-> wanted (false? (:running wanted)) (assoc :states [])))]]
                    (is (= wanted (observed (sql/working-memory env (clojure.core/name session)) wanted))))
          :dead (is (= arg (mapv (fn [{:keys [session-id event attempts]}]
                                   [session-id (clojure.core/name (:name event)) attempts])
                             (sql/dead-letters store))))
          :next_due (is (= arg (some-> (sql/next-due store) (- begin)))))
        (when (#{:start :send :advance} op)
          (sql/tick! env))))))

(deftest every-scenario
  (is (= 8 (count scenarios)))
  (is (= (set (keys charts)) (set (map :name scenarios))))
  (doseq [scenario scenarios]
    (on-each-db [ds]
      (play ds scenario))))
