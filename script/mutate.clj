#!/usr/bin/env bb
;; Mutation testing: plant one small bug at a time in the source and check that a test fails.
;;
;; Repeatable: the same code always gives the same bugs, in the same order, and each one is
;; tested with the same command. Nothing is random unless you ask for a sample, which is
;; picked with a seed.
;;
;;   bb script/mutate.clj                       every bug, compared with the baseline
;;   bb script/mutate.clj --files impl.cljc     only files whose path contains this
;;   bb script/mutate.clj --sample 50 --seed 7
;;   bb script/mutate.clj --list                just list the bugs
;;   bb script/mutate.clj --update-baseline     a full run that accepts the current survivors
;;   bb script/mutate.clj -j 4                  this many at a time (default: the CPU count)
;;   bb script/mutate.clj --shard 2/8           every 8th bug, starting with the 2nd: the same
;;                                              part every time, to split a run between machines
;;   bb script/mutate.clj --out survivors.txt   also write this run's survivors to a file
;;
;; script/mutate.edn says which files to change and which command runs the tests; that
;; command must exit with 0 when every test passes. A bug "survives" when the tests still
;; pass with it. script/mutation-baseline.txt lists the survivors of the last full run, named
;; by file, kind, the code before and after, and which occurrence of that change in the file
;; it is, so moving code elsewhere doesn't rename them. A run prints new survivors and ones
;; now caught, and exits with 3 if there are new ones (2 if the tests fail without any bug).
(ns mutate
  (:require [babashka.fs :as fs]
            [babashka.process :as p]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [rewrite-clj.node :as n]
            [rewrite-clj.parser :as parser]))

(def root (str (fs/parent (fs/parent (fs/absolutize *file*)))))
(def config (edn/read-string (slurp (str (fs/path root "script" "mutate.edn")))))
(def baseline-file (str (fs/path root "script" "mutation-baseline.txt")))

(def swaps
  {'= 'not=, 'not= '=, '< '<=, '<= '<, '> '>=, '>= '>, 'and 'or, 'or 'and, '+ '-, '- '+,
   'inc 'dec, 'dec 'inc, 'some? 'nil?, 'nil? 'some?, 'empty? 'seq, 'seq 'empty?,
   'first 'last, 'filter 'remove, 'remove 'filter, 'filterv '(comp vec remove), 'when 'when-not,
   'when-not 'when, 'if 'if-not, 'if-not 'if, 'true? 'false?, 'false? 'true?, 'every? 'not-any?,
   'max 'min, 'min 'max})

(def skip-heads
  "Forms whose insides are not code to mutate, or only change logs and specs."
  #{'ns 'comment 'declare 'defmacro 'quote 'log/debug 'log/info 'log/warn 'log/error 'log/trace
    'log/spy 'log/debugf 'log/infof 'log/warnf 'log/errorf 'ex-info 's/def 's/fdef 'gen/fmap})

(defn- value [node] (when (= :token (n/tag node)) (try (n/sexpr node) (catch Exception _ nil))))
(defn- sym [node] (let [v (value node)] (when (symbol? v) v)))
(defn- code [node]
  (when (n/inner? node)
    (remove #(#{:whitespace :newline :comma :comment :uneval} (n/tag %)) (n/children node))))

(defn- offsets
  "A function from [row col] (1-based) to the offset in s."
  [s]
  (let [starts (vec (cons 0 (keep-indexed (fn [i c] (when (= c \newline) (inc i))) s)))]
    (fn [[row col]] (+ (starts (dec row)) (dec col)))))

(defn- span [off node]
  (let [{:keys [row col end-row end-col]} (meta node)]
    [(off [row col]) (off [end-row end-col])]))

(defn- changes
  "Each [kind node-to-replace replacement-text] for a list node."
  [node]
  (let [[h & args] (code node)
        head (some-> h sym)]
    (concat
      (when (and head (contains? swaps head) (seq args)
                 (not (and (#{'first 'seq 'empty? 'some? 'nil?} head) (not= 1 (count args)))))
        [[(str head " -> " (swaps head)) h (str (swaps head))]])
      (when (and (#{'if 'when 'if-not 'when-not} head) (seq args))
        [["condition true" (first args) "true"]])
      (when (and (= 'not head) (= 1 (count args)))
        [["drop not" node (n/string (first args))]])
      (when (and head (str/ends-with? (name head) "!") (not (str/starts-with? (name head) "def"))
                 (not= 'volatile! head))
        [["drop call" node "nil"]])
      (when (and (#{'assoc 'dissoc 'update 'disj 'conj 'merge} head) (>= (count args) 2))
        [[(str "drop " head) node (n/string (first args))]])
      (when (and (#{'sort 'sort-by 'distinct 'reverse 'vec} head) (seq args))
        [[(str "drop " head) node (n/string (last args))]]))))

(defn- literal-changes [node]
  (let [v (value node)]
    (cond (true? v) [["true -> false" node "false"]]
          (false? v) [["false -> true" node "true"]]
          (and (int? v) (not (neg? v))) [["number + 1" node (str (inc v))]])))

(defn- walk
  "Calls f on every node that may be mutated, skipping specs, logs and namespaces."
  ([node f] (walk node nil f))
  ([node parent f]
  (let [kids (code node)
        head (some-> (first kids) sym)]
    (when-not (or (contains? skip-heads head)
                  (= :uneval (n/tag node))
                  ;; guardrails specs: [arg-specs => ret-spec]
                  (and (= :vector (n/tag node)) (some #(= '=> (sym %)) kids)))
      (f node parent)
      (doseq [k (if (#{'>defn '>defn- 'defn 'defn- 'fn} head) (rest kids) kids)]
        (walk k node f))))))

(defn- squash [s] (let [s (str/join " " (str/split (str/trim s) #"\s+"))] (subs s 0 (min 80 (count s)))))

(defn mutants-of [rel]
  (let [s (slurp (str (fs/path root rel)))
        off (offsets s)
        found (volatile! [])
        _ (walk (parser/parse-string-all s)
                (fn [node parent]
                  (doseq [[kind target text] (concat (when (= :list (n/tag node)) (changes node))
                                                     (literal-changes node))]
                    ;; Named by the whole form for a list, so a swapped head says where it is.
                    (let [[a b] (span off target)
                          context (cond (= :list (n/tag node)) node
                                        (and parent (meta parent) (not= :forms (n/tag parent))) parent
                                        :else target)
                          [na nb] (span off context)]
                      (vswap! found conj [kind a b text na nb])))))
        seen (volatile! {})]
    (for [[kind a b text na nb] (sort-by (fn [[kind a b]] [a (- b) kind]) (distinct @found))
          :let [source (str (subs s 0 a) text (subs s b))
                short (str (squash (subs s na nb)) " -> "
                           (squash (subs source na (+ nb (- (count text) (- b a))))))
                k [kind short]
                _ (vswap! seen update k (fnil inc 0))]]
      {:key (str rel " " kind " #" (get @seen k) ": " short)
       :file rel
       :source source})))

(defn all-mutants [only]
  (->> (:sources config)
       (mapcat #(map str (sort (fs/glob root %))))
       (map #(str (fs/relativize root %)))
       distinct
       (filter #(or (empty? only) (some (fn [o] (str/includes? % o)) only)))
       (mapcat mutants-of)
       vec))

(defn- run-tests [dir timeout-ms]
  (let [proc (p/process {:dir dir :out :string :err :string :cmd (:test-command config)})
        result (deref proc timeout-ms ::timeout)]
    (if (= ::timeout result)
      (do (p/destroy-tree proc) :timeout)
      (:exit result))))

(defn- copy-repo []
  (let [d (str (fs/path (fs/create-temp-dir {:prefix "mutate"}) "repo"))
        skip (into #{".git" ".cpcache" "target" ".shadow-cljs" "node_modules" ".clj-kondo" ".lsp"}
                   (:ignore config))]
    (fs/create-dirs d)
    (doseq [f (fs/list-dir root) :when (not (skip (str (fs/file-name f))))]
      (if (fs/directory? f)
        (fs/copy-tree f (fs/path d (fs/file-name f)))
        (fs/copy f (fs/path d (fs/file-name f)))))
    d))

(defn- parse-args [args]
  (loop [[a & more] args opts {:files [] :seed 1216 :jobs (.availableProcessors (Runtime/getRuntime))}]
    (case a
      nil opts
      "--files" (let [[fs* rest*] (split-with #(not (str/starts-with? % "-")) more)]
                  (recur rest* (update opts :files into fs*)))
      "--sample" (recur (rest more) (assoc opts :sample (parse-long (first more))))
      "--seed" (recur (rest more) (assoc opts :seed (parse-long (first more))))
      ("-j" "--jobs") (recur (rest more) (assoc opts :jobs (parse-long (first more))))
      "--list" (recur more (assoc opts :list true))
      "--shard" (let [[k n] (map parse-long (str/split (first more) #"/"))]
                  (recur (rest more) (assoc opts :shard [k n])))
      "--out" (recur (rest more) (assoc opts :out (first more)))
      "--update-baseline" (recur more (assoc opts :update true))
      (do (println "Unknown option:" a) (System/exit 2)))))

(defn- sample [ms n seed]
  (let [r (java.util.Random. seed)
        shuffled (let [a (java.util.ArrayList. ^java.util.Collection ms)]
                   (java.util.Collections/shuffle a r) (vec a))]
    (sort-by :key (take n shuffled))))

(defn -main [& args]
  (let [{:keys [files list update jobs seed] :as opts} (parse-args args)
        ms (cond->> (all-mutants files)
             (:sample opts) (#(sample % (:sample opts) seed))
             (:shard opts) (#(let [[k n] (:shard opts)] (vec (take-nth n (drop (dec k) %))))))]
    (when list
      (doseq [m ms] (println (:key m)))
      (binding [*out* *err*] (println (count ms) "bugs"))
      (System/exit 0))
    (when (and update (or (seq files) (:sample opts) (:shard opts)))
      (println "The baseline is only updated by a full run.") (System/exit 2))
    (let [dirs (vec (repeatedly jobs copy-repo))
          start (System/currentTimeMillis)
          _ (when-not (= 0 (run-tests (first dirs) (* 30 60 1000)))
              (println "The tests fail without any planted bug; fix that first. The command is:"
                       (str/join " " (:test-command config)))
              (System/exit 2))
          timeout (+ 10000 (* 3 (- (System/currentTimeMillis) start)))
          _ (binding [*out* *err*]
              (println (count ms) "bugs," jobs "at a time," (quot timeout 1000) "s each at most"))
          queue (java.util.concurrent.LinkedBlockingQueue. ^java.util.Collection dirs)
          done (atom 0)
          results (->> ms
                       (pmap (fn [{:keys [key file source]}]
                               (let [d (.take queue)
                                     path (str (fs/path d file))
                                     original (slurp path)]
                                 (try
                                   (spit path source)
                                   (let [r (run-tests d timeout)]
                                     (when (zero? (mod (swap! done inc) 25))
                                       (binding [*out* *err*] (println " " @done "/" (count ms))))
                                     [key r])
                                   (finally (spit path original) (.put queue d))))))
                       (into {}))
          survivors (sort (keep (fn [[k r]] (when (= 0 r) k)) results))
          caught (- (count ms) (count survivors))
          old (if (fs/exists? baseline-file)
                (set (remove #(or (str/blank? %) (str/starts-with? % "#")) (str/split-lines (slurp baseline-file))))
                #{})
          new (remove old survivors)
          fixed (sort (filter #(and (contains? results %) (not= 0 (results %))) old))]
      (doseq [d dirs] (fs/delete-tree (fs/parent d)))
      (when-let [out (:out opts)] (spit out (str/join (map #(str % "\n") survivors))))
      (println (format "\n%d of %d bugs caught (%.1f%%), %d of them by a timeout" caught (count ms)
                       (/ (* 100.0 caught) (max 1 (count ms))) (count (filter #{:timeout} (vals results)))))
      (doseq [[title ks] [["New survivors" new] ["Now caught" fixed]] :when (seq ks)]
        (println (str "\n" title " (" (count ks) "):"))
        (doseq [k ks] (println " " k)))
      (when update
        (spit baseline-file (str "# Bugs that no test catches, from: bb script/mutate.clj --update-baseline\n"
                                 (str/join (map #(str % "\n") survivors))))
        (println "\nWrote" (count survivors) "survivors to script/mutation-baseline.txt")
        (shutdown-agents) (System/exit 0))
      (shutdown-agents)
      (System/exit (if (seq new) 3 0)))))

(when (= *file* (System/getProperty "babashka.file"))
  (apply -main *command-line-args*))
