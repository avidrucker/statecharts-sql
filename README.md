# statecharts-sql

Keeps the sessions and timers of [fulcrologic/statecharts](https://github.com/fulcrologic/statecharts) in
**Postgres** or **SQLite**. Charts can then run for days and over restarts, with one worker process or many.

That library leaves storage to you, through its `WorkingMemoryStore` and `EventQueue` protocols. This one implements
both. Clojure on the JVM only.

## Use

```clojure
;; deps.edn
io.github.avidrucker/statecharts-sql {:git/sha "..."}
;; and the driver that you need
org.postgresql/postgresql {:mvn/version "42.7.4"}
org.xerial/sqlite-jdbc    {:mvn/version "3.47.1.0"}
```

```clojure
(require '[avidrucker.statecharts-sql :as sql]
         '[next.jdbc :as jdbc])

(def store (sql/new-store {:datasource (jdbc/get-datasource "jdbc:sqlite:orders.db")}))
(def env (sql/new-env store))

(sql/register! env ::order order-chart)
(sql/start! env ::order {:session-id "order-1" :data {:total 42}})
(sql/send! env "order-1" :paid)

;; In every worker: deliver what is due, again and again.
(while true
  (try (sql/tick! env) (catch java.sql.SQLException e (log/error e "Database trouble")))
  (Thread/sleep 200))
```

`new-store` creates its tables if they are missing. With Postgres, give it a pooled `DataSource`.

## What you can rely on

- **A delivery is one transaction.** A crash loses nothing, and repeats nothing that is in the database. Work outside
  the database, such as an HTTP request in a script, may be repeated.
- **A session's events are delivered one at a time and in order**, whichever workers take them. Postgres workers pass over
  a session that another one is busy with. With SQLite, workers take turns.
- **A failing event is tried 5 times**, after 1, 2, 4 and 8 seconds, while the later events of its session wait. Then it
  moves to `sql/dead-letters` and the session goes on.

An exception in a script is no failed delivery: the chart gets `:error.execution`. A delivery fails if, for example, the
new data can't be stored.

## What your charts need

- **Ids.** Give every state and `history` an `:id`, and every `invoke` an `:idlocation`. Without one, the library makes up an
  id when the chart is built, and another process makes up another. `sql/register!` refuses such charts.
- **`:idlocation` rather than `:id` for an `invoke`.** An `:id` is also the session id of the child chart, so only one
  session at a time could have that child.
- **Plain data.** Data is stored as EDN. Functions, atoms or Java objects are refused when they are saved, because the
  session could not be read again. Exceptions are stored as a map of `:class`, `:message` and `:data`. For other types,
  pass your own `:freeze` and `:thaw` to `new-store`.
- **Short scripts.** A delivery holds its transaction open.
- **The synchronous processor.** The async one doesn't work here, because a transaction belongs to one thread.

Use `sql/start!` rather than `simple/start!`: it runs in one transaction, and refuses an id that is taken. Sessions stay in
the database after they end, until you call `sql/remove-session!`.

## Tests

```
clojure -M:test
```

They need Postgres at `localhost:5432` or `DATABASE_URL`, and skip it if it isn't there. CI also runs the library's W3C
charts with their sessions in both databases. `test/resources/storage_scenarios.json` is shared with
[statecharts-py](https://github.com/avidrucker/statecharts-py) and
[statecharts-rs](https://github.com/avidrucker/statecharts-rs): all three have to pass it.

### Mutation testing

```
REQUIRE_POSTGRES=1 bb script/mutate.clj
```

This plants one small bug at a time in the library and checks that a test fails. The same code always gives the same
205 bugs, in the same order. `--sample 20 --seed 7` tests a seeded sample and `--shard 2/4` a fixed part.
The bugs that no test catches yet are listed in `script/mutation-baseline.txt`, and a run reports any that are new.
It takes about an hour on four cores. The "mutation testing" workflow runs the same thing on GitHub, but only when
started by hand.

For now this depends on [a fork](https://github.com/avidrucker/statecharts) of the library, with bug fixes that the
released version doesn't have.
