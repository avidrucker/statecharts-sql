# What went wrong

Mistakes made while working on this repo, oldest first. Each entry says what happened, what it caused, how
it was caught, how it was fixed, and what prevents it. A mistake gets its entry on the day it is found
(tracked in avidrucker/cross-repo-experiments#8).

To add one, copy the template at the end and give it the next number.

## WWG-1: The database speedup missed the async engines (2026-12-23)

- **What happened:** to skip waiting for delayed events in the "W3C charts with their sessions in a
  database" step (PR #7), `test-irp/avidrucker/irp_main.clj` replaced the IRP runner's `next-due-ms` with a
  query on `statechart_events`. But only the sync processor's env has the SQL store. The three async flavors
  use `simple-async`, which keeps the library's in-memory queue. For them the query found nothing, and they
  went on waiting in real time.
- **Effect:** the step went from 80 s to 66 s instead of to 23 s. Results were unchanged (164 of 164 on
  each database), so nothing was wrong, only slow.
- **How it was caught:** the per-namespace times in the CI log. IRP 210 still took 6.08 s, its full real-time
  wait in all four flavors.
- **Fix:** the replacement asks the database only when the queue is the store, and otherwise calls the
  runner's own `next-due-ms`. The step then took 23 s.
- **Prevention:** rule 1 below.

## Rules these entries suggest

1. **When a harness swaps one component (store, env, queue), find every path that uses the component it
   replaces.** Here that means the sync and async flavors. Check each path, then measure that the change took
   effect in all of them. (WWG-1)

## Template

```
## WWG-N: <what went wrong, in a few words> (<date>)

- **What happened:**
- **Effect:**
- **How it was caught:**
- **Fix:**
- **Prevention:** <a rule above, a new rule, or why none is needed>
```
