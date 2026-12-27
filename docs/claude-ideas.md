# Claude's ideas

Ideas that Claude, the AI assistant, has proposed while working on this repo. Each one names the entries in
`docs/what-went-wrong.md` it came from.

**None of these is a rule.** Claude wrote them without Avi's approval, so nobody follows them as rules,
Claude included. An idea becomes a rule only when Avi approves it; it then moves into the project's rules and
its entry here says where. Avi's decisions are tracked in avidrucker/cross-repo-experiments#8.

To add one, give it the next number and the what-went-wrong entries behind it. Don't reword an existing idea:
if one turns out wrong or ineffective, add a new one and say so to Avi.

## Ideas (proposed, none approved)

1. **When a harness swaps one component (store, env, queue), find every path that uses the component it
   replaces.** Here that means the sync and async flavors. Check each path, then measure that the change took
   effect in all of them. (WWG-1)
