# e2b-embed

Fork of [e2b-dev/runtime](https://github.com/e2b-dev/runtime) for running the Embed
stack (API + orchestrator + Firecracker sandboxes) on more than one host without
Nomad or Kubernetes.

## Branch layout

- `embed` (default) -- upstream `main` plus the local commits below. It is rebased
  onto upstream whenever upstream moves, so history above upstream is rewritten
  on purpose.
- `deploy/*` -- the exact tree a deployed image was built from, kept for
  reproducibility even when it is far behind upstream.

## Local commits

1. `ci(embed): remove upstream workflows in this fork` -- the upstream workflows
   need secrets this fork does not have.
2. `docs(embed): fork notes` -- this file.
3. `feat(api): static orchestrator discovery` -- adds a `static` service discovery
   provider: a comma-separated list of orchestrator hosts for deployments where
   one orchestrator runs per host and nothing enumerates them. The build plane
   reads the same list, and a node that does not report the template-manager role
   is never picked for builds.

   The existing switch that makes the local registry own orchestrators stays off
   for `static`: it also turns the refresh loop off, which would register nodes
   from cluster instances with an empty node ID, and two nodes then overwrite
   each other.

Edits to upstream files live in commit 3 only; new files go in their own commit so
a rebase conflict is easy to attribute.

## Syncing

```
git fetch upstream main
git rebase upstream/main
git push --force-with-lease origin embed
```
