# Releasing

Three modules from one repository, each released by a tag on main and its
notes in [CHANGES.md](CHANGES.md): `braid.services/saga`, tagged `vX.Y.Z`,
`braid.services/saga/postgres`, tagged `postgres/vX.Y.Z`, and
`braid.services/saga/sqlite`, tagged `sqlite/vX.Y.Z`. Their `integration`
modules hold the tests of the two stores and are never tagged. What is said
below of `postgres` is so of `sqlite`, its own name in place of it. No
script: each step below is one command or one check.

Before 1.0, a release that breaks the API or a name that travels (the
metadata keys, a store's schema or `postgres`'s advisory lock) is a minor one
(v0.N.0), and its notes say how to move; one that breaks neither is a
patch (v0.N.M). `postgres` is released with each saga release that
changes `Store` or `Record`, and requires that release.

## Before the tag

1. **The notes.** CHANGES.md's section for the release, its heading the
   version and the date, says what broke and how to move, what was added,
   and what was fixed, of every module. Pushed to main first, so that the
   checks below run on the commit to tag.
2. **proc is a release.** `go.mod` requires a tagged version of
   braid.services/proc, not a commit of its main.
3. **The slow checks** pass on the commit to tag, each dispatched with
   `gh workflow run <file> --ref main`:
   - `nightly.yml`: the suite 25 times on 1, 2, 4 and 8 CPUs, FuzzEngines
     for 45 minutes, and `scripts/bugs.sh fuzz`, in which the corpus,
     replayed, or else the fuzzer within 45 minutes, finds each bug of the
     script's list that the fuzzer is to find, each in a job of its own;
   - `mutation.yml`: both mutation passes over the package, with no
     survivor unexplained.
4. **The import paths are served.** From a clean module outside the
   repository, `GOPROXY=direct go list -m braid.services/saga@main` and
   `GOPROXY=direct go list -m braid.services/saga/postgres@main` resolve, and
   `braid.services/saga/sqlite@main` likewise.

## The tags

saga is tagged first, on the commit the checks ran on, which each run's
page names: main's head, or a change landed meanwhile and the checks it
touches run again.

```sh
git fetch origin
git tag -a vX.Y.Z -m vX.Y.Z <commit>
git push origin vX.Y.Z
```

Then `postgres`, when the release has one: `postgres/go.mod` requires
`braid.services/saga vX.Y.Z` and has no `replace`, `go mod tidy` run in
`postgres` and `postgres/integration`. That change is pushed to main, CI
passes on it, and it is tagged:

```sh
git tag -a postgres/vX.Y.Z -m postgres/vX.Y.Z <commit>
git push origin postgres/vX.Y.Z
```

`postgres/integration` keeps its `replace` of both modules, so its tests
build the store and the saga next to them. `postgres/go.mod` gets its
`replace braid.services/saga => ../` back only while main changes `Store`
or `Record` before the next release.

Never tag a version not meant to exist: the module proxy keeps every
version it has fetched, and deleting or moving the tag changes nothing
there. A release that was a mistake is retracted by the next one, with a
`retract` directive in `go.mod`.

## After the tags

- The GitHub releases, with the notes:
  `gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md`
  and likewise `postgres/vX.Y.Z` (`--verify-tag`, or a tag missing from
  origin is made from main), the file holding CHANGES.md's section with
  its links made absolute
  (`https://github.com/braid-services/saga/blob/vX.Y.Z/docs/DESIGN.md`): a
  release page resolves a relative one under `/releases`.
- The proxy fetches them, after which pkg.go.dev lists them:
  `GOPROXY=https://proxy.golang.org go list -m braid.services/saga@vX.Y.Z`
  and `braid.services/saga/postgres@vX.Y.Z`.
- The site, braid-services/site, gives the release: `src/modules.ts`'s
  `release` for saga names the version, in place of its `prerelease` at
  the first one, and the docs module requires it, so that the Sagas
  page's programs build against it. Pushing its main publishes
  braid.services.
