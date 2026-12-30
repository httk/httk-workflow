# Sealing jobs, workspaces, and projects

A **seal** is a signed record of what one level of the workflow tree contained
at a moment in time. After a payload is sealed, verifying the seal reports any
change to a covered byte as a discrepancy, and the protocol refuses operations
that would silently invalidate the seal.

Sealing answers one practical question: has this finished result been changed
since it succeeded? It is not encryption and not access control. A seal is
public and detached: anyone can read the payload, and anyone with the signing
key can re-seal it. What a seal provides is detection.

## The three levels

Each level records the level below it, so a project seal pins whole payloads
transitively without re-hashing them.

### Job seal

A job seal records the file hashes of one payload (SHA-256 and SHAKE256),
plus each file's owner execute bit so a runner cannot quietly be made runnable
or unrunnable. It lives
in the job's own directory at `<payload>/.httk-job/seal.json`, so it moves with
the job directory. It names only the job (its id and key), never the workspace
or placement that held it.

It covers the payload's own files but not `attempts/`, `logs/`, `.httk-job/`
and the owner's `state.json`, which change as the job moves without breaking
the seal. The seal never covers itself. `httk job verify JOB` checks a
job's seal against its directory alone, and `JOB` may be a payload directory
outside any workspace.

The authority is the job's `state.json`, which records the SHA-256 of the seal
document the manager wrote: a seal document a job planted itself proves
nothing. A job seal is never rebuilt or re-signed in place: `httk project
upgrade` may only append signature layers after its bytes (see [Signature layers and `httk project
upgrade`](#signature-layers-and-httk-project-upgrade)); every digest of a seal,
here and below, is of its *base* bytes, the document as first written, which
layers never change.

### Workspace seal

A workspace seal records the digests (`seal_sha256` and `seal_shake256`) of
every job seal's base bytes, or `null` for a job without one, which `workspace seal` lists as unsealed. It lives at
`.httk-workspace/seal.json`. Each record names its job by key, id and
placement. `httk workspace verify` lists every job that drifted since the
snapshot and exits `1` on any drift: `missing_job` (no job of the recorded key),
`misplaced` (the job is not at its recorded placement), `unsealed` (a job the
seal does not record), `missing` (the job lost its seal) and `mismatch` (its
seal changed).

### Project seal

A project seal records the project's loose files and the digest of every
registered *member*'s seal. It lives at `httk_project/seal.json`. The project
level (seal, manifest, repair, verify) belongs to *httk-core*.

A workflow workspace is a project member, recorded in
`httk_project/members.json`. It is registered when the workspace is created,
unregistered when it is deleted or forgotten, and its path is followed when it
moves. *httk-workflow* teaches core's verbs how to seal, exclude, verify and
check it. Every member must be sealed before the project can be.

### Signatures and verification

`httk project seal | unseal | verify | check | repair | manifest` are core
commands; this guide describes what a workflow workspace contributes to them.
The signature covers a domain-separated digest of the document body, the same
way a signed project manifest is signed, so a seal digest cannot be replayed as
a manifest or any other httk artifact. Verification answers two independent
questions: does the seal still describe this tree, and was it made by a key
this project trusts?

Seals are written as `httk-seal` format version 2: the body names its signers
(`signers`, role and public key of each) and is digested with SHAKE256
(`body_shake256`), so a signature can be neither added nor removed without
breaking the seal, and a key may be Ed25519 or the post-quantum composite
`mldsa87-ed448-shake256`. Version 1 seals (SHA-256 body digest, signers listed
only beside the body) are still read and verified unchanged; see [Signature
layers and `httk project upgrade`](#signature-layers-and-httk-project-upgrade)
for how an older seal takes signatures by current keys. A seal with no signing
key that resolves is written unsigned, with an empty `signers` list.

## Auto-sealing succeeded jobs

By default a manager seals each job as part of committing its success. With no
resolvable key the seal is unsigned. A payload the job made unsealable (a FIFO,
a symlinked `.httk-job`) fails the job with `protocol_error` instead; an I/O
error leaves the commit to be retried.

A job's `seal_succeeded` member decides (copied from the package's
`[workflow.runner] seal_succeeded` at creation, or inherited from the parent by
a spawned child), and when it is unset two workspace application settings do:

- `seal.succeeded`: whether to seal succeeded jobs. Default on; set it to
  `false` (also `0`, `no`, `off`) to turn it off. A succeeded job without a seal
  records that sealing was disabled.
- `seal.keys`: the comma-separated key refs to sign with. Default
  `project,identity`.

```console
httk workspace set -w default seal.succeeded=false
httk workspace set -w default seal.keys=project,identity
```

## Key refs

A seal is signed by one or more keys, each named by a *ref*:

| Ref | Signs with |
| --- | --- |
| `project` | the project's own signing seed, discovered from the tree |
| `identity` | the default operator identity's default key |
| `identity:<selector>` | one key of an identity's key ring: `SHORT` (its default key), `SHORT#ALGORITHM` or `SHORT#sha256:HEX` (see {external+httk-core:doc}`identity`) |
| a path | a seed file (a base64 Ed25519 seed, or an `ALGORITHM:BASE64` key) |

The `--keys REFS` option on `workspace seal` and `project seal` overrides the
setting (or the project's `seal_keys` member) for that call; `job seal` uses
the setting. A `project` or `identity` ref with no key here at all (no
project, no project seed on this machine, no configured identity) is a missing
role, and the others still sign. Without a `seal.keys` setting (and for the
tree of `httk collect`), the default `project,identity` below an httk v1
project (`ht.project`) is no error either: each ref the legacy project stops is
a missing role, with a warning naming `httk project import-v1`; refs you name
(`--keys`, `seal.keys`) fail there. Any other ref that cannot sign is never
skipped silently: an explicit `identity:<selector>` that is malformed, selects
no key or several, or names a verify-only key, a seed file that is absent or
unreadable, a key whose algorithm cannot sign on this installation, a key
designated twice (a project key signing as an identity, say) and a project key
that is no longer the project's pin all refuse `workspace seal`, `job seal` (the
request is dropped with the reason), a move's release record and `httk
collect`'s id ledger with an error naming the ref, rather than signing with
fewer keys than asked. The keys are checked again immediately before they
sign, all of them in one check, so keys resolved before a `httk project rekey`
never sign afterwards.
Only a manager sealing a succeeded job, which it never fails for a key reason,
leaves such a key out, with a warning, and seals unsigned when none is left.
`httk workspace set seal.keys=...` stores each identity selector
pinned to its key: `identity:SHORT#ALGORITHM` and a fingerprint prefix are
stored as `identity:SHORT#sha256:<fingerprint>` (a bare `identity:SHORT` keeps
following the default key), and a selector that selects no key or several is
refused.

A job seal is at most 32 MiB and a release record at most 1 MiB, the sizes
every reader accepts: a larger one is refused before anything is written.

## What a seal refuses

- **Succeeded job:** the protocol never changes a succeeded job, sealed or not,
  until `httk job unseal` releases it (recording the release and removing the
  seal document); only then does `job delete` apply. `job seal` seals a
  succeeded job that has none. Both are requests applied by the job's owner.
  The one sanctioned change is moving a file out to a new job (see
  [Release records](#release-records)).
- **Embedded workflows:** a job created with `job new --embed-workflow` embeds its
  workflow in `<payload>/workflow/`, an ordinary payload member, so the seal
  covers the embedded tree (and `job verify` detects a modified tree) as it does
  `data/`. Unlocking such a job lifts the seal like any other.
- **Unlocked jobs:** a job in debug mode (`httk job unlock`, see
  {doc}`/restarting_jobs`) is the exception. A succeeded unlocked job is not
  sealed (its `seal` is `{"disabled": true}`) and `job seal` refuses it; it may
  be revived by `continue`, `restart` or `override_step`, and `job delete`
  needs no `unseal`. A succeeded job with a live seal must be unsealed before
  it can be unlocked. The runner copy of an unlocked job (`workflow/` at the top
  of the payload) is an ordinary payload member, so a seal would cover it; an
  unlocked job is never sealed, so this matters only for the documented layout.
- **Sealed workspace or project:** modifying CLI commands (job creation,
  requests, deletion, eject, adopt, transfer, installs) are refused until it is
  unsealed; managers and jobs do not check it. A workspace cannot be unsealed
  while its project is sealed.

These still work unchanged:

- every read-only command (`status`, `show`, `log`, `why`, `verify`);
- `gc`, `workspace check` and `workspace repair`;
- `postprocess`, which writes outside the payload. A sealed job can be
  postprocessed; the output is excluded from the job seal and, when it lives in
  the project tree, from the project seal too;
- moving a job out of an unsealed workspace. The seal travels inside the
  payload, so a job sealed here arrives exactly as sealed, and verifiable, on
  the destination machine.

## Release records

A file too large to copy, such as a trajectory, is handed to a later job by
moving it: `httk job new --input-move-from-job NAME=PATH` (or
`new_job(..., move_inputs=...)`) renames PATH, inside a succeeded job of the
same workspace, into the new job. The job seal's base bytes never change,
since `state.json`, workspace and project seals bind their digest. Instead, before the file moves,
the move creates one *release record* for the released path in
`<payload>/.httk-job/releases/`, named by the SHA-256 of the payload-relative
path (`<64 hex>.json`):

```json
{"format": "httk-job-release", "version": 2,
 "body": {"format": "httk-job-release", "version": 2, "kind": "release",
          "amends": "<the job seal's body_shake256>",
          "path": "run/traj.dat", "size": 1099511627776, "sha256": "<64 hex>",
          "shake256": "<128 hex>",
          "released_to": {"job_key": "md--<uuid>", "path": "files/trajectory.dat"},
          "signers": [{"role": "project", "key": "mldsa87-ed448-shake256:..."}],
          "at": "2026-10-21T12:00:00.000000Z"},
 "body_shake256": "<128 hex>",
 "signatures": [{"role": "project", "key": "mldsa87-ed448-shake256:...", "fingerprint": "sha256:<64 hex>",
                 "signature": "<base64>"}]}
```

`amends` is the seal's body digest of its own version (`body_sha256` of a
version 1 seal, which a version 2 record may amend), and `shake256` is present
when the seal records it. Version 1 records stay readable.

The record is created exclusively, so it is also the claim: a second move of
the same file finds it and is refused. Each record is its own signed body,
signed with the workspace's `seal.keys` exactly as a seal is. Its `kind` keeps
a release body from ever passing for a seal body. Verifying a job seal accepts
a missing sealed file only while a valid record covers it: the record's body
digest matches, its `amends` is the seal's body digest of the seal's own
version (`body_sha256` of a version 1 seal, `body_shake256` of a version 2
one), its `sha256`, `size` and (against a version 2 seal) `shake256` are the
ones the seal records for the path, and every signature it carries verifies.
A record amending a signed seal must also carry a signature by an
*authorizing* key, a key that signed the seal: one the seal binds in its
`signers` (version 2), or, for a version 1 seal, one whose signature on the
seal verifies. When some signer of the seal is trusted (a trust anchor of an
algorithm the project's `accepted_signature_algorithms` policy accepts), only
the trusted signers authorize, so neither a signer appended to a version 1
signature list nor one of a refused algorithm can excuse a missing file of a
trusted seal; when none is trusted, every signer authorizes, and the verdict
stays `valid_unknown_key`. A seal trusted through a signature layer is
authorized by its trusted signers, in its base and in its layers alike; a layer
signer never authorizes for a seal that is not trusted, so a layer appended to
an untrusted seal excuses nothing. This rule is *httk-core*'s
`release_authorities`, shared by verification, `httk collect` and moves. A
record's own signature counts whether it is in the record's base or in a layer
of it. Other signatures on the record (cosigners) may be by
any key, but must verify like the authorizing one. A seal signer of an
algorithm this *httk* does not know is never trusted, but authorizes by its
exact key text, so a record it signed is not refused: like any record with a
signature that cannot be checked here, it only makes the verdict
`unverifiable`. For a job a workspace manages, `workspace verify`, `job
verify` with a job selector, `httk collect`, a move and `httk project upgrade`
apply one snapshot of the anchors (by default the project's pinned keys and the
local identities), the policy and the revoked keys, all resolved from the
workspace's root, never from project metadata inside a payload (a project or
legacy marker there is never read, so it can neither hide a revocation nor
change the verdict); a payload directory named by path, possibly free-standing,
is verified under its nearest project's. A key that project revoked (`httk
project rekey --revoke`) is never an anchor, even while a local identity's key
ring holds it or it is named with `--trusted-key`, and never authorizes a
record, also not as a signer of an untrusted seal. A move out of a job with a
signed seal (its base signed: a layer on an unsigned seal does not make it
signed, nor give it a release authority) is
therefore refused while `seal.keys` resolves no such key that can sign here;
after a rekey, run `httk project upgrade` first, so the new key countersigns
the seal, or name the old key (`identity:<short>#sha256:<fingerprint>`). A
record carrying a signature this installation cannot check, in its base or in
a layer, makes the job's verdict `unverifiable` only when no authorized
signature of it verified; `httk collect` and moves decide by the same
verdict. `httk collect` uses such a record by its digests, with a
warning. A record amending an unsigned seal may be
unsigned. Verification opens only the records
of the sealed files that are missing, never lists the directory, so nothing
else placed there affects it. A missing file without such a record is still
`missing`, and a record whose file is present covers nothing.
Workspace and project seals stay valid, because the job seal is unchanged.
Resealing a job keeps its release records as history; they amend the old seal
and are ignored against the new one.

The move is refused unless PATH is a regular file of the payload (not a
symlink, `job.json`, `state.json`, `workflow/` or anything below `attempts/`,
`logs/` or `.httk-job/`) on the same filesystem as the workspace, so the rename is
atomic, and unless a sealed job's seal is the one its `state.json` records and
records the file. The move checks the file's size, not its content, against
the seal: a same-size change made in place after sealing is caught at the
receiving job's collect, which records that input as lost. The new job's
`staged_files` takes the digest the seal records, so the file is never
re-hashed. The rename is verified by the file it landed. If the new job cannot
be created, the file is renamed back and its record withdrawn once the file is
seen back home; should that fail, the record is kept and the unfinished payload
is kept in the workspace's `.httk-workspace/tmp/` with a warning rather than
discarded. The same happens when the file vanishes from its job during the
move: the scratch is kept for the operator.

A crash between creating the record and the rename leaves a record whose file
is still in place. Such a record changes nothing, and the next move of the
file replaces it when the record is stale: the file is present, no job of the
workspace has the key the record names, and no other `job new` has a move of
the same file in flight (each move leaves a `moved-<hex>.json` marker in its
scratch directory before creating the record). Otherwise the move is refused
with a message naming the record file,
`<payload>/.httk-job/releases/<64 hex>.json`, and the job it names; that record
is safe to delete by hand when the file is present and that job does not
exist, together with any kept `.httk-workspace/tmp/*.submit.*` scratch
directory whose `moved-*.json` marker names that file. A scratch is kept only
while one of its markers names a file that landed in it; a marker whose file
never moved is dropped when the scratch is reconciled.

## Sealing and unsealing in order

Seals nest downward, so they are written bottom-up and removed top-down.

```console
# Seal: jobs, then the workspace, then the project.
httk job seal <JOB>...       # only succeeded jobs that have no seal yet
httk workspace seal
httk project seal

# Unseal: project first, which frees the workspaces, which free the jobs.
httk project unseal
httk workspace unseal
httk job unseal <JOB>...
```

`workspace seal` records every job's seal digest as it finds it and lists the
jobs without a seal; seal the succeeded ones with `job seal` first when they
should be covered. A succeeded unlocked job
can never be sealed, so it is always among the unsealed ones.

`job unseal`, `workspace unseal` and `project unseal` ask for confirmation,
which `--yes` skips. Without a terminal and without `--yes` they refuse
rather than block.

## Verifying

Each level verifies its own seals: `httk job verify JOB...` a job's seal,
`httk workspace verify [WORKSPACE...]` a workspace seal and the drift since it
(with `--deep`, every job seal it records too), and `httk project verify`
(*httk-core*) a project seal and every seal it references. A deep verification
follows a workspace seal's records only when they are well formed (otherwise the
workspace entry is `invalid` and no job is visited), each into the job of its
key that carries its recorded id at its recorded placement; a sealed job that
does not resolve so is reported as an `invalid` job entry with its
`missing_job` or `misplaced` discrepancy, never skipped:

```console
httk job verify silicon
httk job verify --json silicon
httk workspace verify --deep --trusted-key keys/collaborator.pub some/workspace
httk project verify
```

`job verify` and `workspace verify --deep` report as follows (plain
`workspace verify` prints its discrepancies and one verdict line, and exits 1 on
drift).

Text output is one line per entry, `<level> <subject> <verdict> <reason>`, with
indented `<kind> <path>` discrepancy lines under any failing entry, then a
final status line. The final word and exit code mirror a signed manifest's
verdicts:

| Every entry | Final line | Exit |
| --- | --- | --- |
| `valid_trusted` | `ok` | 0 |
| valid, but at least one `valid_unknown_key` | `UNTRUSTED` | 3 |
| none `invalid`, but at least one `unverifiable` | `UNVERIFIABLE` | 4 |
| any `invalid` | `FAILED` | 1 |

`--json` prints `{ "entries": [...], "ok": <no discrepancy or invalid>, "trusted":
<every signer is a trust anchor> }`.

Each entry's verdict is one of:

- `valid_trusted`: a signer is a pinned trust anchor;
- `valid_unknown_key`: the signature verifies but nothing pins the signer;
- `unverifiable`: the seal still describes the tree, but a signature uses an
  algorithm this installation cannot check (the composite algorithm needs a
  recent *cryptography* with an OpenSSL 3.5 backend), and no signature that can
  be checked makes it trusted. It is never valid; `httk collect` still uses
  such a seal by its digests, with a warning. A seal that a checkable signature
  makes trusted stays `valid_trusted`, its reason naming what was not counted;
- `invalid`: the seal no longer describes the tree, a signature does not
  verify, or the seal is not a well-formed seal of its subject: a job seal must
  be of kind `job` and name the job its `job.json` defines, a workspace seal of
  kind `workspace` must name the workspace and count the jobs it records
  without a seal, each of its records must carry the job id of its job key and
  a canonical placement, and each seal records every path or job once.

Each entry lists its verified signers as `signer: ALGORITHM FINGERPRINT` lines
(`signer_algorithms` in `--json`). By default the project's pinned keys and the
local identities' public keys are trusted, so a tree sealed by its own project
or identity verifies as `valid_trusted` without naming a key. `--trusted-key`
adds more, as an `ALGORITHM:BASE64` key, a `sha256:` fingerprint, or a `*.pub`
file. A project's `accepted_signature_algorithms` policy (`httk project
set-signature-policy`) applies everywhere trust anchors are used: a signer of
another algorithm counts as an unknown key.

### Uncompressed content digests

A job that compresses its outputs with
`compress_files(..., record_digests=True)` (as the VASP workflows do when they
finalize) leaves an `uncompressed.sha256` beside the compressed files: one
`<sha256>  <name>` line per file, in `sha256sum` format, giving the SHA-256 of
the *uncompressed* content of `<name>` (for `run/EIGENVAL.zst`, the line for
`EIGENVAL`). The manifest is an ordinary payload file, so the job seal covers
it; after decompressing a directory, `sha256sum -c uncompressed.sha256` checks
it.

The default verification checks stored bytes only: a decompressed or
re-compressed file is a `missing`, `extra` or `mismatch` discrepancy.
`httk job verify --content` (and `workspace verify --content`) additionally decompresses every existing form of
each file a sealed manifest names (`X` and `X.<ext>` for every registered
compression format) and checks each against the job's stated digest. A
manifest that itself changed since sealing is not used. The added discrepancy
kinds are `content_missing` (no form of the file is left), `content_mismatch`
(on each form that does not match; the file's ordinary discrepancies then
stay) and `invalid` (a sealed manifest that cannot be parsed). Only when every
existing form matches are the file's ordinary discrepancies (a changed or
added form, an absent one) replaced by one `reencoded` line, which is reported
but keeps the entry valid. A manifest that names both `X` (stored as `X.zst`)
and a file literally named `X.zst` (stored as `X.zst.zst`) gives a false
`content_mismatch` on `X.zst`, since that path is also taken as the plain form
of the entry `X.zst`; this errs on the safe side, and VASP finalization never
produces it. In that mode, bytes of a compressed container that
do not affect its decompressed content (headers, compression level) are not
vouched for, and the cost follows the decompressed size of the files.
`--content` implies `--deep` on `workspace verify`. `httk project verify` does
not take `--content`: run `workspace verify --content` on each workspace.

## Signature layers and `httk project upgrade`

Signed documents are never rebuilt to take signatures by newer keys (after
`httk identity rekey`, `httk project rekey`, or to add a post-quantum key to a
version 1 seal). `httk project upgrade` instead appends a *signature layer*
(*httk-core*'s `httk-layered` framing) to each document that a continuing
signer signed but whose current key has not: the project's pinned key, or an
identity's default key. A layer countersigns the exact bytes before it and adds
no claims. The original bytes stay the document's *base*, so its old
signatures keep verifying, and every binding of it is unchanged: the SHA-256 a
job's `state.json` records, a workspace seal's `seal_sha256` and
`seal_shake256`, a project seal's record of a workspace seal, an input move's
check of the origin's seal, and a release record's `amends` (a body digest)
all digest the base. *httk* releases that predate layers refuse a layered file
rather than misread it. The framing, the verification model, continuity and
the planner are *httk-core*'s; see *Signature layers* and *Upgrading signed
documents* in its {external+httk-core:doc}`sealing` guide.

```console
httk project upgrade --check   # report what is upgradeable or blocked; change nothing (exit 5 if any)
httk project upgrade           # add the layers
httk project upgrade WORKSPACE # a workspace outside any project, upgraded alone
```

Through its member handler, a workflow workspace contributes its workspace
seal and, for each job, the job seal and the release records effective against
it:

- The documents of a job are planned only when it is `succeeded` (not `away`
  or any other state, which are reported as skipped) and its `state.json` binds
  exactly its seal's base. Only a release record that validly amends that
  exact seal is layered; historical, stale or incomplete records are reported
  and left alone, as is a job seal that does not name its job or a workspace
  seal that does not name its workspace. A record that amends the seal validly
  but is no longer effective only because every key that signed it with release
  authority (a signer of the seal: a base signer, or a key whose signature on
  the seal verified in a layer) lost trust (revoked, as by `httk project
  revoke-key`, or no longer trusted here) is blocked, not skipped: its moved file is no longer covered, so
  `httk project upgrade` and `httk project revoke-key` exit 1 until the file is
  released anew or the job sealed anew.
- A job seal and its release records belong to the job, so their layers are
  appended by the job's owner through a `layer` job request: applied at once
  when the job is unowned, as `httk job seal` is, or by the manager that owns
  it at the job's next boundary (rerun the upgrade afterwards). A document
  needing more than one layer (signers too many for one request: the layers
  are sized against the request that carries them, JSON escaping included)
  takes one request per layer, each expecting the document with the earlier
  layers appended. The owner appends the layer only while the document still
  holds exactly the bytes the layer was signed over, `state.json` still binds
  the seal and, for a release record, the record as it stands is still
  effective against that seal under the current anchors, policy and revoked
  keys (covering a missing file, authorized), before the record with the new
  layer is checked: a layer racing `httk job unseal` and `httk job seal`, the
  file's return or a lost authorization is dropped and the document is kept as
  it is, and a layer never makes effective a record that is not. It opens the
  job's documents from the workspace root without following a link, and the
  new document keeps exactly the old one's mode. Release records are
  classified as verification decides them: only a verified signature by a
  release authority makes one trusted.
- The workspace seal is layered by the command itself, by a compare-and-swap
  replacement of the file. The temporaries a replacement killed midway left
  beside it are removed by the next upgrade.
- A workspace below the project that is not a registered member is reported,
  with the remedy of registering it (`httk workspace register`).
- A document the project manifest or project seal records as a plain file
  (the workspace was not a registered member when they were written) is never
  layered, since that would break them: it is reported, with the remedy of
  registering the workspace (`httk workspace register`) and writing the
  manifest (`httk project manifest`) or project seal anew.

Layering is not a modification a sealed workspace or project refuses: it adds
no claims. Every document is classified again after its layer, a rerun changes
nothing once all are current, and a run interrupted at any document continues
where it stopped. An unsigned seal never takes a layer, since nothing vouches
for its content; it, and a release record amending it, are reported as not
applicable: seal anew (`httk workspace unseal`, then `httk workspace seal`, or
`httk job unseal`, then `httk job seal`).

`httk workspace verify`, `httk job verify`, `httk collect` and `httk job new
--input-move-from-job` print a one-line hint on stderr when a seal they
verified could take current signatures; their output and exit status do not
change.

## Not to be confused with

- **A transfer bundle.** An ejected or held bundle is a plain directory with a
  `bundle.json` manifest, unrelated to the signed seals described here,
  although a sealed payload keeps its seal inside the bundle and stays
  verifiable on arrival.
- **`httk project export`.** The core command that packages a project as a
  signed ZIP for distribution is an *export*. In this guide, *seal* means only
  the integrity seal.
