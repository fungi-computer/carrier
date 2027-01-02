# @fungi.computer/carrier

## 0.6.1

### Patch Changes

- Updated dependencies
  - @fungi.computer/cairn@0.1.4
  - @fungi.computer/watchdog@0.6.1

## 0.6.0

### Minor Changes

- Changes since 0.5.9:

  - feat(discord): post and close for private owner work

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.6.0

## 0.5.9

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.5.3

## 0.5.8

### Patch Changes

- Changes since 0.5.7:

  - fix(hub): alert when a Team's queued change is given up

## 0.5.7

### Patch Changes

- Changes since 0.5.6:

  - fix(hub): log a given-up post and why a waiting app job was refused

## 0.5.6

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.5.2

## 0.5.5

### Patch Changes

- Changes since 0.5.4:

  - perf(hub): send an Agent its App connections once, not after every change
  - fix(billing): alert when hooks exhaust delivery attempts

- Updated dependencies
- Updated dependencies
- Updated dependencies
  - @fungi.computer/almanac@0.2.5
  - @fungi.computer/cairn@0.1.3
  - @fungi.computer/watchdog@0.5.1

## 0.5.4

### Patch Changes

- Changes since 0.5.3:

  - fix(carrier): say in the API pages how long one attempt may hold a delivery
  - fix(carrier): run one attempt at a time for a slow App

- Updated dependencies
  - @fungi.computer/watchdog@0.5.0

## 0.5.3

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.4.5

## 0.5.2

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.4.4

## 0.5.1

### Patch Changes

- Changes since 0.5.0:

  - perf(carrier): start the settled post purge from the retired posts

## 0.5.0

### Minor Changes

- Changes since 0.4.0:

  - feat(carrier): forget the recipient of an email before its receipt expires
  - fix(carrier): count people, not messages, before holding or stopping mail
  - feat(carrier): hold mail to new addresses before stopping all mail
  - feat(carrier): send through Amazon SES and keep a suppression list for any
    supplier

## 0.4.0

### Minor Changes

- Changes since 0.3.14:

  - fix(hub): never lose a credit notice to the hourly mail limit
  - fix(hub): keep mail waiting while our sending domain is refused
  - fix(hub): keep refused addresses from prolonging an email pause
  - feat(carrier): hold mail while the provider has paused the account
  - fix(carrier): treat a suspended email account as a refusal that sent nothing

## 0.3.14

### Patch Changes

- Updated dependencies
  - @fungi.computer/almanac@0.2.4
  - @fungi.computer/watchdog@0.4.3

## 0.3.13

### Patch Changes

- Changes since 0.3.12:

  - fix(tooling): pack each package once for every stranger proof

- Updated dependencies
- Updated dependencies
- Updated dependencies
  - @fungi.computer/almanac@0.2.3
  - @fungi.computer/cairn@0.1.2
  - @fungi.computer/watchdog@0.4.2

## 0.3.12

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.4.1

## 0.3.11

### Patch Changes

- Changes since 0.3.10:

  - fix(carrier): synchronize generated API union display

- Updated dependencies
  - @fungi.computer/watchdog@0.4.0

## 0.3.10

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.9

## 0.3.9

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.8

## 0.3.8

### Patch Changes

- Changes since 0.3.7:

  - perf(watchdog): select postgres queue heads once per claim and wake

- Updated dependencies
  - @fungi.computer/watchdog@0.2.7

## 0.3.7

### Patch Changes

- Changes since 0.3.6:

  - fix: complete shared wake contracts and native fixture ports

- Updated dependencies
  - @fungi.computer/watchdog@0.2.6

## 0.3.6

### Patch Changes

- Updated dependencies
  - @fungi.computer/almanac@0.2.2
  - @fungi.computer/watchdog@0.2.5

## 0.3.5

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.4

## 0.3.4

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.3

## 0.3.3

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.2

## 0.3.2

### Patch Changes

- Changes since 0.3.1:

  - fix(hub): preserve staging failure causes

## 0.3.1

### Patch Changes

- Changes since 0.3.0:

  - perf(hub): open the desktop faster after a Team has been idle

- Updated dependencies
  - @fungi.computer/watchdog@0.2.1

## 0.3.0

### Minor Changes

- Changes since 0.2.11:

  - feat(carrier): default settled d1 collection to bounded pages
  - feat(billing): preserve daily totals when retiring old settled turns

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.2.0

## 0.2.11

### Patch Changes

- Changes since 0.2.10:

  - fix(hub): hold App deliveries by pending kind, not the first 512 Post rows
  - fix(hub): defer held App deliveries through Watchdog and Post, not
    Watchdog's table
  - perf(hub): deliver the shell and inbox projections before the other Apps

- Updated dependencies
  - @fungi.computer/watchdog@0.1.9

## 0.2.10

### Patch Changes

- Changes since 0.2.9:

  - fix(hub): bound team renewal and receipt history

- Updated dependencies
  - @fungi.computer/watchdog@0.1.8

## 0.2.9

### Patch Changes

- Changes since 0.2.8:

  - fix(carrier): expire terminal mail in bounded batches

## 0.2.8

### Patch Changes

- Changes since 0.2.7:

  - fix(deps): update the Cloudflare Vitest plugin to the release that exits
    cleanly

- Updated dependencies
  - @fungi.computer/cairn@0.1.1
  - @fungi.computer/watchdog@0.1.7

## 0.2.7

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.1.6

## 0.2.6

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.1.5

## 0.2.5

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.1.4

## 0.2.4

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.1.3

## 0.2.3

### Patch Changes

- Updated dependencies
  - @fungi.computer/watchdog@0.1.2

## 0.2.2

### Patch Changes

- Changes since 0.2.1:

  - fix(carrier): keep PostError's reason union inline and documented
  - fix(carrier): refuse a pre-scheduler SQLite Post store
  - fix(durability): give Watchdog delivery and timer readiness
  - fix(durability): preserve retry decisions and drain ownership across restart

- Updated dependencies
  - @fungi.computer/watchdog@0.1.1

## 0.2.1

### Patch Changes

- Updated dependencies
  - @fungi.computer/almanac@0.2.1

## 0.2.0

### Minor Changes

- Changes since 0.1.0:

  - fix(mesh): close relay custody review gaps
  - fix(carrier): export the Post disposition type its function returns
  - fix(carrier): retry route deadlines until expiry
  - feat(carrier): support per-route Post deadlines

## 0.1.0

### Minor Changes

- Changes since 0.0.1:

  - feat(stranger): typecheck each public entry in its own environment
  - feat(docs): consolidate package documentation under one site
  - fix(stranger): unblock B4 machine-link package closure
  - refactor(carrier): share bounded Almanac retry arithmetic
  - fix(shiitake): retain Carrier reply retries in the runtime wake answer
  - fix(truffle): let Agents that sent or delegated mail become idle
  - fix(carrier): end pg pool before stopping postgres, record pool errors

### Patch Changes

- Updated dependencies
- Updated dependencies
- Updated dependencies
  - @fungi.computer/almanac@0.2.0
  - @fungi.computer/cairn@0.1.0
  - @fungi.computer/watchdog@0.1.0

## 0.0.1

### Patch Changes

- Inaugural public release of @fungi.computer/carrier.
- Updated dependencies
- Updated dependencies
  - @fungi.computer/cairn@0.0.1
  - @fungi.computer/watchdog@0.0.1
