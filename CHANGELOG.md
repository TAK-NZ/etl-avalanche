# Changelog

All notable changes to this project will be documented in this file.

## [1.4.2]
### Changed
- Update `@tak-ps/node-cot` to 14.69.0 (a direct dependency, raised from `^14.65.0`; `@tak-ps/etl` resolves the same version)
- Update `@tak-ps/etl` to 11.6.0, `tsx` to 4.23.18 and `typescript-eslint` to 8.79.0, and raise the ranges in `package.json` to match. `typescript` stays on 6.0.3, as `typescript-eslint` still requires below 6.1.0 (7.1.2 is available)
- Update the Lambda base image to `public.ecr.aws/lambda/nodejs:26` and the Node.js version of the lint and deploy workflows to 26
- Update the licence notice in the README
### Dependencies
- Update transitive dependencies within their ranges (`npm update`). `npm audit` and `npm audit --production` report 0 vulnerabilities
- Update `@tak-ps/node-cot` to 14.72.0 and the other dependencies within their ranges. `npm audit` reports 0 vulnerabilities
## [1.4.1]
### Fixed
- Add the `<avalanche>` detail element to the polygon marker (`avalanche-<id>`) of a region as well as to its icon point. The element was on the icon point only, so the Avalanche tab of [cloudtak-plugin-avalanche](https://github.com/TAK-NZ/cloudtak-plugin-avalanche) showed when the small icon was selected but not when the polygon was, which is the larger target on the map and showed only Details and Debug. The polygon is still invisible as a marker and unchanged otherwise. It carries a second copy of the element (1 to 6 KB per region), and ATAK ignores it. A polygon gets the tab on the next run, which replaces the markers
### Dependencies
- Update transitive dependencies within their ranges (`npm update`). `npm audit` reports 0 vulnerabilities
### Tests
- The test that the polygon has no element now checks that both features carry it
## [1.4.0]
### Added
- Add the forecast to the icon point of each region as a structured `<avalanche version="1">` detail element, submitted as `properties.extensions.avalanche`. It holds the region and the times (issued, expires, whether it has expired, how many hours it is valid for), the confidence and its reasons, the forecasters' summary, the three elevation bands with their rating, limits in metres and description, each avalanche problem (priority, type, trend, likelihood, size, time of day, the aspects it affects at High Alpine and Alpine, and the forecasters' text) and the sections of the conditions (recent activity, snowpack, mountain weather, sliding danger). Until now the task read all of it from the API and sent only the highest rating and the summary. It is meant for the Avalanche tab of the CloudTAK plugin [cloudtak-plugin-avalanche](https://github.com/TAK-NZ/cloudtak-plugin-avalanche), and the remarks stay as they are for ATAK and iTAK. ATAK ignores a detail element it does not know. The element is 1 to 6 KB per region
- The element is on the icon point (`avalanche-<id>-center`) only, which is the feature that can be selected. The invisible polygon marker (`avalanche-<id>`) is unchanged
- All text in the element is plain text. The forecasters write HTML in some regions and plain text in others, and the markup is taken out (with `htmlparser2`, a parser with no selector engine), with a line break at each paragraph, list item and break. Each text is limited to 4000 characters. The forecasters' names are not sent
- The elevation limits follow the website: the API gives the lowest band the limit it lies below as its `altitudeFrom`, so the element states `min` and `max` of each band (Sub Alpine, below 1500 m, has `max="1500"`). The bands are named High Alpine, Alpine and Sub Alpine, as the website names them
- The element needs a CloudTAK that carries it: the TAK-NZ fork with `avalanche` in `EXTENSION_ELEMENTS`. A fork build that does not list it drops the element, and the markers are as they were
- `AVALANCHE_ELEMENT_VERSION` is raised when an attribute changes meaning or goes away, and the plugin then says it cannot read the element instead of showing something wrong. Adding an attribute needs no new version
### Fixed
- A forecast is valid for the number of hours its `validPeriod` says. The task knew `48hrs` and treated everything else as 24 hours, so a `72hrs` forecast (the API has them) expired a day and a half early, in `expires`, in the "Valid until" the Avalanche tab shows and in the `stale` time of its markers. A forecast with no period, or one that is not a number of hours, is still valid for 24 hours
### Dependencies
- Update dependencies: `@tak-ps/node-cot` 14.65.0 and `eslint` 10.17.0, and raise the ranges in `package.json` to match. `typescript` stays on 6.0.3, as `typescript-eslint` still requires below 6.1.0 (7.0.2 is available)
- Replace `cheerio` with `htmlparser2`. `cheerio` was a dependency that nothing imported, and its selector libraries (`css-what`, reached through `cheerio-select` and `css-select`) have three advisories that `npm audit` reports as 4 moderate findings and that have no fix `cheerio` can take. The task needs only the text of a piece of HTML, so a parser is enough. `npm audit` and `npm audit --production` report 0 vulnerabilities
### Tests
- Add tests for the element (`test/element.test.ts`), using forecasts captured from the live API on 2026-12-12: a region at High with two problems, and a region whose forecasting centre has closed (`test/fixtures`)
## [1.3.5]
### Fixed
- Submit features with the `default` Output schema, so CloudTAK styles them with the layer's Field Mappings instead of the legacy Styles. Without a `schema`, `@tak-ps/etl` posts to the legacy `/layer/<id>/cot` endpoint, which only applies the layer's Styles and ignores its Mappings. The task publishes a single unnamed Output schema, which `@tak-ps/etl` exposes as `default`. The existing Demo Mapping's query lacked the `properties.metadata.` prefix and never matched; it is corrected
### Changed
- **Action required:** a layer that styled this ETL with the legacy Styles needs equivalent Mappings (schema `default`, destination `CoreFeature`) before it upgrades, including a default Mapping with a null query. Features without a matching Mapping are still delivered as CoT, but unstyled
### Tests
- Test that the task publishes the submitted schema (`test/schema.test.ts`)
### Dependencies
- Update dependencies: `@tak-ps/etl` 11.4.1, `@tak-ps/node-cot` 14.63.0, `eslint` 10.16.0, `typescript-eslint` 8.75.0, and raise the ranges in `package.json` to match. `npm audit` reports 0 vulnerabilities, so the `npm audit --production` CI step passes. `typescript` stays on 6.0.3, as `typescript-eslint` requires below 6.1.0
## [1.3.4]
### Changed
- Update `@tak-ps/etl` to `^11.4.0`. CloudTAK v14 requires ETLs to be on ETL-Base v11 or higher. v11 publishes Output schemas as named schemas, so this task needed no change for that, and the release also works with CloudTAK v13
- Update the other dependencies within their existing ranges, which clears the `npm audit --production` findings that the deploy workflow checks
## [1.3.3]

### Changed

- Each region is again submitted as two features, as in 1.2.0: the polygon
  marker `avalanche-<id>` and the separate icon point `avalanche-<id>-center`.
  This reverts the single-feature layout of 1.3.0 and the `avalanche-region-<id>`
  UID of 1.3.2. A polygon marker that carries a valid `usericon` makes ATAK move
  it to another map group, and ATAK deletes the polyline it owns when that
  happens, so the danger level icon has to be a separate point
- The polygon marker is now invisible in ATAK (`marker-color` with
  `marker-opacity: 0`, written as `<color argb>` with alpha 0). Without an icon
  ATAK draws an unknown-type "?" on it. It is not tappable, and the polygon
  itself never is, so the icon point is the only thing to select
- The polygon marker keeps `type: a-f-X-i-g-a`, so ATAK removes the polygon
  together with the marker when `stale` passes. Polygon vertices stay lon/lat
  only (from 1.3.2)
- `marti_archive: false` (from 1.3.1) applies to both features

### Deployment notes

- Needs CloudTAK with `@tak-ps/node-cot` >= 14.58.0
- Markers `avalanche-region-<id>` sent by 1.3.2 expire on their own
- `avalanche-<id>-center` and `avalanche-<id>` are the UIDs ATAK holds from 1.2.0

## [1.3.2]

### Changed

- Region features now use the UID `avalanche-region-<id>` instead of
  `avalanche-<id>`. ATAK ignores a marker update for a UID it already holds as
  a non-Marker item, so devices that received the old `u-d-f` polygon never
  applied the 1.3.0 marker CoTs
- Polygon vertices are sent as lon/lat only. They previously carried a `0`
  altitude, which ATAK treats as an absolute 0 m HAE

### Deployment notes

- The old `avalanche-<id>` `u-d-f` polygons never expire in ATAK and the ETL
  cannot send a delete, so delete them manually on each device. The old
  `avalanche-<id>-center` markers expire on their own

## [1.3.1]

### Changed

- Every submitted feature now sets `marti_archive: false`, which CloudTAK
  converts to `<marti archive="false"/>` so TAK Server does not archive the
  forecasts. Requires `@tak-ps/node-cot` >= 14.57.1 in CloudTAK
  ([dfpc-coe/node-CoT#145](https://github.com/dfpc-coe/node-CoT/pull/145));
  earlier versions drop the `false` value

## [1.3.0]

### Changed

- Each region is now submitted as a single Polygon feature (`avalanche-<id>`)
  carrying the danger level `icon` and the marker position in
  `properties.center`, instead of a separate polygon and `-center` point.
  With CloudTAK running `@tak-ps/node-cot` >= 14.58.0 this becomes one
  `a-f-X-i-g-a` marker with a `<shape><polyline>`, so ATAK removes the
  region polygon when the forecast goes stale. Previously the polygon was
  converted to a `u-d-f` drawing, which never expires in ATAK.
- Regions without geometry still fall back to a Point feature, now with the
  same `avalanche-<id>` id

- Resolved all `npm audit` findings via `npm audit fix` (transitive updates
  for body-parser, fast-uri, glob, postal-mime, qs and undici, plus `eslint`
  and `typescript-eslint`). Added an `overrides` entry forcing
  `minimatch@^11.0.8` for `@typescript-eslint/typescript-estree`, which still
  pins a vulnerable 10.x; remove it once `typescript-eslint` ships a fix

### Added

- `@tak-ps/node-cot` as a devDependency, used by tests to check the
  GeoJSON to CoT conversion

### Deployment notes

- Deploy CloudTAK with `@tak-ps/node-cot` >= 14.58.0 before releasing this
  version. Older versions still convert the polygon to a non-expiring
  `u-d-f` drawing, and the icon is lost
- Existing `avalanche-<id>` `u-d-f` polygons and `avalanche-<id>-center`
  markers may remain on ATAK devices that already received them

## [1.2.0]

### Added
- `capabilities.json` manifest describing the task's compute requirements,
  permissions, and schedule invocation, embedded in the published Docker
  image as the `com.cloudtak.capabilities` OCI annotation so CloudTAK can
  read it directly from ECR
- Basic test suite (`test/basic.test.ts`) covering `Task`'s static config
  and input/output schemas, run via `tsx --test`

### Changed
- CI (`etl-deploy.yml`) now builds and pushes the Docker image with a single
  `docker buildx build` step embedding the capabilities manifest, instead of
  separate `docker build`/`tag`/`push` steps; the ECR CloudFormation-export
  lookup is unchanged
- `build-and-validate` job in `etl-deploy.yml` now runs on Node 24 (was 18),
  matching `lint.yml` and the Lambda runtime
- `task.ts` entry points (`handler` and the local-dev guard) now use
  `await Task.init(...)` instead of `new Task(...)`
- Added `engines.node: >= 24` to `package.json`
- Updated dependencies (`@tak-ps/etl` ^10.9.0 -> ^10.22.1, plus other
  `devDependencies`/transitive updates via `npm update`), resolving all
  `npm audit` findings
- Update GitHub Actions to releases that run on Node.js 24, clearing the
  Node.js 20 deprecation warnings: `actions/checkout` v7, `actions/setup-node`
  v7, `aws-actions/configure-aws-credentials` v6 and
  `docker/setup-buildx-action` v4. `aws-actions/amazon-ecr-login` v2 already
  runs on Node.js 24. Not yet run in CI on these versions
- Pin the workflow runners to `ubuntu-24.04` instead of `ubuntu-latest`, so
  the `ubuntu-latest` migration to Ubuntu 26 (starting October 19, 2026) does
  not change the build environment unannounced
- Add a .dockerignore so .git, .github, node_modules, dist, test, docs, .agents, .env*, and markdown files are kept out of the image build context

## [1.1.1]

### Changed
- CoT `time` reverted to the ETL run time. TAK Server unconditionally
  overwrites the CoT `time` attribute with its own ingestion time on
  every submitted message (confirmed in TAK Server's
  `SubmissionService.setServerTime()`), so setting it to the
  forecast's last-edited time had no effect once delivered
- `issuedLocal`/`expiresLocal` relative time suffix (e.g.
  `(3 hours ago)`) restored

## [1.1.0]

### Changed
- CoT `time` now uses the forecast's last-edited time (UTC) instead of
  the ETL run time
- CoT `stale` fallback for already-expired forecasts now steps forward
  from the true expiry time in fixed 24h increments, instead of
  `now + 24h`, so the value only changes once per day rather than on
  every ETL run
- `issuedLocal`/`expiresLocal` no longer include the relative time
  suffix (e.g. `(3 hours ago)`)

### Added
- `expired` boolean field (top-level properties and `metadata`),
  reflecting whether the forecast's true expiry time has already
  passed
- `Report has expired` line in `remarks` when `expired` is true

## [1.0.9]

### Changed
- CoT `start` now uses the forecast's issued time (UTC) instead of the
  ETL run time
- CoT `stale` now uses the forecast's expiry time (UTC) instead of a
  fixed now+24h, unless the forecast is already expired by the time
  it's fetched, in which case it falls back to now+24h

## [1.0.8]

### Fixed
- `issuedUTC` now correctly parses the upstream API's naive NZ local
  timestamps and emits proper ISO 8601 UTC strings (with `T`/`Z`), instead
  of passing the raw non-ISO string straight through
- Reordered `remarks` timestamp lines to show NZ local time before UTC

## [1.0.0] - 2024-12-19

### Added
- Initial release of ETL Avalanche
- Web scraping functionality for avalanche.net.nz
- Support for 14 avalanche regions across New Zealand
- Avalanche danger level icons (0-5)
- Structured data extraction including location, level, description, and validity dates
- TAK-compatible GeoJSON output format