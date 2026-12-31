# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres
to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [19.4.0] - 2026-12-31

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 44.6.1 → 44.7.0 (minor)

## [19.3.2] - 2026-12-31

### Changed
- Maven wrapper: use the script-only wrapper of maven-wrapper 3.4.0 without the `maven-wrapper.jar`

## [19.3.1] - 2026-12-30

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 44.6.0 → 44.6.1 (patch)

## [19.3.0] - 2026-12-30

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 44.5.0 → 44.6.0 (minor)

## [19.2.0] - 2026-12-30

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 44.2.0 → 44.5.0 (minor)

## [19.1.0] - 2026-12-23

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 44.1.0 → 44.2.0 (minor)

## [19.0.0] - 2026-12-22

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 43.3.0 → 44.1.0 (major)

## [18.3.0] - 2026-12-21

### Added

- New timer jeap_mes_message_download (tags api, outcome=completed|aborted, cause=none|s3|client) and distribution summary jeap_mes_message_download_bytes measuring message body downloads until the body has been handed to the network stack; the @Timed controller timers stop before the body is sent
- Aborted message downloads (S3 read failures, giving a truncated 200 or a 500, and client disconnects) are logged at WARN with the messageId

## [18.2.0] - 2026-12-18

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 43.1.0 → 43.3.0 (minor)

## [18.1.0] - 2026-12-16

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 43.0.0 → 43.1.0 (minor)

## [18.0.0] - 2026-12-16

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 42.7.0 → 43.0.0 (major)

## [17.4.0] - 2026-12-13

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 42.6.0 → 42.7.0 (minor)
- **io.netty:netty-bom**: 4.2.21.Final → 4.2.22.Final (patch)

## [17.3.0] - 2026-12-09

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 42.5.0 → 42.6.0 (minor)

## [17.2.0] - 2026-12-09

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 42.2.0 → 42.5.0 (minor)

## [17.1.0] - 2026-12-06

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 42.0.0 → 42.2.0 (minor)

## [17.0.0] - 2026-12-03

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.46.0 → 42.0.0 (major)
- Tests adapted to REST Assured 7: explicit `io.rest-assured:json-path-gpath` test dependency

## [16.25.0] - 2026-12-02

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.45.1 → 41.46.0 (minor)

## [16.24.0] - 2026-12-02

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.44.0 → 41.45.1 (minor)

## [16.23.0] - 2026-11-26

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.42.0 → 41.44.0 (minor)

## [16.22.0] - 2026-11-25

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.41.0 → 41.42.0 (minor)

## [16.21.0] - 2026-11-22

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.39.0 → 41.41.0 (minor)
- **io.netty:netty-bom**: 4.2.20.Final → 4.2.21.Final (patch)

## [16.20.0] - 2026-11-18

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.37.0 → 41.39.0 (minor)

## [16.19.0] - 2026-11-15

### Dependencies
- **io.awspring.cloud:spring-cloud-aws-dependencies**: 4.2.1 → 4.2.2 (patch)
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.36.0 → 41.37.0 (minor)

## [16.18.1] - 2026-11-12

### Fixed
- Error responses rendered by the Spring Boot error controller (e.g. unexpected server errors) no longer contain the
  exception message, binding errors or the request path. The defaults spring.web.error.include-message=always and
  spring.web.error.include-binding-errors=always were removed and spring.web.error.include-path=never was added, as
  exception messages can reveal internal details such as upstream hosts. The exception is still logged. The responses
  of the documented 4xx status codes are unchanged.

## [16.18.0] - 2026-11-11

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.34.0 → 41.36.0 (minor)

## [16.17.0] - 2026-11-09

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.29.1 → 41.34.0 (minor)
- **io.netty:netty-bom**: 4.2.19.Final → 4.2.20.Final (patch)

## [16.16.1] - 2026-11-01

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.29.0 → 41.29.1 (patch)

## [16.16.0] - 2026-10-28

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.27.0 → 41.29.0 (minor)

## [16.15.0] - 2026-10-27

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.25.0 → 41.27.0 (minor)

## [16.14.0] - 2026-10-27

### Dependencies
- **io.awspring.cloud:spring-cloud-aws-dependencies**: 4.2.0 → 4.2.1 (patch)
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.23.0 → 41.25.0 (minor)

## [16.13.0] - 2026-10-21

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.21.0 → 41.23.0 (minor)

## [16.12.0] - 2026-10-18

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.20.0 → 41.21.0 (minor)

## [16.11.0] - 2026-10-14

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.19.0 → 41.20.0 (minor)

## [16.10.0] - 2026-10-12

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.18.1 → 41.19.0 (minor)

## [16.9.0] - 2026-10-11

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.17.1 → 41.18.1 (minor)

## [16.8.0] - 2026-10-07

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.14.0 → 41.17.1 (minor)
- **io.netty:netty-bom**: 4.2.18.Final → 4.2.19.Final (patch)

## [16.7.0] - 2026-10-02

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.13.0 → 41.14.0 (minor)

## [16.6.0] - 2026-10-01

### Dependencies
- **io.awspring.cloud:spring-cloud-aws-dependencies**: 4.1.1 → 4.2.0 (minor)
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.10.0 → 41.13.0 (minor)

## [16.5.0] - 2026-09-27

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.9.0 → 41.10.0 (minor)

## [16.4.0] - 2026-09-23

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.7.0 → 41.9.0 (minor)

## [16.3.0] - 2026-09-17

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.5.1 → 41.7.0 (minor)

## [16.2.1] - 2026-09-17

### Removed
- Removed version management for `commons-io`, `wiremock-spring-boot-standalone` and `testcontainers-floci` from the root pom: the same versions are already managed by `jeap-internal-spring-boot-parent`.
- Removed the `json-schema-validator.version` property and the explicit version on `com.networknt:json-schema-validator`, which resolved to the same 3.0.7 the parent manages. The property also forced the unrelated `com.github.java-json-tools:json-schema-validator` to a non-existent 3.0.7.
- Removed the unused `testcontainers.junit-jupiter.version` property.
- Removed the explicit versions on shedlock, `rest-assured:spring-mock-mvc` and `jeap-spring-boot-tx` in the module poms: all used the parent's own properties for artifacts the parent already manages.

## [16.2.0] - 2026-09-16

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.3.0 → 41.5.1 (minor)

## [16.1.0] - 2026-09-15

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 41.1.0 → 41.3.0 (minor)

## [16.0.0] - 2026-09-13

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.11.0 → 41.1.0 (major)

## [15.8.0] - 2026-09-09

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.9.2 → 40.11.0 (minor)
- **io.netty:netty-bom**: 4.2.17.Final → 4.2.18.Final (patch)
- **org.wiremock.integrations:wiremock-spring-boot-standalone**: 4.2.2 → 4.2.3 (patch)

## [15.7.0] - 2026-09-06

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.8.0 → 40.9.2 (minor)

## [15.6.0] - 2026-09-03

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.7.0 → 40.8.0 (minor)
- **io.floci:testcontainers-floci**: 2.16.0 → 2.16.1 (patch)

## [15.5.0] - 2026-09-02

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.5.0 → 40.7.0 (minor)
- **io.floci:testcontainers-floci**: 2.15.0 → 2.16.0 (minor)

## [15.4.0] - 2026-08-28

### Dependencies
- **io.awspring.cloud:spring-cloud-aws-dependencies**: 4.1.0 → 4.1.1 (patch)
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.4.0 → 40.5.0 (minor)

## [15.3.1] - 2026-08-28

### Fixed
- Exclude both AWS SDK Apache HTTP clients when using the URL connection client.

## [15.3.0] - 2026-08-28

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.2.0 → 40.4.0 (minor)

## [15.2.1] - 2026-08-26

### Fixed
- Exclude the AWS SDK Apache 5 HTTP client when using the URL connection client.

## [15.2.0] - 2026-08-26

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.1.0 → 40.2.0 (minor)

## [15.1.0] - 2026-08-24

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 40.0.0 → 40.1.0 (minor)

## [15.0.0] - 2026-08-21

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 39.5.0 → 40.0.0 (major)
- **com.networknt:json-schema-validator**: 3.0.6 → 3.0.7 (patch)

## [14.1.0] - 2026-08-19

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 39.0.1 → 39.5.0 (minor)
- **io.floci:testcontainers-floci**: 2.14.0 → 2.15.0 (minor)

## [14.0.0] - 2026-08-16

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 38.6.0 → 39.0.1 (major)
- **io.floci:testcontainers-floci**: 2.13.0 → 2.14.0 (minor)

## [13.3.0] - 2026-08-13

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 38.2.0 → 38.6.0 (minor)

## [13.2.0] - 2026-08-10

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 38.1.0 → 38.2.0 (minor)

## [13.1.0] - 2026-08-05

### Dependencies
- Updated dependencies

## [13.0.2] - 2026-08-05

### Dependencies
- **io.netty:netty-bom**: 4.2.16.Final → 4.2.17.Final (patch)

## [13.0.1] - 2026-08-02

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 38.0.0 → 38.0.1 (patch)

## [13.0.0] - 2026-07-29

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 37.6.0 → 38.0.0 (major)
- **io.floci:testcontainers-floci**: 2.12.0 → 2.13.0 (minor)

## [12.4.0] - 2026-07-26

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 37.4.0 → 37.6.0 (minor)
- **io.floci:testcontainers-floci**: 2.11.0 → 2.12.0 (minor)

## [12.3.0] - 2026-07-23

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 37.2.0 → 37.4.0 (minor)

## [12.2.0] - 2026-07-22

### Dependencies
- **io.awspring.cloud:spring-cloud-aws-dependencies**: 4.0.2 → 4.1.0 (minor)

## [12.1.0] - 2026-07-21

### Added

- New gauge jeap_mes_malware_scan_enabled exposing whether the malware scan is enabled (1) or disabled (0)

### Changed

- The controller request timers now carry an api label identifying the API version (partner_v3, partner_v4, internal_v3)
- Replaced LocalStack in the integration tests with RustFS as S3 emulator and Floci as SQS emulator

### Fixed

- S3 upload retries no longer fail with "Content input stream does not support mark/reset": bodies up to jeap.messageexchange.objectstorage.connection.upload-retry-memory-buffer-threshold (default 1MB) are buffered in memory so SDK retries work, larger streamed uploads fail fast with the actual S3 error

## [12.0.0] - 2026-07-21

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 36.9.0 → 37.0.0 (major)

## [11.0.1] - 2026-07-21

### Fixed

- The Flyway default spring.flyway.postgresql.transactional-lock=false now ships with the persistence module (next to the migrations) instead of the web module, fixing an endless CREATE INDEX CONCURRENTLY startup hang in application contexts that run the migrations without jeap-message-exchange-web

## [11.0.0] - 2026-07-15

See [docs/scan-status-in-database.md](docs/scan-status-in-database.md) for details and upgrade steps.

### Changed

- PostgreSQL replaces S3 object tags as the single source of truth for partner message metadata and malware
  scan status (migrations V7 to V9), fixing the scan status race with the GuardDuty object tagging - a lost tag update
  can no longer block message delivery
- Despite the major version bump this is fully backwards compatible: the 10.x tagging behavior is kept behind
  jeap.messageexchange.legacy-tag-compatibility.enabled, so mixed 10.x/11.x rolling deployments and even a rollback to
  10.x are safe while the property is enabled (default on, disable once all instances stay on 11.x); messages stored by
  earlier versions are read via an S3 tag fallback, and scan results processed by a 10.x instance during a rolling
  deployment are healed on read (messages stuck by the historic GuardDuty race need manual repair, see docs); all
  removed in JEAP-7252
- Inbound message database records outlive the corresponding S3 objects (retained two days past the configured
  expiration); a malware-blocked partner message therefore returns 403 even after its S3 object expired (previously 404)
- Scan status checks and duplicate detection always read from the primary database, never from a read replica: a message is guaranteed retrievable as soon as its B2BMessageReceivedEvent is published
- Delivery fails closed if the database record of a new message is unexpectedly missing, and storing a new message never
  downgrades a terminal scan status written by a scan result that raced ahead of the upload's database insert
- Inbound message inserts are timed as jeap_mes_repository_upsert_scan_status_and_metadata instead of
  jeap_mes_repository_save (which remains for saves of messages from internal applications)

### Added
- Documentation under docs/ (architecture, message flows with failure modes and idempotence, REST API, malware scanning, operations), ported and updated from Confluence

## [10.3.0] - 2026-07-15

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 36.7.0 → 36.9.0 (minor)

## [10.2.0] - 2026-07-13

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 36.2.0 → 36.7.0 (minor)
- **com.networknt:json-schema-validator**: 3.0.5 → 3.0.6 (patch)
- **io.netty:netty-bom**: 4.2.15.Final → 4.2.16.Final (patch)

## [10.1.0] - 2026-07-06

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 36.1.0 → 36.2.0 (minor)

## [10.0.0] - 2026-06-30

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 35.11.1 → 36.1.0 (major)

## [9.2.0] - 2026-06-29

### Dependencies
- **ch.admin.bit.jeap:jeap-spring-boot-parent**: 35.11.0 → 35.11.1 (patch)
- **com.networknt:json-schema-validator**: 3.0.3 → 3.0.5 (patch)
- **com.fasterxml:aalto-xml**: 1.3.3 → 1.4.0 (minor)

## [9.1.0] - 2026-06-23

### Changed

- Update parent from 35.7.3 to 35.11.0

## [9.0.1] - 2026-06-17

### Changed

- Fix Sonar findings

## [9.0.0] - 2026-06-17

### Changed

- Removed the deprecated rest controller endpoints for the Internal API V2 and Partner API V2. The new standard headers are now required for all requests.
- Update parent from 35.6.0 to 35.7.3

## [8.0.0] - 2026-06-15

### Changed

- Removed the MessageReceivedListener plugin api, which was previously used to send other messages than the standard message B2BMessageReceivedEvent

## [7.2.0] - 2026-06-12

### Changed

- Update parent from 35.3.0 to 35.6.0

## [7.1.0] - 2026-06-04

### Changed

- Update parent from 35.0.0 to 35.3.0
- update json-schema-validator from 3.0.2 to 3.0.3
- update netty from 4.1.133.Final to 4.2.15.Final

## [7.0.1] - 2026-05-29

### Changed

- Set spring.jpa.open-in-view=false per default.

## [7.0.0] - 2026-05-28

### Changed

- Official release with spring boot 4

## [5.13.0] - 2026-04-16

### Changed

- Update parent from 33.2.0 to 33.3.0

## [5.12.0] - 2026-04-14

### Changed

- Add new table inbound_message for storing incoming messages metadata. This is used to compare the content length and checksum of incoming messages with messageIds that are already stored, in order to detect duplicate messages with different contents.

## [5.11.0] - 2026-04-13

### Changed

- Update parent from 33.1.1 to 33.2.0

## [5.10.0] - 2026-04-09

### Changed

- Update parent from 33.1.0 to 33.1.1

## [5.9.0] - 2026-04-09

### Changed

- Update parent from 33.0.0 to 33.1.0

## [5.8.1] - 2026-04-07

### Changed

- Updated Jackson Core from 3.1.0 to 3.1.1

## [5.8.0] - 2026-04-02

### Changed

- Update parent from 32.0.0 to 33.0.0

## [5.7.1] - 2026-04-02

### Changed

- Update postgres images to version 17.

## [5.7.0] - 2026-03-31

### Changed

- Update parent from 31.5.0 to 32.0.0

## [5.6.1] - 2026-03-27

### Changed

- Add mock for getContentType in PactProviderTest

## [5.6.0] - 2026-03-26

### Changed

- Update parent from 31.4.0 to 31.5.0

## [5.5.2] - 2026-03-26

### Changed

- Allow draining pending malware scan results from the SQS queue after disabling malware scanning, by decoupling the AWS S3 adapter lifecycle from the malware scan enabled flag.

## [5.5.1] - 2026-03-24

### Fixed

- Deliver partner messages with SCAN_PENDING or SCAN_FAILED status when malware scanning is disabled, preventing messages from getting stuck after switching off malware scanning.

## [5.5.0] - 2026-03-23

### Changed

- Update parent from 31.0.0 to 31.4.0

## [5.4.0] - 2026-03-12

### Changed

- Update parent from 30.20.0 to 31.0.0

## [5.3.0] - 2026-03-10

### Changed

- Update parent from 30.19.0 to 30.20.0

## [5.2.0] - 2026-03-05

### Changed

- Update parent from 30.18.0 to 30.19.0

## [5.1.0] - 2026-03-02

### Changed

- Update parent from 30.15.0 to 30.18.0

## [5.0.0] - 2026-01-29

### Changed

- BREAKING CHANGE: the Internal API V3 only supports the new standard headers. The old headers have been removed:
    - bpId (replaced by bp-id)
    - partnerTopic (replaced by partner-topic)
    - messageType (replaced by message-type)
- Added new headers to Internal API V3:
    - partner-external-reference
    - mes-metadata
- Added new headers to Partner API V4:
    - partner-topic
    - partner-external-reference

## [4.9.0] - 2026-01-28

### Changed

- Update parent from 30.14.0 to 30.15.0

## [4.8.0] - 2026-01-26

### Changed

- Update parent from 30.8.0 to 30.14.0

## [4.7.0] - 2026-01-14

### Changed

- Update parent from 30.7.0 to 30.8.0

## [4.6.0] - 2026-01-07

### Changed

- Update parent from 30.6.0 to 30.7.0

## [4.5.0] - 2025-12-23

### Changed

- Update parent from 30.5.0 to 30.6.0

## [4.4.0] - 2025-12-19

### Changed

- Update parent from 30.4.0 to 30.5.0

## [4.3.0] - 2025-12-17

### Changed

- Update parent from 30.3.0 to 30.4.0

## [4.2.0] - 2025-12-16

### Changed

- Update parent from 30.2.0 to 30.3.0

## [4.1.0] - 2025-12-10

### Changed

- Update parent from 30.1.0 to 30.2.0

## [4.0.0] - 2025-12-05

### Changed

- The Message Exchange Service now supports multiple media types for message payloads.
- This version of the library is **breaking** because a new field is needed in the database schema. See the
  file [./jeap-message-exchange-persistence/src/main/resources/db/migration/V4__add_content_type.sql] for a DDL
  script that performs the schema upgrade from version 3 to version 4.0.0.
- Update parent from 30.0.0 to 30.1.0

## [3.5.0] - 2025-12-03

### Changed

- Update parent from 29.4.0 to 30.0.0

## [3.4.0] - 2025-12-02

### Changed

- Update parent from 29.2.0 to 29.4.0

## [3.3.0] - 2025-11-28

### Changed

- Update parent from 28.3.0 to 29.2.0

## [3.2.1] - 2025-11-27

### Changed

- Upgraded Spring Cloud AWS dependencies to version 3.4.1 (from 3.4.0).

## [3.2.0] - 2025-11-21

### Changed

- Added the AWS S3 malware scan plugin module.

## [3.1.0] - 2025-11-14

### Changed

- Update parent from 27.4.1 to 28.3.0

## [3.0.0] - 2025-11-06

### Changed

- Breaking Change
    - **Removed** the PostgreSQL `afterMigrate` script (previously required only for Cloud Foundry).
    - **Updated** Flyway migration path to `db/migration`.
    - **Cloud Foundry deployments are no longer supported** starting with this version.

## [2.37.0] - 2025-10-31

### Changed

- Add new malware scan API, remove non-used kafka malware scan
- Update parent from 27.4.0 to 27.4.1

## [2.36.0] - 2025-10-03

### Changed

- Update parent from 27.3.0 to 27.4.0

## [2.35.0] - 2025-09-29

### Changed

- Update parent from 27.2.0 to 27.3.0

## [2.34.0] - 2025-09-19

### Changed

- Update parent from 27.1.1 to 27.2.0

## [2.33.0] - 2025-09-11

### Changed

- Update parent from 27.1.0 to 27.1.1

## [2.32.0] - 2025-09-10

### Changed

- Update parent from 26.76.0 to 27.1.0

## [2.31.0] - 2025-09-02

### Changed

- Update parent from 26.75.1 to 26.76.0

## [2.30.0] - 2025-08-29

### Changed

- Update parent from 26.74.0 to 26.75.1

## [2.29.0] - 2025-08-27

### Changed

- Added message event logic to signal that an internal client of the message exchange service has posted a new message
  for a business partner

## [2.28.0] - 2025-08-26

### Changed

- Update parent from 26.73.0 to 26.74.0

## [2.27.0] - 2025-08-15

### Changed

- Update parent from 26.72.0 to 26.73.0

## [2.26.0] - 2025-08-05

### Changed

- Update parent from 26.71.0 to 26.72.0

## [2.25.0] - 2025-07-25

### Changed

- Update parent from 26.68.0 to 26.71.0

## [2.24.0] - 2025-07-08

### Changed

- Update parent from 26.67.0 to 26.68.0

## [2.23.0] - 2025-07-04

### Changed

- Update parent from 26.63.0 to 26.67.0

## [2.22.0] - 2025-06-19

### Changed

- Update parent from 26.61.0 to 26.63.0

## [2.21.0] - 2025-06-17

### Changed

- Update parent from 26.57.0 to 26.61.0

## [2.20.0] - 2025-06-13

### Changed

- Update parent from 26.55.0 to 26.57.0

## [2.19.0] - 2025-06-06

### Changed

- Update parent from 26.46.0 to 26.55.0

## [2.18.1] - 2025-04-29

### Changed

- exclude Pacticipants.java from sonar coverage

## [2.18.0] - 2025-04-28

### Changed

- added base pact provider test for the message exchange service
- Update parent from 26.43.2 to 26.46.0

## [2.17.0] - 2025-04-15

### Changed

- Update parent from 26.42.0 to 26.43.2

## [2.16.1] - 2025-04-10

### Changed

- Fix OpenApi response example in MessagePartnerV3Controller

## [2.16.0] - 2025-04-01

### Changed

- Update parent from 26.35.0 to 26.42.0

## [2.15.0] - 2025-03-07

### Changed

- Configure proxy to work around the issue https://github.com/aws/aws-sdk-java-v2/issues/4728 which is coming with the
  aws sdk update
- Update parent from 26.33.0 to 26.35.0

## [2.14.0] - 2025-03-06

### Changed

- Update parent from 26.24.2 to 26.33.0

## [2.13.0] - 2025-02-13

### Changed

- Update parent from 26.23.0 to 26.24.2
- Disable license plugins for MES instances

## [2.12.1] - 2025-02-11

### Changed

- Publish to maven central

## [2.12.0] - 2025-02-10

### Changed

- Update parent from 26.22.4 to 26.23.0

## [2.11.0] - 2025-01-31

### Added

- Prepare repository for Open Source distribution
- Added partner API v3 with the following changes compared to v2 (note that v2 is unchanged)
- The messages list response now includes the following optional elements:
    - `<groupId>`
    - `<partnerTopic>`
- `partnerTopic` is now defined as a query parameter
    - The HTTP headers `partnerTopic` and `partner-topic` have been removed
- Removed Deprecated HTTP Headers
    - `partnerTopic`
    - `partner-topic`
    - `bpId` (use `bp-id` instead)
    - `messageType` (use `message-type` instead)
    - `Messageid` (use `message-id` instead)
- The deprecated query parameter `lastMessageID` (which was a fallback for the correct name `lastMessageId`) has been
  removed

## [2.10.0] - 2025-01-29

### Changed

- Added the possibility to enable the S3 Object malware scan.
- Updated jeap parent from 26.22.2 to 26.22.3

## [2.9.0] - 2025-01-28

### Changed

- Add new S3 object storage fallback repository in order to retrieve messages from an older S3 bucket (read-only)

## [2.8.0] - 2025-01-08

### Changed

- Added the module jeap-message-exchange-service-instance which will instantiate a MES when used as parent project.
- Updated jeap parent from 26.21.1 to 26.22.2

## [2.7.0] - 2024-12-19

### Changed

- Update parent from 26.20.0 to 26.21.1

## [2.6.0] - 2024-12-16

### Changed

- The MES understands both the old headers and the new standard headers on requests (If a request contains both the old
  and the new headers and the values are different, the message is rejected)
    - bpId and bp-id
    - partnerTopic and partner-topic
    - messageType and message-type

- The MES generates both the old header and the new standard header on responses
    - Messageid and message-id

- Updated jeap-spring-boot-parent from 26.17.0 to 26.20.0

## [2.5.2] - 2024-12-03

### Changed

- Changes to accept nonstandard requests for backward compatibility with the B2B hub
    - Accept trailing slashes in resource paths
    - Accept lastMessageID with uppercase ID

## [2.5.1] - 2024-12-03

### Changed

- Fix housekeeping issue with expirationDays parameter which was mistakenly converted into hours

## [2.5.0] - 2024-11-21

### Changed

- Updated jeap-spring-boot-parent from 26.5.0 to 26.17.0

## [2.4.0] - 2024-11-19

### Changed

- Rename response header messageId to Messageid

## [2.3.0] - 2024-11-15

### Changed

- Add header messageId to Partner-API NextMessage response

## [2.2.1] - 2024-11-05

### Changed

- Fixed scheduled housekeeping job not starting because of missing shedlock lock provider bean.

## [2.2.0] - 2024-10-31

### Changed

- Update parent from 26.4.0 to 26.5.0

## [2.1.0] - 2024-10-17

### Changed

- Update parent from 26.3.0 to 26.4.0

## [2.0.0] - 2024-10-15

### Changed

- Removed support for configuring a privileged business partner that is allowed to access partner messages for all
  partners.

## [1.4.1] - 2024-10-11

### Changed

- Set Content-Type in S3 to application/xml

## [1.4.0] - 2024-09-20

### Changed

- Update parent from 26.2.1 to 26.3.0

## [1.3.0] - 2024-09-12

### Changed

- Update parent from 25.4.0 to 26.2.0
- Add @TransactionalReadReplica annotations

## [1.2.0] - 2024-09-06

### Changed

- Update parent from 25.4.0 to 26.0.0

## [1.1.1] - 2024-08-28

### Changed

- Fixed: Lifecycle policies are now correctly applied to all buckets

## [1.1.0] - 2024-08-22

### Changed

- Update parent from 25.2.0 to 25.4.0

## [1.0.0] - 2024-07-30

### Changed

- Initial release
