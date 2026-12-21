# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0).
For unreleased changes, see [changes](changes).

-----------------------------------------------------------------------------

## [2.19.2] - 2026-12-21

### Fixed

* Cromwell provision-out retries fetching outputs when Cromwell reports success before it has recorded them, instead of failing the run


## [2.19.1] - 2026-12-15

### Fixed

* Cromwell provision-out errors now name the missing output field, and failed mapping steps log a stacktrace


## [2.19.0] - 2026-11-13

### Changed

* Java API: SubmitWorkflowRequests now optionally ignore mode as well as equals


## [2.18.0] - 2026-10-22

### Added

* Java API change: add `workflowName` and `workflowVersion` to workflow run status response

### Changed

* Java API: all fields in UnloadFilterExternalId and UnloadFilterWorkflowLabel are now required

### Fixed

* Recursive unloads now only apply when the upstream input file is from the same
  Vidarr instance. (Previously, workflow run recursive unloads would also match
  on input files with the same file ID from other Vidarr instances)


## [2.17.0] - 2026-10-07

### Added

* UPDATE mode for run submissions, updates external keys if matching workflow run is found,
  otherwise does nothing

### Fixed

* OpenAPI documentation for vidarr-external-id filter
* External ID `requested` values now updated only if they are assigned to the workflow run being started
* Correct handling for failure to resolve input IDs


## [2.16.1] - 2026-09-01

### Fixed

* Fix issue with remote deployments where jboss-logging might have gotten out of sync


## [2.16.0] - 2026-09-01

### Added

* API change: add `WorkflowResponse` class

### Changed

* Java API: WorkflowRunStatusResponse is now Integer
* Upgrade Jackson 2 to Jackson 3.1.3
* Reprovisioning now creates new workflow run metadata and appends it to the original metadata.
  The structure is as follows:
  { "submission": {(the original metadata)},
  "reprovision": [{(metadata created for the first reprovision)}, {(second reprovision)}, {etc}]
  }
  The new metadata reassigns all external keys as MANUAL assignments even if the original
  metadata used ALL or REMAINING rules. For this reason, the original metadata is preserved in the
  'submission' block.
  This change fixes an issue with file checksums getting conflated or dropped during reprovisioning.


## [2.15.0] - 2026-06-23

### Changed

* `/api/run/<vidarr ID>` endpoint now returns only the latest version for each external key

### Fixed

* Bug where reattempting reprovisioning set active everything in database to reprovision


## [2.14.0] - 2026-06-17

### Changed

* Adds optional 'originalCompleted' time to ReprovisionRequest, for the purpose of making
  import workflow runs look 'not completed' until they are done loading and reprovisioning
* If an unload request selects one or more workflow runs or downstream workflow runs which are incomplete, the unload will fail with an error message informing which workflow runs need to be dealt with before the unload can proceed.
  
  Note that copy-out requests will proceed as usual. It is possible that a copy-out operation could succeed while an unload with the same filter would fail, as copy-out only returns completed workflow runs and unload now checks all downstream workflow runs.

### Fixed

* 'vidarr-workflow-label' to list of possible filters in /copy-out endpoint

### Upgrade Notes

* Vidarr now runs on Java 21


## [2.13.1] - 2026-05-25

### Fixed

* issue where unload filter `vidarr-workflow-run-label` over-selected runs
* * Fixes a bug where failed Cromwell runs will be polled an execessive number of times; this update will break in-flight workflow runs


## [2.13.0] - 2026-05-20

### Added

* 'vidarr-workflow-label' unload filter
* import and reprovision-out now take an attempt number for reattempting failed reprovisioning

### Changed

* Java API: add optional `excludeWorkflows` array to AnalysisProvenanceRequest to exclude certain workflows when requesting analysis provenance


## [2.12.0] - 2026-04-29

### Added

* Config to exclude specified workflows from `/provenance` requests

### Changed

* SubmitWorkflowResponseConflict now returned when reprovisioning already underway, including id of job underway
  
* load-injected now does not require a workflow definition to be included in the request, if a workflow version matching the name and version is found in the database, it will be filled in.

### Fixed

* Response bodies now returned when importing
  
* Concurrent update issue


## [2.11.2] - 2026-04-01

### Fixed

* More updates for copy-out and unload query performace optimizations


## [2.11.1] - 2026-03-24

### Fixed

* Update copy-out and unload query to use "@>"/contains array operator


## [2.11.0] - 2026-03-16

### Added

* Add configuration option (maxEntitySize) for max request entity size, as default is now 2MB: https://github.com/undertow-io/undertow/pull/1856
  

### Changed

* /import request now locked to a single workflow run, API changes to reflect this


## [2.10.0] - 2026-03-06

### Added

* Add reprovision-out endpoint. This endpoint takes a finished workflow run and launches
  output provisioning on its analysis files to move or otherwise reprocess the files.
* 'import' endpoint that combines load-injected and reprovision
* new input fields `inputChecksumField` and `inputChecksumTypeField` to CromwellOutputProvisioner

### Removed

* `vidarr_consumable_resource_wait_rounds` metric as it is very high cardinality

### Fixed

* synchronize access to max-in-flight by workflow state


## [2.9.0] - 2025-11-26

### Added

* `consumableResources` field to WorkflowRunStatusResponse


## [2.8.1] - 2025-11-20

### Fixed

* Correct case for consumableResources field in workflow run response


## [2.8.0] - 2025-11-12

### Added

* config field to indicate whether this Vidarr accepts workflow run submissions (set to true if field is not present)

### Changed

* Add `consumable_resources` JSON field to workflow run `/api/status` response

### Fixed

* run `lastAccessed` is no longer updated when `/api/run` endpoint is accessed
* Release any held consumable resources when WAITING workflow run is deleted
* Stop tracking `waitRounds` when workflow run is deleted


## [2.7.0] - 2025-10-22

### Added

* `lastAccessed` field to `ProvenanceWorkflowRun` API class

### Fixed

* Fix premature queue reset in aggregate priority scoring
* Fix incorrect priority comparison when launching jobs that have had their priorities lowered


## [2.6.0] - 2025-10-08

### Changed

* Consumable Resources re-check every 1 minute instead of 5


## [2.5.1] - 2025-10-03

### Fixed

* Catching exceptions thrown during consumable resource evaluation


## [2.5.0] - 2025-09-24

### Added

* `hogFactor` config for ranked-max-in-flight (global priority)
* Resource-optimizing priority scorer

### Changed

* Update workflow run lastAccessed timestamp when workflow run is submitted or its status is checked


## [2.4.0] - 2025-09-11

### Added

* new OperationStep for handling HTTP status codes.
  
  * 301 throws a non-recoverable error
  * 400, 404, 500 call the error method and could be reattempted

### Fixed

* Workflow run labels will now drop from the waiting rounds metric after launch
  

### Upgrade Notes

* The new HTTP handling step is used in the CromwellWorkflowEngine and CromwellOutputProvisioner and these changes are not compatible with existing workflow runs.
  
  Any existing workflow runs that were in RUNNING or PROVISION_OUT will be unrecoverable once this upgrade completes.


## [2.3.1] - 2025-08-27

### Fixed

* Fixes bug in manually overriding priority consumable resource


## [2.3.0] - 2025-08-13

### Changed

* Move built-in consumable resources to Built-Ins guide

### Fixed

* Handle blank case id
* Improve error message when file cannot be resolved during input provisioning


## [2.2.0] - 2025-07-04

### Added

* No-Op Workflow Engine for testing and reprovisioning
  
* load-injected endpoint for injecting data without having first calculated the hashes
* Local Output Provisioner for local development and integration testing
  

### Changed

* Clarify in API docs what states a workflow run can have in order to be eligible for deletion

### Fixed

* Performance improvements for cardea case priority cache
* Performance improvements for `all` type priority scorer


## [2.1.3] - 2025-06-18

### Fixed

* Fix vidarr-cache fetch initial cache population exception by returning the default priority


## [2.1.2] - 2025-06-17

### Fixed

* Fix vidarr-cardea input parsing of case id and update its prometheus metric to tracking unknown case ids rather than parse errors
* Bug where recovering a workflow run in preflight where all operations were succeeded caused the workflow run to get stuck


## [2.1.1] - 2025-06-11

### Fixed

* Update vidarr-cardea `url` to `baseUrl`


## [2.1.0] - 2025-06-10

### Added

* Add vidarr-cardea plugin to get workflow run priority from Cardea case id

### Changed

* Clarify filter usage for copy-out and unload


## [2.0.2] - 2025-04-24

### Fixed

* Bug in where workflow runs would hang at provision out with all operations SUCCEEDED when the workflow run was recovered and only some operations were SUCCEEDED and others were FAILED/PLUGIN_RUNNING


## [2.0.1] - 2025-04-16

### Fixed

* `vidarr_cromwell_failed_requests` counter was incrementing incorrectly


## [2.0.0] - 2025-04-08

### Fixed

* fix versioning


## [1.0.0] - 2025-04-08

### Fixed

* Fix versioning


## [0.23.0] - 2025-04-08

### Changed

* * Redesign `WorkflowEngine` and `Provisioner` APIs to be fluent rather than callbacks


## [0.22.1] - 2025-03-21

### Fixed



## [0.22.0] - 2025-03-06

### Added

* Inhibit workflow run launch if AutoInhibit alert contains workflow run ID in its job or scope

### Fixed

* Fixed error when submitting a workflow run with `retry` arguments syntax


## [0.21.0] - 2024-11-19

### Added

* Support for multiple checksum algorithms
  

### Fixed

* Account for Cromwell server issue
  


## [0.20.1] - 2024-09-17

### Fixed

* Security updates


## [0.20.0] - 2024-05-28

### Changed

* Allow manually overriding max inflight by workflow via posting Vidarr workflow run ids to consumable-resource/max-in-flight-by-workflow/allowed

### Fixed



## [0.19.1] - 2024-05-08

### Fixed

* fix bad recovery tracking
  
* Fix calculated workflow output directory to be unique
  * Directory where workflows calculated used to be a single directory `output`
  * Changed so that directory has unique identifier to avoid file already exists errors with
* Fix broken recovery logic present from v0.19.0
  


## [0.19.0] - 2024-03-18

### Added

* * Add a new priority-based consumable resource
* Add an optional output directory argument specifically for vidarr-cli
  * Allows user to choose output directory for test outputs
  * This is an optional argument
  * Default behaviour is to output to tmp directory

### Changed

* Expand External ID resolution errors

### Fixed

* Fix vidarr run last_accessed field
  * Change so field is set when run is submit (not only on inital loading)
  * Field is now exported at the api/run/<hash> endpoint


## [0.18.1] - 2024-02-15

### Fixed

* Make priority resource optional


## [0.18.0] - 2024-02-14

### Added

* * Provide more information to consumable resources (the database workflow run creation time and max-in-flight-per-workflow)
* * Allows setting checking order on conumable resources
* * Allow retrying workflow runs that fail during provision-out
* * Adds a manual override consumable resource
* * Add tracing API for consumable resources

### Changed

* * Make `JsonPost` available to plugins

### Fixed

* Fix vidarr docs
* Fix vidarr logging
* Fix vidarr-sh modules export
  * This allows vidarr-sh to be used with vidarr-cli


## [0.17.2] - 2023-10-25

### Fixed

* UnloadResponse in pluginapi reflects current usage


## [0.17.1] - 2023-10-03

### Fixed

* Ensure that all workflow runs can optionally be submitted with priority
  * determines the order in which runs are allocated resources


## [0.17.0] - 2023-10-03

### Changed

* Accept hashes in vidarr instance name portion of Vidarr hash IDs

### Fixed

* Correct type checking of floating point JSON values
* Clarify admin guide


## [0.16.0] - 2023-08-22

### Changed

* error message for invalid consumable resource priority value, to clarify valid priority values
* Check whether each consumable resource is required as input from the submitter


## [0.15.1] - 2023-08-17

### Fixed

* issue with deploying updated verison of flyway-core by reverting it to known good version


## [0.15.0] - 2023-08-17

### Added

* priority as a consumable resource on all Vidarr targets


## [0.14.0] - 2023-08-04

### Added

* Parsing for full Vidarr workflow run IDs in the vidarr-workflow-run-id unload filter

### Fixed

* Copy-out & unload correctly format empty accessoryFiles as `{}` rather than
  null, allowing load to accept the output
  
* Return correct status code for workflow creation/update


## [0.13.0] - 2023-06-12

### Added

* Added optional consumable resource "priority" which can be used to specify the order in which workflow runs are allocated resources

### Changed

* Provenance requests for LATEST version now return the version with the most recent `requested` date, not the most recent `created` date.


## [0.12.0] - 2023-03-07

### Fixed

* Patch security vulnerability and upgrade other dependencies


## [0.11.1] - 2023-02-06

### Fixed

* Fix OpenAPI syntax error


## [0.11.0] - 2023-01-26

### Added

* Provide a loadable file with sample provenance data

### Changed

* Removed `/waiting` endpoint, as it isn't useful to our users, and errors in dev and production
* Remove Niassa plugin

### Upgrade Notes

* Update code to use Java 17 features


## [0.10.0] - 2022-11-03

### Added

* Add workflow ID to GET `/api/workflow/{name}/{version}` API endpoint. This can be used for deleting workflow runs by `vidarr-workflow-id`.
* Adds recovery-failures API endpoint which returns workflow run ids of any runs which failed to recover from the database on restart.

### Changed

* Wraps a significant chunk of DatabaseBackedProcessor.recover() in try-catch Exception block. This changes the error handling of SQLException on startup for now. Intend to fix this in a later release.

### Fixed

* Fixes Cromwell provision-out retry behaviour to account for situation where cromwell does not return an ID.


## [0.9.1] - 2022-09-14

### Fixed

* Fix bug where Vidarr workflow runs were not recorded as FAILED if the Cromwell workflow run failed and debugging workflows was turned on


## [0.9.0] - 2022-09-08

### Added

* Adds debug calls to cromwell workflow engine and output provisioner config
* * Adds a new `retry` type that allows a workflows that fail to be retried with different arguments

### Fixed

* ### Fixed
* Fixes Provision In phase not logging recovery information in a useable format.
* Fixes uncaught exceptions interrupting db-backed recovery.


## [0.8.1] - 2022-08-03

### Fixed

* Bugfix for null cromwell ids getting stuck in check() loop
* Readability of AutoInhibit alert messages
* Exclude calls from metadata unless we know the workflow run is failed for performance reasons
* Update integration tests:
  * Move testdata to new resource path to prevent classpath collision
  * Update database integration tests to use same postgresql version as other ITs and Vidarr deploys
* Use explicit versions for Jackson dependencies instead of the version range that dependabot suggested


## [0.8.0] - 2022-06-21

### Added

* Add index on Niassa's workflowRunSWID to `workflow_run` table
* Add an index on `analysis(analysis_type)` and `analysis(hash_id)` to improve the performance of matching submitted requests to existing workflow runs

### Changed

* Changed the EXTENSION_TO_METADATA mapping in CromwellOutputProvisioner to include .crai and .cram extensions.
* Bump jooq from 3.14.0 to 3.16.5
  Bump rest-assured packages from 4.4.0 to 5.0.0
  Bump jackson dependencies

### Fixed



## [0.7.0] - 2022-04-04

### Added

* Add configuration for Dependabot

### Changed

* Do case-insensitive matching for Prometheus Alertmanager alerts

### Fixed

* Fix issue where unloading a file and loading in a new file with the same hash_id would cause the old file path to be used.


## [0.6.0] - 2022-03-17

### Added

* Index on niassa-file-accession

### Changed

* Clarify design and configuration for prometheus plugin to throttle on AutoInhibit alerts

### Fixed

* Deduplicate migration file paths


## [0.5.0] 2022-01-28

### Added
* Return IDs of deleted workflow runs in unload endpoint (#134)

### Changed
* Update getWorkflowVersion output so that it can be posted to addWorkflowVersion (#137)
* Clarify variable names in computeWorkflowRunHashId (#140)
* Add to inflight count during recovery (#139)

### Fixed
* AddWorkflowVersion for an existing workflow + version should succeed if the request is identical to the existing workflow verison, and fail otherwise (#142)
* Fix recursive unload, and fix hash calculation in load (#141)
* Max-In-Flight bugfixes (#138)

## [0.4.12] 2022-01-07

### Changed
* [GP-3106] Switch workflow run and active operation ids to bigint (#136)

### Fixed
* Return a match earlier in the submission process when in no launch mode (dry run)

## [0.4.11] 2021-12-08

### Fixed
* Release semaphore/lock if sftp fails and perform all sftp work in synchronously
* Give more informative error message when input ID resolution fails (#132)

## [0.4.10] 2021-11-09

### Fixed
* Insert the full workflow run ID as a directory in the symlink path, and use that symlinked path as the canonical path for the analysis record (#131)

## [0.4.9] 2021-11-04

### Changed
* Upgrade git code formatter plugin to work with Java 16 (#129)
* Count number of errors when returning provenance records
* Change name to workflowName for consistency
* Bind more params in InsertInto statements

### Fixed
* GP-2851 fix external IDs comparison for MANUAL external keys (#130)
* GP-2854 find the correct output provisioner for a given workflow output data type
* Fix imports

## [0.4.8] 2021-10-07

### Changed
* Wrap repeated response generation code in functions
* Clarify how to configure otherServers

### Fixed
* Fix submission error ZonedDateTime not supported by default (#126)
* GP-2799 fix error merging pinery keys; test DatabaseBackedProcessor (#121)
* Bind user-provided parameters in Main.java to prevent SQL injection attacks
* [GP-2790] Switch to discovering external ids using ExtractInputExternalIds (#123)

## [0.4.7] 2021-09-10

### Added
* Integration tests with very bad data

### Fixed
* [GP-2790] Internal ID processing fixes (#119)

## [0.4.6] 2021-07-28

### Added
* Add GET workflow version endpoint (#114)
* Add antatomy of a submission
* [GP-2720] BasicType Unit Tests (#115)
* [GP-2720] OutputType unit tests (#113)
* More integation tests (#111)
* [GP-2720] Unit Tests for InputType (#97)
* Add some API integration tests (#99)

### Changed
* Update database schema permissions on create (#117)
* [GP-2743] Reduce magic strings (#116)
* Move dependency-plugin config outside <executions> (#112)
* Improve performance of `/api/status` endpoint
* Improve PAM input label (#108)

### Fixed
* Fix provenance endpoint for latest versions
* Only update workflow if values are different (#110)
* Fix URL in documentation

## [0.4.5] 2021-06-04

### Added
* Semaphores for mkdirs in NiassaOutputProvisioner (#105)

### Changed
* Remove version export restriction

## [0.4.4] 2021-06-03

### Changed
* Change version query generation to avoid SQL error
* Make attribute names embedded in the query
* Add index to `analysis_external_id` table

## [0.4.3] 2021-06-02

### Added
* Create directory entries in Cromwell ZIP
* Expand details for writing plugins
* Add notes about zero-length types from discussion

### Changed
* Allow really large unload queries
* Pass through stderr from calculate script

## [0.4.2] 2021-05-27

### Added
* Allow comparison script to stdout/stderr
* Provide more details for submission errors

### Fixed
* Ensure workflow exists before adding wf definition (#90)

## [0.4.0] 2021-05-25

### Added
* Create an endpoint to access a single workflow
* Include more Cromwell failure information
* Add Víðarr design document and fix spelling in documentation
* Add support for optional outputs
* Add URL parameters to OpenAPI documentation (#83)
* Add Prometheus Alertmanager consumable resource (#79)

### Changed
* Bump junit from 4.11 to 4.13.1
* Print version at end of release script

### Fixed
* Remove testcontainers dependency as it's not playing well with modules (#89)
* Prevent load/unload requests from stacking up
* Fix read locking bug
* pom updates for testing (#86)
* Make foreign key column not null (#82)
* Fix bug where new workflow definitions are not created

## [0.3.0] 2021-05-10

### Added
* Add better error context information
* [GP-2673] Niassa Migration WorkflowEngine & OutputProvisioner (#57)
* Add more indices
* add Git Code Format Maven Plugin (#65)
* Add names to pom files

### Changed
* Redesign provider interfaces
* Redesign add workflow version endpoint
* Always use jOOQ transaction layer

### Fixed
* Check for duplicate external keys on load
* Fixes comparison bug in BaseProcessor (#75)
* Fixes bug on scheduling tasks from raw input (#74)
* Fix bug in output list handling

## [0.2.0] 2021-04-28

### Changed
* Add default constructor for InFlightValue
* Add classes used by Shesmu to deserialize max-in-flight data; use InFlightValue instead of Pair to store results
* formatting
* Open more packages to Jackson for reflection
* Move bulk version requests to public API package

## [0.1.3] 2021-03-25

### Added
* Add load/unload functionality
* Add DTOs for unloaded data
* Add URL field to analysis DTO
* Add Jackson `java.time` support
* Add externally-visible work contract to interface
* Add DB states directory with a DB state for workflow runs waiting on resources
* Endpoint for all waiting workflows
* Add Shesmu Style XML for IntelliJ, with documentation; apply Shesmu Style to MaxInFlight code changes
* Add max-in-flight endpoint to the Vidarr server

### Changed
* Update MIME types
* Upgrade server-utils to 1.0.4
* Autoformatting
* Rearrange code formatting
* Include attempt in operation DTO

### Fixed
* Unify workflow run hash computation
* Fix analysis DTO and endpoints to match
* Add missing database constraints
* Ensure that workflow run start time is written
* Make sure all type support equals
* Fix incorrect workflow run hash generation
* Force new workflow version to have parameters
* Provide better deserialization errors
* Fix contract bug in Cromwell output provisioner and workflow engine
* Fix analysis ID regexp
* force brackets (#46)

## [0.1.2] 2021-03-01

### Added
* Allow reattempting unstarted workflows
* Add output chunking for Cromwell provisioner
* Add documentation about Vidarr identifiers
* Add operation's phase to database
* Add `equals` and `hashCode` that ignore attempt

### Changed
* Remove unloader interface that needs redesign
* Move validateLabels to static context for future reuse
* Change `externalIds` to `externalKeys`
* Have failed operations trigger consumable resources release
* Append to array list rather than setting
* Show engine phase in human-readable format
* Log exceptions using logging infrastructure
* Allow null labels

### Fixed
* Fix provenance workflow run DTO
* Fix typo in JavaDoc
* Fix another NPE related to labels
* prepared for next development iteration

## [0.1.1] 2021-02-24

### Changed
* Change Cromwell engine parameter type parsing
* Apply automatic code cleanups
* Autoformatting
* Include default JVM Prometheus exports
* Refactor `DatabaseBackedProcessor.submit`
* Configure for deployment

### Fixed
* Fix accessory workflow file hash
* Fix bugs in input ID handling and hashing
* prepared for next development iteration

## [0.1.0] 2021-02-11

### Added
* Create consumable resource infrastructure
* Add DTOs for `/api/targets` and `/api/workflows`
* Add release script
* Add additional DTOs
* Setup GitHub Actions
* Add a guide to workflow types and fix errors
* Write documentation
* Create overall operation status
* Add `/api/status` endpoint to list all active workflows
* Add Niassa workflow language
* Add debug information from Cromwell
* Add support for debugging information to be exported
* Implement database layer and server
* Create workflow test infrastructure
* Create server infrastructure
* Initial skeleton

### Changed
* Allow multiple files in a workflow
* Allow deleting failed workflow runs
* Handle null during start up recovery
* Return more helpful errors on invalid workflow metadata
* Sort members and table columns
* Rearrange webservice API classes
* Build jOOQ classes using Maven Docker
* Remove tagged unions in output types
* Change engine arguments to be any JSON type
* Check for lack of engine parameters
* Handle engine parameters for Cromwell workflow engine
* Handle generic types in body handler
* Remove support for optional parameters
* Allow restarting failed workflows
* Allow bulk update of external IDs
* Set theme jekyll-theme-slate
* Serialise database writes
* Autoformatting
* Allow no child operations in workflow run phase
* Use Hikari connection pooling
* Allow use of raw workflow for Cromwell provision out

### Fixed
* Fix release script permissions
* Remove unused tables
* Fix erroneous operation status as `WAITING`
* Fix running status
