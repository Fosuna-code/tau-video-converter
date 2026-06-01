# SPECS.md — Backend Functional Lifecycle Specification

## 0. Scope

This document defines the functional lifecycle requirements for users, movies, assets, playback authorization, moderation, cleanup, notifications, audit/security logging, and GraphQL API behavior.

Current infrastructure assumptions:

* Backend uses GraphQL.
* Auth uses HTTP-only cookies with JWT access/refresh tokens.
* Redis is available for rate limiting and token/session support.
* PostgreSQL is the source of truth.
* Celery is available for async jobs, cleanup, email outbox dispatch, poster processing, and maintenance tasks.
* S3 bucket is private.
* Posters are delivered through CloudFront with public CDN URLs and private S3 origin.
* HLS video playback is protected by backend authorization. Backend must not proxy video bytes.
* HLS video processing is performed by a separate trusted service through webhook callbacks.

Out of scope for this document:

* Frontend implementation details.
* The HLS/video processing service implementation.
* Full non-functional requirement targets, except where required for safe functional behavior.
* Formal privacy/legal policy wording, although privacy-policy items are flagged.

---

## 1. Key Architectural Decisions

### 1.1 RBAC model

Roles:

* `REGULAR_USER`
* `DIRECTOR`
* `SYSADMIN`

Rules:

* No anonymous app access except the landing page.
* Only confirmed, active users can log in and use normal app functionality.
* Regular authenticated users can see only playable published movies.
* Directors can CRUD their own movies.
* Sysadmins can read/update/delete all movies but cannot create movies.
* Sysadmins can promote `REGULAR_USER -> DIRECTOR` and demote `DIRECTOR -> REGULAR_USER`.
* Sysadmins cannot promote any account to `SYSADMIN` through the GraphQL API.
* Sysadmin creation/promotion is out-of-band.

### 1.2 Movie visibility and technical readiness are separate

A movie is visible to regular users only when:

```text
movie.visibility_status == PUBLISHED
AND movie.deleted_at IS NULL
AND movie.active_asset.status == HLS_READY
AND movie.owner.status == ACTIVE
```

Technical readiness is determined by the trusted HLS processor webhook, not by Director/Sysadmin manual action.

### 1.3 Bounded asset versioning

Movie assets must not be overwritten in a way that breaks active playback.

Rules:

* Replacements create pending/new asset state while current active HLS remains available.
* Regular users always consume `movie.active_asset_id` at authorization time.
* Previous HLS assets are retained for a configurable grace period, default 7 days.
* Failed/pending artifacts are cleaned by Celery after a shorter retention window, default 72 hours.

### 1.4 Deletion is soft first, purge later

Movie/user deletion is not immediate physical deletion.

Rules:

* Soft deletion hides the entity immediately.
* Grace periods default to 7 days and are configurable.
* Grace expiration transitions to `PURGE_PENDING` / `WIPEOUT_PENDING`.
* Celery performs destructive cleanup.
* Cleanup must be idempotent and resumable.

### 1.5 Backend enforces access; media delivery avoids backend bytes

* Backend issues playback authorization only after auth/RBAC/lifecycle checks.
* Backend must never proxy HLS video bytes.
* S3 bucket remains private.
* Raw MP4 is processor-only.
* HLS access is issued for the active asset prefix, not per segment.
* Existing issued access expires naturally by TTL.

### 1.6 Audit and security logging

* All sensitive lifecycle transitions must be audit logged.
* Audit logs are append-only from product code.
* Sensitive data must not be stored in logs.
* General audit logs store hashed IPs.
* Dedicated security/abuse tables may store full IPs for blocklisting/rate limiting with retention policy.

### 1.7 Email delivery uses outbox + Celery

* Important transactional/security/lifecycle emails are written to a DB-backed outbox inside the same transaction as the source state change.
* Celery consumes the outbox.
* Email sending is retryable and idempotent.
* Email delivery failure must not roll back lifecycle state.

---

## 2. Domain Model Additions / Refactors

Names are indicative. Existing models may be refactored to satisfy these invariants.

### 2.1 User

Required fields/concepts:

```text
id
email
password_hash
role: REGULAR_USER | DIRECTOR | SYSADMIN
status: EMAIL_PENDING | ACTIVE | SUSPENDED | DELETION_PENDING | WIPEOUT_PENDING | DELETED
email_verified_at
token_version
created_at
updated_at
deleted_at
purge_after
purged_at / anonymized_at
wipeout_status
wipeout_attempt_count
wipeout_error_code
```

Rules:

* Login requires `status == ACTIVE` and `email_verified_at IS NOT NULL`.
* Sensitive events increment `token_version` and revoke sessions.
* Final wipeout anonymizes/tombstones the user instead of hard deleting the primary row.
* Privacy policy must later define exactly what is deleted vs anonymized.

### 2.2 UserSession

```text
id
user_id
refresh_token_hash
refresh_token_family_id
token_version
created_at
last_used_at
expires_at
revoked_at
revoked_reason
ip_hash
user_agent_hash
```

Rules:

* Refresh-token rotation is mandatory.
* Each refresh token is single-use.
* Reuse detection revokes the affected session family.
* Role/password/email/deletion/suspension events revoke all sessions for target user.

### 2.3 OneTimeActionToken

```text
id
user_id
action_type
token_hash
expires_at
used_at
created_at
request_ip_hash
request_user_agent_hash
```

Action types:

```text
CONFIRM_EMAIL
CHANGE_EMAIL
CHANGE_PASSWORD
RESET_PASSWORD
REQUEST_ACCOUNT_DELETION
CANCEL_ACCOUNT_DELETION
```

Rules:

* Store only token hashes.
* Tokens are single-use and short-lived.
* Consumption is transactional.
* Token issuance and consumption are rate limited.

### 2.4 Movie

```text
id
director_id
title
description
release_year
language
content_rating optional
content_warnings optional
visibility_status
previous_visibility_status
visibility_hold_reason
active_asset_id
poster_asset_id
published_at
deleted_at
deleted_by_id
deleted_by_role
purge_after
purge_status
appeal_status
created_at
updated_at
```

Visibility statuses:

```text
DRAFT
PUBLISHED
UNPUBLISHED
SOFT_DELETED
OWNER_DELETION_HELD
OWNER_ROLE_HELD
PURGE_PENDING
PURGED
```

Rules:

* Regular catalog queries return only `PUBLISHED + HLS_READY + not deleted + owner ACTIVE`.
* Directors use management queries to see their own lifecycle states.
* Sysadmins use admin queries to see all lifecycle states.
* Every transition into `PUBLISHED` must run full publish validation.

### 2.5 MovieAsset

```text
id
movie_id
version_number
source_asset_id nullable
raw_mp4_key
raw_retained_until
hls_prefix
hls_manifest_key
asset_status
processing_job_id
processor_version
encoding_profile
duration_seconds
renditions_json
video_codec_summary
audio_codec_summary
processed_at
activated_at
s3_delete_status
created_at
updated_at
```

Asset statuses:

```text
NO_ASSET
RAW_UPLOAD_PENDING
RAW_UPLOADING
RAW_UPLOADED
PROCESSING_QUEUED
PROCESSING
RETRY_SCHEDULED
HLS_READY
PROCESSING_FAILED
CANCEL_REQUESTED
CANCELLED
DELETE_PENDING
DELETED_FROM_S3
PURGED
```

Rules:

* Raw MP4 is processor-only.
* Duration and technical metadata come only from trusted processor webhook.
* HLS output must use immutable/non-colliding prefixes.
* Active playback must not break during replacement or reprocessing.

### 2.6 PosterAsset

```text
id
movie_id
input_key optional
compressed_key
cloudfront_url
status
created_at
processed_at
failed_at
s3_delete_status
```

Statuses:

```text
POSTER_UPLOAD_RECEIVED
POSTER_PROCESSING
POSTER_READY
POSTER_FAILED
POSTER_DELETE_PENDING
POSTER_DELETED
```

Rules:

* Posters are compressed by Celery, not by the video service.
* Active poster switches only after `POSTER_READY`.
* Poster updates auto-apply on successful compression/storage.
* Failed poster processing leaves current poster untouched.
* Posters are served through public CloudFront URLs backed by private S3 origin.

### 2.7 Category

```text
id
name
slug
description optional
status or is_active
created_at
updated_at
deactivated_at
```

Rules:

* Sysadmins manage categories.
* Directors can assign one or more active categories to own movies.
* Publishing requires at least one active category.
* Category deactivation does not unpublish existing movies.
* Inactive categories are removed from filters and cannot be newly assigned.
* If editing categories, final submitted set must contain at least one active category and no inactive categories.
* Title/description/poster edits must not be blocked just because historical categories are inactive.

### 2.8 UserMovieProgress

```text
id
user_id
movie_id
asset_id
position_seconds
duration_seconds
percent_complete
status
first_started_at
last_watched_at
completed_at
cleared_at
updated_at
```

Statuses:

```text
IN_PROGRESS
COMPLETED
CLEARED
```

Rules:

* Private to the user.
* One row per user/movie.
* No playback session table is required.
* Frontend may write progress every 120 seconds and on pause/end/completion.
* Resume only when stored `asset_id == movie.active_asset_id`.
* Progress is retained when movie is unpublished/soft-deleted and hidden from normal history responses.
* Progress is cleaned/anonymized only when movie is permanently purged or user clears/deletes account.

### 2.9 Analytics Aggregates

Director-visible aggregate analytics:

```text
total_watch_seconds
total_watch_hours
approximate_view_count
unique_viewer_count if privacy policy allows
completion_count
completion_rate
average_progress_percent
last_watched_at
```

Rules:

* Directors can see aggregate analytics for their own movies.
* Directors cannot see individual user progress or identities.
* Sysadmins can see aggregate platform/movie analytics.
* After movie purge, Director-facing analytics disappear.
* Platform may retain anonymized aggregate totals.

### 2.10 AuditEvent

```text
id
event_type
actor_user_id nullable
actor_role nullable
target_type
target_id
request_id
ip_hash
user_agent_hash
metadata_json
created_at
```

Rules:

* Append-only from product code.
* No GraphQL mutation may edit/delete audit events.
* Never store passwords, tokens, JWTs, refresh tokens, presigned URLs, secret keys, or authorization headers.

### 2.11 SecurityEvent / AbuseSignal / IpBlocklist

Security events may store raw IPs where needed for abuse prevention.

```text
SecurityEvent:
  id
  raw_ip
  normalized_ip
  user_id nullable
  event_type
  reason
  severity
  request_id
  retention_until
  created_at
```

```text
IpBlocklist:
  id
  ip_or_cidr
  block_type: AUTOMATIC | MANUAL
  reason
  severity
  created_by_user_id nullable
  expires_at nullable
  is_active
  created_at
  lifted_at nullable
  lifted_by_user_id nullable
```

Rules:

* Redis handles online rate limiting.
* Postgres stores durable security/abuse facts.
* Blocklisting supports automatic temporary blocks and Sysadmin manual blocks.

### 2.12 EmailOutbox

```text
id
recipient_user_id
recipient_email
email_type
target_type
target_id
deduplication_key
payload_json
status: PENDING | SENDING | SENT | FAILED | RETRYING | CANCELLED
attempts
next_attempt_at
provider_message_id
last_error_code
created_at
sent_at
```

Rules:

* Insert outbox row in same DB transaction as lifecycle state change.
* Celery consumes pending rows.
* Use deduplication keys to avoid duplicate emails.

### 2.13 IdempotencyKey

```text
id
user_id
operation_name
idempotency_key
request_hash
response_json
status: PENDING | COMPLETED | FAILED
created_at
expires_at
```

Rules:

* Required for high-impact state-changing mutations.
* Not required for queries, playback access, or preview access.
* Same user + operation + key + same payload returns original/current result.
* Same key with materially different payload returns `IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD`.
* Retention window defaults to 24-72 hours and is cleaned by Celery.

---

## 3. GraphQL Access Model

### 3.1 Deny by default

All queries/mutations are denied unless explicitly authorized by:

* authentication state
* account status
* role
* ownership
* lifecycle state
* service-layer policy

Normal access requires:

```text
user.status == ACTIVE
AND user.email_verified_at IS NOT NULL
AND token/session version is current
```

### 3.2 Query groups

```graphql
type Query {
  viewer: User

  movies(filter: MovieCatalogFilter, pagination: PaginationInput, sort: MovieSort): MovieConnection!
  movie(id: ID!): Movie

  myMovies(filter: MyMovieFilter, pagination: PaginationInput): MovieConnection!
  myMovie(id: ID!): Movie

  adminMovies(filter: AdminMovieFilter, pagination: PaginationInput): MovieConnection!
  adminMovie(id: ID!): Movie

  myWatchHistory(pagination: PaginationInput): WatchHistoryConnection!
  myContinueWatching(pagination: PaginationInput): WatchHistoryConnection!

  adminUsers(filter: AdminUserFilter, pagination: PaginationInput): UserConnection!
  adminAuditEvents(filter: AuditEventFilter, pagination: PaginationInput): AuditEventConnection!
  adminSecurityEvents(filter: SecurityEventFilter, pagination: PaginationInput): SecurityEventConnection!
  adminCleanupFailures(filter: CleanupFailureFilter, pagination: PaginationInput): CleanupFailureConnection!
  adminProcessingJobs(filter: ProcessingJobFilter, pagination: PaginationInput): ProcessingJobConnection!
}
```

Rules:

* `movies` / `movie` are normal catalog queries and expose only visible/playable movies.
* `myMovies` exposes Director-owned lifecycle states.
* `adminMovies` exposes all lifecycle states to Sysadmins.
* Hidden/deleted/recoverable movies must not appear in catalog queries.

### 3.3 Mutation groups

Indicative mutations:

```graphql
type Mutation {
  login(input: LoginInput!): AuthPayload!
  logout: Boolean!
  refreshSession: AuthPayload!

  requestEmailConfirmationResend(input: EmailTokenRequestInput!): GenericOkPayload!
  confirmEmail(input: ConfirmTokenInput!): GenericOkPayload!
  requestPasswordReset(input: PasswordResetRequestInput!): GenericOkPayload!
  confirmPasswordReset(input: ConfirmPasswordResetInput!): GenericOkPayload!
  requestEmailChange(input: EmailChangeRequestInput!): GenericOkPayload!
  confirmEmailChange(input: ConfirmTokenInput!): GenericOkPayload!
  requestAccountDeletion(input: IdempotentInput!): GenericOkPayload!
  cancelAccountDeletion(input: ConfirmTokenInput!): GenericOkPayload!

  createMovie(input: CreateMovieInput!): MoviePayload!
  updateMovieMetadata(input: UpdateMovieMetadataInput!): MoviePayload!
  publishMovie(input: PublishMovieInput!): MoviePayload!
  unpublishMovie(input: UnpublishMovieInput!): MoviePayload!
  deleteMovie(input: DeleteMovieInput!): MoviePayload!
  restoreMovie(input: RestoreMovieInput!): MoviePayload!

  createMovieUploadIntent(input: CreateMovieUploadIntentInput!): UploadIntentPayload!
  completeMovieUpload(input: CompleteMovieUploadInput!): MovieAssetPayload!
  retryMovieProcessing(input: RetryMovieProcessingInput!): ProcessingJobPayload!
  promoteMovieAsset(input: PromoteMovieAssetInput!): MoviePayload!

  updateMoviePoster(input: UpdateMoviePosterInput!): PosterAssetPayload!

  requestMoviePlaybackAccess(movieId: ID!): MoviePlaybackAuthorizationPayload!
  requestMoviePreviewAccess(movieId: ID!): MoviePlaybackAuthorizationPayload!

  updateMyMovieProgress(input: UpdateMovieProgressInput!): UserMovieProgressPayload!
  clearMyMovieProgress(movieId: ID!): GenericOkPayload!
  clearMyWatchHistory: GenericOkPayload!

  submitMovieDeletionAppeal(input: SubmitMovieDeletionAppealInput!): MovieDeletionAppealPayload!
  reviewMovieDeletionAppeal(input: ReviewMovieDeletionAppealInput!): MovieDeletionAppealPayload!

  changeUserRole(input: ChangeUserRoleInput!): UserPayload!
  suspendUser(input: SuspendUserInput!): UserPayload!
  unsuspendUser(input: UnsuspendUserInput!): UserPayload!
  transferMovieOwnership(input: TransferMovieOwnershipInput!): MoviePayload!
  createIpBlock(input: CreateIpBlockInput!): IpBlockPayload!
  liftIpBlock(input: LiftIpBlockInput!): IpBlockPayload!
}
```

### 3.4 High-impact mutations require idempotency keys

Required for:

* create/update major movie lifecycle mutations
* upload intent / complete upload
* retry/promote processing
* publish/unpublish/delete/restore movie
* submit/review appeals
* transfer ownership
* account deletion/cancellation
* role changes
* suspension/unsuspension
* IP block creation/lift
* security token action requests where appropriate

Not required for:

* normal queries
* playback access issuance
* preview access issuance

---

## 4. Movie Lifecycle

### 4.1 Creation and metadata

Director creates movie:

```text
visibility_status = DRAFT
active_asset_id = null
poster_asset_id = null
```

Directors may live-edit normal metadata on published movies if the movie remains publish-valid.

Published movie metadata update must reject:

* empty required title
* empty required description
* missing/invalid poster
* invalid category assignments
* any change that violates publish validation

### 4.2 Publish validation

Every transition into `PUBLISHED` must validate:

```text
actor is ACTIVE Director
actor owns movie
movie is not deleted/held/purge-pending
movie.visibility_status in DRAFT | UNPUBLISHED
active_asset_id is set
active_asset.status == HLS_READY
HLS manifest/prefix present
title present
description present
poster_asset.status == POSTER_READY
at least one active category
```

Content rating is optional in MVP but field must exist.

### 4.3 Upload and processing

Flow:

```text
Director requests upload intent
  -> backend creates MovieAsset RAW_UPLOAD_PENDING with server-generated S3 key
  -> frontend uploads raw MP4 directly to private S3
  -> frontend calls complete upload
  -> backend verifies object with S3 HeadObject
  -> asset becomes RAW_UPLOADED
  -> processing job is queued
```

Rules:

* Frontend completion alone is not trusted.
* Backend verifies object exists, expected key, size, content type, and state.
* Raw upload intent expires, default 60 minutes.
* HLS readiness is set only by trusted processor webhook.
* Webhook must validate authentication, movie/asset/job relation, expected transition, idempotency, and non-stale attempt.

### 4.4 Replacement assets

When replacing video for an existing movie:

* Current active asset remains active.
* New upload/process attempt cannot break active playback.
* New `HLS_READY` asset requires explicit promotion by Director/Sysadmin.
* Previous active HLS is retained for 7 days by default.

### 4.5 Processing retries

Automatic retries:

* allowed for transient failures only
* exponential backoff
* bounded max retries, default 2-3

Transient examples:

* network timeout
* S3 temporary read/write failure
* processor unavailable
* internal service error

Permanent examples:

* corrupted MP4
* unsupported codec/container
* duration exceeds limit
* missing required video stream
* invalid file signature

Manual retry:

* Director may retry own failed/retryable asset while raw MP4 exists.
* Retry obeys Director processing quotas.
* If raw MP4 is gone, return `PROCESSING_RAW_ASSET_MISSING`.

### 4.6 Reprocessing

Trigger policy:

* Director: may retry failed/retryable own processing while raw exists.
* Sysadmin: may trigger support/maintenance reprocessing.
* System/Celery: may run automated encoding profile campaigns.

Automated reprocessing semantics:

* Current HLS remains untouched during processing.
* Processor writes to a temporary/new output prefix.
* On success, backend atomically updates active output metadata.
* On failure, existing active playback remains unchanged.

Campaigns:

* support dry-run
* snapshot candidates at dry-run
* revalidate every candidate at execution
* Sysadmin can start/pause/resume/cancel
* bypass Director quotas
* obey global/campaign capacity limits
* notify Directors only if action is required or movie state materially changes

---

## 5. Poster Lifecycle

Flow:

```text
Director uploads poster
  -> backend validates RBAC/ownership/basic file constraints
  -> creates PosterAsset POSTER_UPLOAD_RECEIVED
  -> enqueues Celery compression task
  -> Celery strips metadata, normalizes/compresses, writes to S3
  -> PosterAsset becomes POSTER_READY
  -> movie.poster_asset_id atomically switches to new poster
  -> previous poster enters delete-pending retention
```

Rules:

* Do not use video service.
* Current poster remains active until new poster is ready.
* Failed poster task leaves current poster untouched.
* Poster update auto-applies on success.
* Stored poster keys are immutable/versioned.
* Feed returns CloudFront poster URL.

Default retention:

```text
previous_poster_retention_days = 7
failed_poster_artifact_retention_hours = 72
```

---

## 6. Playback and Preview Access

### 6.1 Catalog vs playback

Catalog/feed returns only:

* poster URL
* title/basic metadata
* categories
* duration if available
* no HLS URL
* no raw URL

Playback requires explicit access operation.

### 6.2 Playback access

`requestMoviePlaybackAccess(movieId)`:

Requires:

```text
user ACTIVE
email confirmed
movie PUBLISHED
movie not deleted/held/purge-pending
active_asset HLS_READY
owner ACTIVE
```

Returns signed short-lived access for the active HLS asset prefix.

Rules:

* Bound to `active_asset_id` at issuance time.
* Does not follow later asset promotions.
* Existing issued access expires by TTL.
* No per-segment signing required.
* No backend video proxying.
* Rate limited and audit/logged.
* No idempotency key required.

### 6.3 Director/Sysadmin preview

`requestMoviePreviewAccess(movieId)`:

Director preview:

```text
ACTIVE Director
owns movie
movie not deleted/held/purge-pending
active_asset HLS_READY
```

Sysadmin preview:

```text
ACTIVE Sysadmin
movie not deleted/purge-pending
active_asset HLS_READY
```

Rules:

* Preview does not require `PUBLISHED`.
* Sysadmin preview is audit logged as admin access.

### 6.4 Download resistance

MVP goal:

```text
Prevent unauthorized access and casual sharing/download.
Do not claim DRM-grade protection.
```

Controls:

* private S3 bucket
* raw MP4 processor-only
* HLS-only playback
* short TTL playback access
* prefix-scoped signed access
* rate-limited playback access
* no playback URLs in catalog/detail
* no backend video bytes

Future stronger protection:

* CloudFront signed cookies/URLs for HLS
* DRM if true anti-download protection is required
* forensic watermarking if piracy attribution matters

---

## 7. Watch Progress and Analytics

### 7.1 User progress

Backend supports minimal watch history and continue watching.

Operations:

```text
updateMyMovieProgress
myWatchHistory
myContinueWatching
clearMyMovieProgress
clearMyWatchHistory
```

Rules:

* Progress is private to the user.
* Directors cannot view individual user progress.
* Progress writes may occur every 120 seconds and on pause/end/completion.
* Backend clamps position to valid duration range.
* Resume only if stored asset matches current active asset.
* Hidden/unpublished/deleted movies are omitted from normal watch-history responses.
* Progress survives soft delete/unpublish and reappears if movie is restored.
* Final movie purge deletes/anonymizes progress rows.

### 7.2 Aggregate analytics

Directors can view aggregate analytics for own movies.

Rules:

* No per-user progress or identities exposed to Directors.
* Sysadmins can see aggregate platform/movie analytics.
* Purged movies disappear from Director analytics.
* Platform may retain anonymized historical aggregate totals.

---

## 8. Deletion, Restoration, Appeals, and Purge

### 8.1 Movie deletion

Director self-delete:

```text
visibility_status = SOFT_DELETED
deleted_by_role = DIRECTOR
previous_visibility_status = old status
purge_after = now + 7 days default
```

Director may restore during grace period.

Restore behavior:

* Restore to previous visibility if still valid.
* If previous was `PUBLISHED`, rerun publish validation.
* If invalid, restore to `UNPUBLISHED`.

Sysadmin delete:

```text
visibility_status = SOFT_DELETED
deleted_by_role = SYSADMIN
previous_visibility_status = old status
purge_after = now + 7 days default
```

Director cannot directly restore.

### 8.2 Movie deletion appeals

Available only for Sysadmin-deleted movies.

Rules:

* Director can submit appeal during grace period.
* Pending appeal blocks purge.
* Sysadmin reviews appeal.
* Approval restores movie to `UNPUBLISHED` only.
* Rejection triggers immediate `PURGE_PENDING`.
* Appeal actions require audit logs and email notifications.

### 8.3 Purge flow

Grace-period scanner:

* finds expired soft-deleted movies
* skips pending appeals
* marks `PURGE_PENDING`
* enqueues cleanup task

Celery purge:

* deletes S3 assets
* removes/anonymizes user progress
* removes Director-facing analytics
* retains anonymized platform aggregates where allowed
* marks movie `PURGED`

Cleanup must be resumable with per-step status and failure alerts.

---

## 9. Account Lifecycle

### 9.1 Account states

```text
EMAIL_PENDING
ACTIVE
SUSPENDED
DELETION_PENDING
WIPEOUT_PENDING
DELETED
```

Rules:

* `EMAIL_PENDING` users cannot log in.
* Login is gated to confirmed email.
* Suspended/deletion-pending users lose normal app access immediately.
* Session/token revocation occurs on password/email/deletion/suspension/role events.

### 9.2 Account deletion

User-requested deletion:

* requires email one-time token confirmation
* enters `DELETION_PENDING`
* sessions/tokens revoked
* normal access blocked
* cancellable during grace period
* cancellation requires verification/confirmation

Director account deletion:

* owned non-deleted movies become `OWNER_DELETION_HELD`
* previous visibility preserved
* movies hidden immediately, not deleted during grace period
* cancellation restores held movies to previous visibility
* final wipeout moves owned movies to purge workflow

Sysadmin-initiated deletion/suspension:

* not self-cancellable
* Sysadmin action required to reverse
* account suspension appeals are out of scope for MVP and listed as may-have

### 9.3 Account wipeout

After grace expiration:

* transition to `WIPEOUT_PENDING`
* Celery anonymizes/tombstones user
* removes credentials/tokens/private progress/history
* queues owned movies for purge
* retains minimal non-personal tombstone for referential integrity

Privacy policy item:

* define what is deleted vs anonymized
* define IP/security log retention
* define anonymized aggregate retention

---

## 10. Role Management and Ownership Transfer

### 10.1 Role changes

Allowed through backend:

```text
REGULAR_USER -> DIRECTOR
DIRECTOR -> REGULAR_USER
```

Not allowed through backend:

```text
* -> SYSADMIN
SYSADMIN -> *
```

Rules:

* Sysadmin-only.
* Elevated confirmation required.
* Audit logged.
* Target sessions/tokens revoked.
* Target must log in again.

### 10.2 Director demotion

When Director is demoted:

* role becomes `REGULAR_USER`
* sessions/tokens revoked
* owned movies are unpublished/held immediately
* assets/analytics/progress retained
* ownership can be transferred to another Director

Recommended state:

```text
visibility_status = OWNER_ROLE_HELD
previous_visibility_status = old status
visibility_hold_reason = OWNER_ROLE_DEMOTED
```

### 10.3 Ownership transfer

MVP:

* Sysadmin-only.
* Requires elevated confirmation.
* Target must be ACTIVE Director.
* Audit logged.
* Movie must not be `PURGED`.
* Assets/progress/analytics retained.

Visibility behavior:

* Active published movie transferred between active Directors remains published.
* Draft/unpublished remains same.
* Held movie transfers restore as `UNPUBLISHED` by default.

May-have:

* Director-initiated transfer request workflow requiring receiving Director acceptance and optional Sysadmin approval.

---

## 11. Categories and Search

### 11.1 Categories

Rules:

* Sysadmins manage categories.
* Directors choose one or more active categories.
* Publishing requires at least one active category.
* Category deactivation removes it from filters and prevents new assignment.
* Category deactivation does not unpublish existing movies.
* Existing inactive historical associations may remain.
* If updating categories, final set must include active categories only.

### 11.2 Search/filtering

MVP uses PostgreSQL filtering and indexed text-like search.

Catalog filter examples:

```text
searchText
categoryIds
releaseYear
language
pagination
sort
```

Rules:

* External search service deferred.
* Search never bypasses lifecycle visibility.
* User-facing catalog uses cursor pagination.
* Watch history/continue watching use cursor pagination.
* Admin/management queries may use offset where practical.

---

## 12. Quotas and Rate Limits

### 12.1 Upload/processing quotas

Configurable from MVP.

Per movie:

* max raw MP4 size
* max duration
* allowed container/codec policy

Per Director:

* max concurrent uploads
* max pending processing jobs
* max daily upload attempts
* max failed attempts per day
* optional max total storage

Processing quota counted states:

```text
PROCESSING_QUEUED
PROCESSING
RETRY_SCHEDULED
CANCEL_REQUESTED
```

Not counted:

```text
HLS_READY
PROCESSING_FAILED
CANCELLED
DELETE_PENDING
DELETED
PURGED
```

Saturation behavior:

* Saturation is not a quota violation.
* Valid jobs may queue when workers are saturated.
* Quota violations are hard denied.

### 12.2 Redis rate limiting

Redis is the online rate limiter.

Rate-limit dimensions:

* per IP
* per user
* per email
* per GraphQL operation

Applies to:

* login
* token issuance/consumption
* password reset
* email confirmation/resend
* account deletion/cancellation
* playback/preview access
* upload intents
* progress updates
* Sysadmin high-impact actions

Postgres records durable SecurityEvent/AbuseSignal data.

---

## 13. Notifications

### 13.1 Email notifications

Email notifications are dispatched through EmailOutbox + Celery.

Required account/security notifications:

* password changed
* password reset completed
* email changed
* account deletion requested
* account deletion cancelled
* account suspended
* account unsuspended
* role changed
* refresh-token reuse detected

Required Director movie notifications:

* HLS processing succeeded/failed
* retry exhausted
* replacement asset ready for promotion
* poster processing failed
* movie deleted/unpublished by Sysadmin
* deletion appeal approved/rejected
* ownership transferred away/to them

Rules:

* No secrets/tokens/presigned URLs in emails.
* Email failure does not roll back lifecycle state.
* Email dispatch attempts are logged.

---

## 14. Audit, Security, and Admin Operations

### 14.1 Mandatory audit events

Audit log must include, at minimum:

Account:

* registered
* email confirmed
* login success/failure
* logout
* password changed/reset
* email changed
* account deletion requested/cancelled/finalized
* suspended/unsuspended
* role changed
* token/session revocation

Movie:

* created
* metadata updated
* upload intent created
* raw upload verified
* processing queued/succeeded/failed
* retry scheduled
* asset promoted
* published/unpublished
* soft-deleted/restored
* purge started/completed/failed

Appeals:

* submitted
* approved
* rejected

Access:

* playback access issued
* Director preview access issued
* Sysadmin preview access issued

Cleanup:

* asset cleanup started/completed/failed
* movie purge started/completed/failed
* account wipeout started/completed/failed

### 14.2 Sysadmin operations

Sysadmin panel backend support:

* inspect users/movies across lifecycle states
* manage Director promotion/demotion
* suspend/unsuspend users
* manage IP blocklist
* inspect audit/security logs
* inspect processing queues
* inspect cleanup failures
* retry failed cleanup
* review movie deletion appeals
* transfer movie ownership

High-impact Sysadmin actions require:

* ACTIVE Sysadmin
* elevated confirmation
* service-layer lifecycle validation
* audit log
* security log where relevant

Elevated confirmation:

* recent re-authentication within 10-15 minutes, or
* action-scoped one-time email token

---

## 15. API Error Standard

All expected business-rule failures return stable machine-readable codes.

GraphQL error shape:

```json
{
  "message": "Movie is not playable.",
  "extensions": {
    "code": "MOVIE_NOT_PLAYABLE",
    "field": "movieId",
    "requestId": "uuid"
  }
}
```

Client-facing errors must avoid sensitive disclosure.

Rules:

* Wrong email or wrong password returns `INVALID_CREDENTIALS`.
* If credentials are correct, controlled account-status codes are allowed.
* Hidden/unpublished/deleted movies return `MOVIE_NOT_FOUND` to normal users.
* Management/admin queries may expose precise lifecycle states.
* Internal security logs may store precise failure reasons.

Representative codes:

```text
INVALID_CREDENTIALS
AUTHENTICATION_REQUIRED
EMAIL_CONFIRMATION_REQUIRED
ACCOUNT_SUSPENDED
ACCOUNT_DELETION_PENDING
SESSION_REVOKED
TOKEN_EXPIRED
TOKEN_REUSED
RATE_LIMITED
FORBIDDEN_ROLE
FORBIDDEN_OWNERSHIP
ELEVATED_CONFIRMATION_REQUIRED
MOVIE_NOT_FOUND
MOVIE_NOT_PUBLISHED
MOVIE_NOT_PLAYABLE
MOVIE_SOFT_DELETED
MOVIE_PURGE_PENDING
ACTIVE_ASSET_NOT_HLS_READY
UPLOAD_QUOTA_EXCEEDED
PROCESSING_QUOTA_EXCEEDED
UPLOAD_INTENT_EXPIRED
RAW_UPLOAD_NOT_VERIFIED
PROCESSING_NOT_RETRYABLE
PROCESSING_RAW_ASSET_MISSING
CATEGORY_INACTIVE
CATEGORY_REQUIRED_FOR_PUBLISH
IDEMPOTENCY_KEY_REQUIRED
IDEMPOTENCY_KEY_REUSED_WITH_DIFFERENT_PAYLOAD
APPEAL_ALREADY_PENDING
APPEAL_NOT_PENDING
APPEAL_ALREADY_RESOLVED
INTERNAL_SERVER_ERROR
```

---

## 16. Verifiable Milestones

### Milestone 1 — GraphQL RBAC and account state gate

Deliverables:

* Central GraphQL auth context.
* Deny-by-default resolver/service policy checks.
* Account status gating.
* Confirmed-email login gate.
* Stable API error codes.

Acceptance checks:

* EMAIL_PENDING user cannot log in.
* Wrong email/password returns `INVALID_CREDENTIALS`.
* Correct credentials + pending/suspended/deletion-pending returns controlled status code.
* Regular user cannot access Director/Sysadmin queries.
* Hidden movie does not leak existence through catalog query.

### Milestone 2 — Token/session lifecycle

Deliverables:

* `UserSession` model.
* Refresh-token rotation.
* Refresh-token family reuse detection.
* Token/session version invalidation.
* Session cleanup Celery task.

Acceptance checks:

* Refresh token can be used once only.
* Reusing old refresh token revokes affected family.
* Password/email/role/suspension/deletion events revoke sessions.
* Target user must log in again after role change.

### Milestone 3 — One-time action tokens and email confirmation flows

Deliverables:

* Hashed one-time token model.
* Email confirmation, password reset, email change, account deletion/cancellation flows.
* Redis rate limiting for token issuance/consumption.
* Enumeration-safe responses.

Acceptance checks:

* Tokens are single-use.
* Expired/used tokens fail.
* Password reset request does not reveal whether email exists.
* Sensitive successful actions revoke sessions.

### Milestone 4 — Movie model refactor and catalog visibility

Deliverables:

* Movie visibility statuses.
* Separate MovieAsset technical statuses.
* `movies`, `movie`, `myMovies`, `adminMovies` query separation.
* Catalog DB filters enforcing published/HLS-ready/not-deleted/owner-active.

Acceptance checks:

* Regular users see only playable published movies.
* Directors see their own lifecycle states through `myMovies`.
* Sysadmins see all states through `adminMovies`.
* Catalog search cannot return hidden/unpublished/deleted movies.

### Milestone 5 — Upload intent and HLS processor webhook

Deliverables:

* Upload intent creation with quotas.
* Complete-upload verification using S3 HeadObject.
* Processing job model.
* Trusted HLS processor webhook.
* Idempotent callback handling.

Acceptance checks:

* Frontend completion without S3 object does not mark uploaded.
* Stale/duplicate webhook cannot corrupt current asset.
* Director cannot manually mark HLS_READY.
* Raw MP4 URL is never exposed.

### Milestone 6 — Asset replacement, promotion, retry, and quotas

Deliverables:

* Bounded asset versioning.
* Replacement processing without breaking active playback.
* Explicit promotion for replacement assets.
* Automatic transient retry with exponential backoff.
* Manual retry while raw exists.
* Processing quota accounting for queued/running/retry jobs.

Acceptance checks:

* Failed replacement does not break current playback.
* Queued jobs count against Director processing quota.
* Saturation queues valid jobs but quota violations hard-deny.
* Permanent media failure does not retry endlessly.

### Milestone 7 — Protected playback and preview authorization

Deliverables:

* `requestMoviePlaybackAccess`.
* `requestMoviePreviewAccess`.
* Prefix-scoped HLS authorization.
* Playback/preview audit events.
* Rate limiting.

Acceptance checks:

* Feed/movie detail never returns HLS URL.
* Playback access requires ACTIVE user and PUBLISHED/HLS_READY movie.
* Director preview works for own unpublished HLS_READY movie.
* Sysadmin preview works for non-deleted HLS_READY movie and logs admin event.
* Old issued access expires by TTL after unpublish/delete/promotion.

### Milestone 8 — Poster processing and CloudFront delivery

Deliverables:

* PosterAsset model.
* Celery poster compression task.
* Immutable compressed poster keys.
* Auto-apply on success.
* CloudFront URL generation.
* Poster cleanup task.

Acceptance checks:

* Failed poster task leaves current poster active.
* Published movie never points to unverified poster.
* Feed returns CloudFront poster URL.
* Video pipeline is not used for posters.

### Milestone 9 — Categories and catalog search

Deliverables:

* Sysadmin category management.
* Movie-category relation.
* Publish validation requiring at least one active category.
* Category deactivation behavior.
* PostgreSQL filter/search indexes.
* Cursor pagination for catalog/history.

Acceptance checks:

* Directors can assign only active categories.
* Deactivating category does not unpublish movies.
* Inactive category disappears from filters.
* Category edit final set cannot include inactive categories.

### Milestone 10 — Watch progress and aggregate analytics

Deliverables:

* UserMovieProgress model.
* Progress update/query/clear operations.
* Continue-watching/watch-history queries.
* Aggregate movie analytics for Directors.
* Cleanup of progress on final purge.

Acceptance checks:

* Director cannot see individual user progress.
* User progress is hidden when movie is unpublished/soft-deleted.
* Restored movie can restore visible user progress.
* Purged movie cleans/anonymizes progress and removes Director-facing analytics.

### Milestone 11 — Movie deletion, restore, appeals, and purge

Deliverables:

* Soft delete with 7-day default grace.
* Director self-restore.
* Sysadmin delete and Director appeal.
* Appeal approval/rejection flows.
* `PURGE_PENDING` transition.
* Resumable purge cleanup.

Acceptance checks:

* Director self-delete is directly restorable during grace.
* Sysadmin-deleted movie cannot be directly restored by Director.
* Pending appeal blocks purge.
* Approved appeal restores to UNPUBLISHED.
* Rejected appeal immediately enters PURGE_PENDING.
* Purge failures are logged and visible to Sysadmins.

### Milestone 12 — Account deletion, suspension, and role changes

Deliverables:

* Account deletion grace flow.
* Director-owned movie hold on account deletion.
* Account wipeout/anonymization task.
* Suspension/unsuspension.
* Role promotion/demotion.
* Director demotion movie hold.
* Sysadmin-only ownership transfer.

Acceptance checks:

* User-requested deletion is cancellable during grace.
* Sysadmin deletion/suspension is not self-cancellable.
* Director deletion hides owned movies and later purges them on account wipeout.
* Role changes revoke target sessions.
* Demoted Director’s movies are hidden/retained.
* Transfer to active Director works and is audited.

### Milestone 13 — Audit, security events, IP blocklist, and admin operations

Deliverables:

* Append-only AuditEvent.
* SecurityEvent/AbuseSignal.
* IP blocklist with automatic temporary and manual blocks.
* Sysadmin audit/security/cleanup/processing queries.
* Elevated confirmation for high-impact Sysadmin actions.

Acceptance checks:

* No sensitive values are logged.
* Audit logs cannot be edited/deleted through GraphQL.
* Manual IP block requires reason and audit event.
* High-impact Sysadmin actions require elevated confirmation.
* Cleanup failures appear in admin operations view.

### Milestone 14 — Email outbox and notification dispatch

Deliverables:

* EmailOutbox model.
* Deduplication keys.
* Celery outbox consumer.
* Dispatch logs/statuses.
* Notification emails for account/security/movie lifecycle events.

Acceptance checks:

* Lifecycle transition and email intent commit atomically.
* Duplicate lifecycle events do not create duplicate emails.
* Email failure does not roll back lifecycle state.
* Retry exhaustion is visible operationally.

### Milestone 15 — Reprocessing campaigns

Deliverables:

* Reprocessing campaign draft/dry-run.
* Campaign item snapshot.
* Per-item revalidation at execution.
* Start/pause/resume/cancel controls.
* Global/campaign throttles.
* Safe overwrite-on-success semantics.

Acceptance checks:

* Dry-run does not enqueue jobs.
* Stale candidates are skipped at execution.
* Campaign does not count against Director quotas.
* Failed reprocess does not break active playback.
* Sysadmins can inspect progress/failures.

---

## 17. May-Have Functional Requirements

* User-facing active session/device management.
* Director-initiated movie ownership transfer workflow.
* Account suspension appeal workflow.
* External search engine if catalog/ranking needs outgrow PostgreSQL.
* DRM and/or forensic watermarking for stronger anti-download protection.
* In-app notification center backed by notification records.
* Public/admin reporting dashboards for broader analytics.

---

## 18. Implementation Red Lines

A coding agent must not violate these constraints:

- Do not expose raw MP4 URLs to Directors or users.
- Do not proxy video bytes through the backend.
- Do not include playback URLs in catalog/detail responses.
- Do not mark HLS_READY without trusted processor callback.
- Do not delete active HLS during replacement/reprocessing.
- Do not purge movies with pending appeals.
- Do not purge account-deletion-held movies before account wipeout is confirmed.
- Do not log passwords, raw tokens, JWTs, refresh tokens, presigned URLs, secrets, or auth headers.
- Do not store raw IPs in general audit logs.
- Do not allow any GraphQL path to create/promote Sysadmins.
- Do not allow normal users to infer hidden movie existence.
- Do not allow high-impact Sysadmin actions without elevated confirmation and audit logs.
- Do not make cleanup non-idempotent.
- Do not hardcode grace/retention periods.
- Do not let email delivery failure roll back lifecycle state.
- Do not let stale processor callbacks overwrite newer asset state.
- Do not let category deactivation unpublish existing movies.
- Do not let role demotion leave Director-owned movies publicly visible.

---

## 19. Config Defaults

All values must be configurable.

```text
movie_soft_delete_grace_days = 7
account_deletion_grace_days = 7

previous_hls_retention_days = 7
successful_raw_retention_days = 7
previous_poster_retention_days = 7

failed_artifact_retention_hours = 72
failed_poster_artifact_retention_hours = 72

playback_access_ttl_minutes = 5-15
upload_intent_ttl_minutes = 60
idempotency_key_retention_hours = 24-72

max_concurrent_uploads_per_director = 2
max_pending_processing_jobs_per_director = 1-2
max_daily_upload_attempts_per_director = 10
max_failed_processing_attempts_per_director_per_day = 5

access_token_ttl_minutes = 5-15
refresh_token_ttl_days = 7-30

elevated_confirmation_ttl_minutes = 10-15

max_auto_processing_retries = 2-3
processing_retry_backoff = exponential

watch_progress_write_interval_seconds = 120
```

---

## 20. Cleanup Task Inventory

All cleanup tasks must be idempotent, lifecycle-state guarded, observable, and safe to retry.

Required Celery cleanup tasks:

cleanup_expired_auth_tokens:
  - expired one-time action tokens
  - expired password reset tokens
  - expired JWT blacklist entries
  - expired/revoked refresh-token/session records

cleanup_expired_idempotency_keys:
  - completed/failed idempotency records older than configured retention

cleanup_movie_deletion_grace_periods:
  - expired soft-deleted movies
  - skips pending appeals
  - marks eligible movies PURGE_PENDING

cleanup_deleted_accounts:
  - expired DELETION_PENDING users
  - marks users WIPEOUT_PENDING
  - starts account anonymization/wipeout

cleanup_dead_movie_assets:
  - failed uploads older than retention
  - failed processing artifacts older than retention
  - previous HLS versions older than retention
  - raw MP4s older than successful raw retention

cleanup_poster_assets:
  - previous posters older than retention
  - failed poster artifacts older than retention
  - orphaned poster objects

cleanup_purged_movie_user_data:
  - delete/anonymize UserMovieProgress for purged movies
  - remove Director-facing analytics for purged movies
  - retain platform-level anonymized aggregates if allowed

cleanup_processing_jobs:
  - stale queued/running jobs
  - jobs stuck past timeout
  - retries where allowed

cleanup_orphaned_s3_objects:
  - identify objects without valid DB ownership
  - delete only when lifecycle checks prove safety

Cleanup invariants:

Never purge a movie with appeal_status = PENDING.
Never delete active_asset_id HLS objects.
Never delete movie.poster_asset_id object.
Never purge account-deletion-held movies before account wipeout is confirmed.
Never remove user progress for soft-deleted movies.
Only remove/anonymize user progress when the movie is permanently purged or the user clears/deletes their account.
Rejected movie deletion appeals enter immediate PURGE_PENDING.
Late video/poster job outputs for deleted movies become DELETE_PENDING, not active.
### 22. Reprocessing Campaigns
### 22.1 Purpose

Reprocessing campaigns allow the system to upgrade retained HLS assets to a new encoding profile while raw MP4 still exists.

### 22.2 Eligibility

An asset is eligible when:

raw MP4 still exists
raw retention has not expired
movie is not SOFT_DELETED
movie is not PURGE_PENDING
movie is not OWNER_DELETION_HELD
movie is not OWNER_ROLE_HELD
owner is ACTIVE Director
asset has older encoding_profile
no queued/running processing job exists for same asset/movie
system processing capacity allows it
22.3 Dry-run

Dry-run must not enqueue jobs.

Dry-run output:

eligible_asset_count
skipped_asset_count
skip_reasons
estimated_total_duration_seconds
estimated_raw_input_bytes
target_encoding_profile
current_encoding_profiles_found
expected_processing_job_count
22.4 Snapshot and revalidation

Dry-run snapshots candidate items.

Execution revalidates each item before enqueueing.

If stale:

mark item SKIPPED_STALE or specific skip reason
do not enqueue processing job
22.5 Campaign controls

Sysadmins can:

create campaign
preview eligible asset count
start campaign
pause campaign
resume campaign
cancel campaign
inspect progress/failures

Starting a campaign requires elevated confirmation.

### 22.6 Campaign model
ReprocessingCampaign:
  id
  target_encoding_profile
  status: DRAFT | RUNNING | PAUSED | CANCELLED | COMPLETED | FAILED
  selected_asset_count
  processed_count
  failed_count
  created_by
  created_at
  started_at
  paused_at
  completed_at
ReprocessingCampaignItem:
  id
  campaign_id
  movie_id
  asset_id
  raw_mp4_key
  previous_encoding_profile
  target_encoding_profile
  status
  skip_reason
  processing_job_id
  created_at
  started_at
  completed_at

Item statuses:

ELIGIBLE_SNAPSHOT
QUEUED
RUNNING
SUCCEEDED
FAILED
SKIPPED_STALE
SKIPPED_RAW_MISSING
SKIPPED_MOVIE_HELD
SKIPPED_OWNER_INACTIVE
SKIPPED_ALREADY_PROCESSING
22.7 Quota behavior
Director-triggered retry:
  counts against Director processing quota

Sysadmin-triggered support reprocess:
  bypasses Director quotas
  counts against global processing capacity
  audit logged

System campaign:
  bypasses Director quotas
  counts against global processing capacity
  obeys campaign-specific concurrency/throttle limits

Invariant:

Director quotas govern Director-initiated work.
Platform maintenance work is governed by global capacity and campaign limits.

## 21. Handoff Notes for Codex Agent

z1. Add/refactor DB models and enums first.
2. Add service-layer policy functions before exposing GraphQL fields.
3. Make GraphQL resolvers thin; business rules belong in services.
4. Add stable API error codes before wiring frontend-visible flows.
5. Use database transactions for lifecycle transition + audit event + outbox insert.
6. Make Celery tasks idempotent before enabling scheduled execution.
7. Add tests for stale callbacks, duplicate webhooks, deleted/held movie state, and role/ownership boundaries.
8. Preserve existing working upload/auth behavior where compatible, but refactor unsafe shortcuts.
