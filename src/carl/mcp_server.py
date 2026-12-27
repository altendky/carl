"""Thin official-SDK MCP boundary over Carl's review application."""

from __future__ import annotations

import base64
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from functools import wraps
from importlib.metadata import version
from pathlib import Path
from time import perf_counter_ns
from typing import Annotated, Any

import anyio
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.context import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ImageContent, ToolAnnotations
from pydantic import Field, field_validator, model_validator

from carl.core.activity import ActivitySnapshot
from carl.core.analysis_batch import (
    SelectionAnalysesPreview,
    SelectionAnalysesRequest,
    SelectionAnalysesRequestResult,
)
from carl.core.compact_review import (
    CompactReviewWorkspace,
    ReviewBatchAcquisitionResponse,
    WorkspaceListingResponse,
)
from carl.core.composed_projection import (
    ComposedListingPage,
    ComposedListingProjection,
    GetComposedListingRequest,
    ListComposedSearchRequest,
)
from carl.core.facebook_images import RetryImageFailuresRequest, RetryImageFailuresResult
from carl.core.facebook_refresh import (
    SearchRefreshRequest,
    SearchRefreshRequestResult,
    SearchRunListingsPage,
    SearchRunPage,
)
from carl.core.marketplace_listing import (
    GetMarketplaceListingRequest,
    MarketplaceListingDetails,
    RequestEbayListingDetailsRequest,
    RequestListingDetailsResult,
)
from carl.core.marketplace_search import (
    AddMarketplaceSearchTargetRequest,
    CreateMarketplaceSearchRequest,
    ListMarketplaceSearchResultsRequest,
    MarketplaceSearch,
    MarketplaceSearchResultsPage,
    RunMarketplaceSearchRequest,
    SetMarketplaceSearchTargetEnabledRequest,
)
from carl.core.models import StrictModel
from carl.core.pipeline import (
    RequestSearchPipelineRequest,
    SearchPipelineRequestResult,
    SearchPipelineStatus,
)
from carl.core.refresh_recovery import (
    RetryItemFailuresRequest,
    RetryItemFailuresResult,
    RetryRefreshFinalizationRequest,
    RetryRefreshFinalizationResult,
)
from carl.core.review import (
    AnalysisReport,
    CreateProductGuideRequest,
    ProductGuideConflict,
    ProductGuideDetails,
    ProductGuideMutationResult,
    ProductGuideSummary,
    ProvenanceObject,
    ReviseProductGuideRequest,
    ServerInfo,
    SetProductGuideIdentityRetiredRequest,
    WorkStatus,
)
from carl.core.review_evidence import InternedReviewBatchItem, intern_review_batch_item
from carl.core.review_response_pages import (
    GetReviewBatchItemRequest,
    GetReviewBatchPageRequest,
    ReviewBatchPage,
)
from carl.core.review_retractions import (
    RevertWorkspaceBulkReviewRequest,
    RevertWorkspaceBulkReviewResult,
)
from carl.core.review_workspace import (
    AcquireReviewBatchRequest,
    AddWorkspaceProductGuideRequest,
    CreateReviewWorksetRequest,
    CreateReviewWorkspaceRequest,
    CreateSelectionSnapshotRequest,
    CreateWorkspaceSearchRequest,
    CreateWorkspaceSearchResult,
    GetWorkspaceListingRequest,
    ListingReviewInput,
    ListWorkspaceListingsRequest,
    RecordListingReviewsReceipt,
    RecordListingReviewsRequest,
    RecordWorkspaceBulkReviewRequest,
    RecordWorkspaceBulkReviewResult,
    ReleaseReviewClaimRequest,
    ReleaseReviewClaimResult,
    RenameReviewWorkspaceRequest,
    RenewReviewClaimRequest,
    RequestWorkspaceRefreshAllRequest,
    RequestWorkspaceRefreshAllResult,
    RequestWorkspaceRefreshRequest,
    RequestWorkspaceRefreshResult,
    RetryWorkspaceSearchTrackRequest,
    RetryWorkspaceSearchTrackResult,
    ReviewBatch,
    ReviewClaimLease,
    ReviewWorkset,
    ReviewWorksetConflict,
    ReviewWorksetSummary,
    ReviewWorkspace,
    ReviewWorkspaceActivity,
    ReviseWorkspaceSearchTrackRequest,
    SelectionSnapshot,
    SetReviewWorkspaceArchivedRequest,
    SetWorkspaceDefaultProductGuideRequest,
    SetWorkspaceSearchTrackEnabledRequest,
    UpdateReviewWorksetRequest,
    UpdateWorkspaceProductGuideBindingRequest,
    WorkspaceListingPage,
    WorkspaceProductGuideBinding,
    WorkspaceSearchTrack,
    WorkspaceSearchTrackSpecificationRecord,
    WorkspaceWorkStatus,
    WorkspaceWorkWaitResult,
    listing_review_receipt,
)
from carl.core.tool_response_pages import ToolResponseReadResult
from carl.core.travel_data import (
    RequestTravelDataSetupResult,
    TravelDataFailure,
    TravelDataProvider,
    TravelDatasetPage,
    TravelDataSetupRequest,
    TravelDataStatus,
)
from carl.core.travel_refresh import (
    RequestListingRouteRefresh,
    RequestListingRouteRefreshResult,
    TravelEstimateRecord,
)
from carl.core.work_cancellation import WorkCancellationResult
from carl.core.workspace_route_refresh import (
    RequestWorkspaceRouteRefresh,
    WorkspaceRouteRefreshResult,
)
from carl.core.workspace_search_results import (
    ListWorkspaceSearchResultsRequest,
    WorkspaceSearchResultsPage,
)
from carl.core.workspace_summaries import (
    ListReviewWorkspaceSummariesRequest,
    ReviewWorkspaceSummariesPage,
)
from carl.io.claude import ClaudeCli
from carl.io.mcp_errors import report_mcp_failure
from carl.io.mcp_response_budget import BudgetedMCPServer, ToolResponseStore
from carl.io.paths import user_directories
from carl.io.provenance import collect_code_provenance_async, source_tree_sha256_async
from carl.io.resource_permits import run_cpu
from carl.io.routing import ConfiguredTravelService
from carl.io.sqlite import Database
from carl.review import IncompleteGalleryError, ReviewApplication, ReviewInputError

_READ_ONLY = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)
_OPEN_WORLD_READ_ONLY = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=True,
)
_LOCAL_MUTATION = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=False,
    open_world_hint=False,
)
_IDEMPOTENT_LOCAL_MUTATION = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=False,
)
_OPEN_WORLD_MUTATION = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=False,
    open_world_hint=True,
)
_IDEMPOTENT_OPEN_WORLD_MUTATION = ToolAnnotations(
    read_only_hint=False,
    destructive_hint=False,
    idempotent_hint=True,
    open_world_hint=True,
)


class RecordClaimedListingReviewsRequest(StrictModel):
    """MCP review write requiring the coordinated claim-backed workflow."""

    request_identifier: str = Field(min_length=1, max_length=200)
    workspace_record_identifier: str = Field(min_length=1)
    batch_record_identifier: str = Field(min_length=1)
    claim_token: str | None = Field(default=None, min_length=1)
    claim_owner_identifier: str | None = Field(default=None, min_length=1, max_length=200)
    reviews: Sequence[ListingReviewInput] = Field(min_length=1, max_length=100)
    include_records: bool = Field(
        default=False,
        description="Also return full stored records, including scalar field snapshots, as stored_records.",
    )

    @field_validator("request_identifier", "claim_owner_identifier")
    @classmethod
    def validate_identifiers(cls, value: str | None) -> str | None:
        if value is not None and value != value.strip():
            raise ValueError("Request and owner identifiers must be trimmed")
        return value

    @model_validator(mode="after")
    def validate_claim_credentials(self) -> RecordClaimedListingReviewsRequest:
        if self.claim_token is None and self.claim_owner_identifier is None:
            raise ValueError("Supply an active claim token or claim owner identifier")
        return self

    @field_validator("reviews")
    @classmethod
    def validate_unique_listings(
        cls, value: Sequence[ListingReviewInput]
    ) -> Sequence[ListingReviewInput]:
        identifiers = [review.listing_identifier for review in value]
        if len(set(identifiers)) != len(identifiers):
            raise ValueError("A review request may mention each listing only once")
        return value


_INSTRUCTIONS = """Use Carl to collect and review retained Facebook Marketplace and eBay evidence.
This MCP stdio server queues work and reads evidence; it never runs workers implicitly. A separate
carl work or carl monitor --work process must use the same database and per-user configuration.
carl monitor without --work observes only, and --once is not a persistent worker. A returned work ID
acknowledges queued intent, not successful collection or analysis. Check root and child outcomes.
Human setup requires locked dependency sync and carl init for the database; init does not generate
network configuration or credentials. Live acquisition needs configured routes. AI analysis also
needs an authenticated claude executable in the worker environment. Retained reads need neither proxy
requests nor AI execution. After an upgrade stop old servers/workers, sync dependencies, run init,
and restart both; reload cached tool definitions when necessary. Check the live catalog/capabilities,
not a proposed feature list: typed guide schemas and general SQL queries are not currently supported.
Diagnose with get_server_info. Discover queued, active, and recent work and every local process with
this database open using get_activity_snapshot, then pass an exact full identifier to
get_work_status for compact progress. Request full details only when raw payload, checkpoint result,
error, or operation history is needed.
Use cancel_work with an exact root, cancel_workspace_work for a workspace, or cancel_all_work
with confirm=true to stop queued and running work. Supply the user's reason. Pending items stop
immediately without a worker; running items show cancelling until a cooperative stop, then cancelled.
Cancellation retains evidence/checkpoints and is not a failure. Terminal items are unchanged.
Descendants are included by default; shared child cancellation can also cancel parents that depend
on that child. Requeue cancelled refreshes normally with request_workspace_refresh. Large cancellation
ID lists use get_tool_response_page; retain all fragments before acknowledging the final page.
On transport failure Carl probes basic Internet reachability directly (DNS/TCP, no paid proxy
request). An outage pauses marketplace acquisition across worker processes, probes every 30 seconds,
and defers jobs without spending their retry budgets; offline extraction continues. Inspect
get_activity_snapshot.connectivity for the pause and last probe, and network/network_paths counts
for acquisition failures, including failures opening a proxy session. Site blocks and proxy-specific
failures still use their ordinary bounded retries when Internet connectivity is healthy.
get_work_status.outcome and refresh_failure_summary flag historical mostly-failed refreshes even
when their stored state is completed. New refreshes with at least half their selected items failing
end in terminal_failure (mostly_failed_refresh); smaller losses report partial_failure.
Use retry_item_failures with an exact settled refresh_work_identifier and bounded maximum_items to
requeue its linked transient item-page failures with fresh retry budgets, then resume extraction,
descriptions, and images from the retained search. It does not rerun search, retry permanent
authentication/configuration failures, or expand the original image budget. Wait for the refresh to
settle before another bounded recovery call. Existing missing activity rows are not backfilled.
Unhandled handler errors retain the downstream checkpoint and diagnostic details. After fixing the
cause, explicitly use retry_refresh_finalization with an exact terminal Facebook or eBay refresh work
ID to resume its retained search/item/image stages. It never reruns search or resets completed or
terminal child jobs. Legacy overwritten checkpoints are recovered from the refresh's operation
history. Programming errors are not retried automatically; no safe checkpoint means recovery is
rejected.
list_search_runs includes the producing attempt's start and
completion timestamps plus whether the run originated as a fresh search or refresh. get_provenance
does not contain a search run's consolidated listing membership; page through the exact retained IDs
with get_search_run_listings. get_provenance
omits sibling output edges by default while reporting their count; request a bounded number only when
needed. Create a durable search group with create_search and one or more marketplace-discriminated
targets. Add targets with add_search_target, enable or disable future scheduling with
set_search_target_enabled, and queue every enabled target with run_search. get_search always reports
all targets and retained executions, including executions from disabled targets.
Facebook acquisition requires traversal_strategy.kind="overlapping_price_partitions", an explicit
bucket width, and request.price.maximum. Cursor pagination is disabled, including one-page cursor
requests. Retained cursor history remains readable; revise cursor tracks to price buckets before
refreshing or retrying them. A direct historical-run refresh may override traversal_strategy with
price buckets. Queued legacy cursor acquisitions stop without network requests or retries.
Each price bucket collects its first page; saturated buckets mean coverage is incomplete.
Refresh an exact Facebook or eBay source run with request_search_refresh; retained provenance chooses
its pipeline. To consume a search group, call list_search_results with only its search record identifier; Carl dispatches by
the retained source-run provenance, deduplicates within each marketplace, and keeps pagination at a
fixed completion boundary. Check get_search execution collection_succeeded, response_classification,
and stopping_reason, and list_search_results execution_warnings before interpreting zero cards as an
empty successful search. Execution warnings are live, not frozen by the cards' pagination cursor.
eBay retained failed runs are not successful empty results. Acquisition retries are immediately
eligible within the existing request and logical-attempt budgets; challenges, HTTP 403/429, and
timeouts do not pause sibling searches. Search pages default to seven same-session attempts and
homepage bootstrap to two; recorded configured maxima remain authoritative. Exhausted blocked or
timeout search attempts retain their five-attempt logical bound, while ordinary response failures
retain their three-attempt bound. The eBay search stack uses the same configured Decodo/wreq transport as
item pages; its identifier does not imply a direct connection. eBay targets accept maximum_pages, defaulting to five and capped at
twenty. Each eBay search attempt owns one Decodo sticky session and cookie-preserving client across
all its pages; independent attempts and retries start fresh sessions. Session expiry stops traversal
instead of silently rotating mid-pagination. Each page retains its shared session record identifier.
Pagination sends the preceding search page's URL as Referer, with no deliberate inter-page delay.
Each completed run records every page and its stopping reason. eBay request/history metadata
represents search.listing_state="active" (default), "sold", or "completed". Carl does not presently
support new sold/completed searches: its configured eBay acquisition is anonymous and does not
support the sign-in/challenge gating encountered by closed-listing requests. Create, rerun, retry,
and refresh reject them before queuing, and already queued closed-search work fails without making
acquisitions. Use listing_state="active" for new searches. Retained sold/completed requests and
results remain readable through the normal search/workspace tools. Do not retry closed-search
tracks or suggest a different stack as a way around this restriction. Historical sold mode uses
LH_Sold=1&LH_Complete=1; completed mode uses LH_Complete=1, including unsold endings. These are ordinary
search criteria, not separate item types or reference-sale designations. Returned cards report
their actual evidence-backed listing_state: "sold" for positive sale evidence, "completed" for
an explicit Ended marker without sale evidence, and null when unknown. A closed-search filter
alone does not prove a card sold or ended, particularly for related recommendations. Composed
statuses use sold, unavailable, and unknown respectively; use filters.statuses=["sold","unavailable"]
to include known closed items. Closed cards' displayed asking prices are not sale prices.
Keep historical targets without altering an active target. list_search_results retains sold_price, sold_date (ISO when the
source includes a year), sold_date_text, and sold_price_status on each occurrence; the summary's sale
fields come from one sold occurrence identified by sold_occurrence_record_identifier. Recognized
accepted Best Offers or crossed-out prices are not treated as known sale amounts. Displayed sold
prices are public-card evidence, not verified transaction totals; keep shipping/condition separate.
Composed listings expose last_sale with source-card provenance. Sold cards have status="sold";
use statuses=["sold"] when listing a sold workspace (the default is available-only).
For cheap sold comparables, call list_workspace_search_results with workspace_record_identifier,
track_identifier, listing_state="sold", and page_size. This reads only that track's latest retained
source run, not its entire refresh ancestry or item/AI evidence, and never makes acquisition calls.
It returns last_sale, condition, shipping_text, source occurrence IDs, collection_succeeded,
response_classification, and warnings; a failed collection is not a successful empty market.
Workspace tracks expose marketplace and listing_state so sold tracks are easy to discover.
The card reader's listing_state="completed" filter includes both sold and other ended cards;
omit that filter to also read unclassified retained cards. Sold and closed results remain ordinary
items with the same source identity as earlier active observations. Facebook currently has no
implemented sold/completed acquisition filter; retained Facebook status filtering is not a new
search of closed listings.
The card reader accepts required_title_keywords (all must match) and excluded_title_keywords
(any match excludes), using case-insensitive title substrings. These are read-time filters only;
they do not alter acquisition queries or persist track settings. A cursor freezes the source run
and retained evidence boundary; keep track and filters unchanged, but page_size may change.
eBay composed prices are structured amount_decimal/currency/formatted_amount for single amounts;
ranges and ambiguous formats remain display strings. Condition and shipping have their own
evidence-backed fields. last_sale retains sold_price and adds sold_price_value when parseable;
accepted Best Offers still do not imply a known sale amount. An unqualified dollar price from
ebay.com uses its USD display convention; that inference is not applied to Facebook prices.
For eBay item pages and
gallery images, call request_listing_details with marketplace="ebay" and the external identifier.
Item and seller-description pages use the configured Decodo browser stack. New Facebook searches
and both marketplaces' images default directly to ["decodo","personal","datacenter"], without
Proton aliases. Facebook search.network_path selects a complete provider-qualified route;
refresh search_network_path overrides the current track spec, and image_network_path selects
Facebook gallery transport. Item-page and eBay search routes remain independent. Selecting an
explicit Proton path means real Proton, never an implicit Decodo fallback. Inspect retained
network activity/acquisition provenance for the actual provider.
The request queues item acquisition, then offline extraction, then bounded gallery/description work.
Poll the returned work and its extraction_work_identifier, then the image_work_identifiers and
description_work_identifiers in the extraction result. get_listing_details is read-only and accepts
either marketplace; it reports retained detail, gallery download states, and image artifact IDs.
Use get_listing_image with those artifact IDs. Image-only results retain native image content and
exact artifact bytes even above the text-response budget; they never use get_tool_response_page.
Repeated eBay requests reuse a retained usable item
page unless refresh=true; maximum_images defaults to twenty, is capped at fifty, and zero skips
image downloads. request_listing_details also accepts marketplace="facebook" with route options;
its coordinator waits for the item and bounded gallery work.
For either source
refresh, poll the returned coordinator until item, description, and image follow-ups settle. Refresh reuses the latest usable retained item page for each exact listing
ID and spends Decodo only on listings without one.
Transient marketplace acquisition failures retry immediately within their unchanged attempt bounds;
a failed shared Proton transport (when selected) is replaced before another attempt. Facebook
challenge recovery retains its five-attempt budget and completed-partition checkpoints. Built-in
request-rate pacing, configured inter-request holdoffs, and acquisition-failure cooldowns no longer delay either
shared or independently selected sessions. A genuine connectivity outage still uses its coalesced
probe pause, and model-analysis timeout backoffs remain separate. Retry reasons retain retry_scope.
Independence is classified from
resolved provider settings before port selection and does not guarantee distinct exit IPs.
Decodo search bootstrap and price buckets share a cookie-preserving client; use a static datacenter
port to preserve the exit.
Use retry_image_failures with an exact search
run or refresh identifier to requeue older terminal image work after checking or correcting its
failure cause. The retry is one bounded database transaction and upgrades selected image work to
the current source-specific payload schema; current workers still accept legacy work.
For either source, retry_workspace_search_track gives terminal transient search failures a fresh
bounded retry budget while preserving the same track and prior attempts. For eBay initial-track
failures, optional acquisition_stack selects another existing configured Decodo/wreq stack for active
searches only; closed-mode acquisitions remain unsupported. A renamed stack on the same provider route is not an alternate route.
The override changes this work's next attempt, not the search-group target specification. Failed
refreshes need a new request_workspace_refresh with acquisition_stack, not an initial-track retry.
Retries and refreshes make provider calls: inspect retained failures and choose a justified change
before requeueing; do not use repeated paid acquisitions as probes.
Use request_search_pipeline for durable, bounded source-neutral processing through details, images,
or analysis. source.kind="new_search" creates and collects its explicit targets once; "search",
"workspace", and "search_work" process the exact retained or already queued scope without rerunning
search. Analysis requires options.product_guide_record_identifier naming an exact retained guide.
maximum_images is a global reservation cap across both sources, maximum_images_per_listing bounds
each gallery, and maximum_analyses bounds new analysis reservations. Set stop_after="details" or
"images" to omit analysis. Title and known card-status filters narrow candidates before details
acquisition; exact item status is checked afterward. Unused reservations are not redistributed.
The request preserves its exact input scope, budgets, and reuse policy across worker restarts.
Pass a stable caller-generated request_identifier; replay the unchanged request after a lost response
to recover the original result. Reusing that ID with different intent fails. Use get_search_pipeline
with its work_identifier for bounded stage counts, budgets, and listing progress. Inspect successful
and failed/skipped counts after work settles; a failed collection is not a successful empty plan.
Workspace processing roots also appear in get_workspace_work_status. Pipeline processing does not
replace the explicit search-refresh workflow or advance workspace search tracks.
MCP servers do not run workers. Keep `carl work` or `carl monitor --work` running while queued work
should progress. Review with list_composed_search or get_composed_listing, fetching full reports or
images only when needed. Marketplace evidence reads compose a projection at a fixed database
completion boundary. When routing is configured, listing and review reads additionally return
cached driving distance/time estimates from the local configured origin. Workspace refreshes queue
route estimates through the configured openrouteservice or local OSRM provider. Local OSRM uses a prepared
road dataset without hosted Matrix requests; text-only locations may still use the separately
configured geocoder. Provider selection is explicit, with no automatic fallback. Set
travel.geocoding_provider="geonames" for offline US city/state/ZIP conversion. Use
get_travel_data_status before local routing to check readiness and corrective actions; a missing
dataset remains unavailable and is never downloaded by a listing read or worker startup.
request_travel_data_setup explicitly queues setup or update for provider="osrm" or "geonames";
a worker must run to perform it. Poll get_work_status and get_travel_data_status for progress.
OSRM builds require osmium-tool on PATH and substantial memory/disk; the previous 250-mile build
used about 23 GiB peak RAM and 30 minutes preparation. GeoNames downloads full US localities and
ZIPs. Setup verifies a new immutable version before activation; old versions remain installed.
Use list_travel_datasets for paged versions and activate_travel_dataset to roll back. Full
verify=true status and activation queue exact dataset maintenance on the execution worker and wait
for its retained result. If no worker runs, the durable job remains queued and the error identifies it.
Listing reads use retained route estimates. Workspace refreshes queue route followups asynchronously
for the refreshed run's listings, then about a minute later one shared background backfill per
workspace queues routes for other current available members with no retained estimate (expired
estimates are not re-routed by it); wait for workspace route work to finish and acquire a fresh
batch before applying strict travel filters.
Use request_listing_route_refresh for an individual missing or outdated estimate. Set
include_travel=false to skip retained routing estimates; active
filters.travel thresholds still require estimates. Travel filters accept maximum_driving_distance_miles
and maximum_driving_duration_minutes; unknown destinations remain visible unless include_unknown=false.
Estimates use approximate seller locations and are separate from reviewed evidence and its revision.
Use request_listing_route_refresh to queue only driving-distance/time calculation for one exact
listing, optionally owned by a workspace. A new request_identifier creates an independent immutable
estimate record; replay the same identifier to recover the same work. The worker bypasses cached
route metrics and retains its location inputs. get_work_status returns estimate_record_identifier
when finished; get_listing_route_estimate reads that exact record. Composed reads prefer the latest
retained estimate matching the current origin and listing location, including explicit unavailable
results. Changed inputs cannot reuse an old record. This does not refresh marketplace pages or images.
Ready estimates expire after seven days by default. request_workspace_route_refresh queues
route-only work for up to 100 candidates per call across the workspace's retained active ancestry;
optionally pass batch_record_identifier to restrict membership to that frozen batch. It uses
current status/location inputs, defaults to available listings and missing/expired estimates,
and skips current ready or settled outside-coverage estimates. Reviews and claims do not restrict
these route requests. Follow its next_cursor with a new request_identifier until has_more=false;
replay an identical request to recover its receipt. No geocoding/routing runs during intake.
Batch travel_estimate_missing_count is a scan-local count of routes a strict travel filter
(include_unknown=false) excluded before review-state/claim filtering; it can include reviewed or
claimed listings, is not an eligible review count or workspace total, and is zero with
include_unknown=true. travel_estimate_included_unknown_count counts batch items an active travel
filter admitted only through include_unknown=true; missing ones set route_refresh_required. When a
batch was built with travel, each item summary's route_estimate is present with status ready,
unavailable, or missing. request_workspace_route_refresh include_expired=false queues only
listings with no retained estimate.
acquire_review_batch rescans when another reviewer claims scanned candidates first; if some are
still lost, concurrently_claimed_count reports them (the batch may be empty with
scan_stop_reason batch_full) and the workspace cursor continues past them.
Status, scalar fields, a coherent
gallery, analyses, and membership select evidence independently and can have different ages;
the boundary does not imply that their sources were observed together. Re-extraction does not
advance acquisition age. list_composed_search defaults to available listings only;
override filters.statuses explicitly for pending, sold, unavailable, or unknown listings. Older
completed analyses are reused under the initial permissive policy and labeled assumed. Search
cards supply fallback scalar details and a separately labeled preview_image when item-page evidence
is absent. Price is the exception to item-page precedence: the newest actual item-page or search-card
price observation wins. Ordinary refresh reuses usable retained item pages; it does not establish
that the remote item page is unchanged. Unless its search was cut short, a Facebook refresh rereads
the item page of each listing missing from its new search whose retained page does not already read
unavailable, and of each listing back in the search whose retained page reads unavailable. A page
reporting the listing unavailable, or redirecting to the Marketplace home, sets status unavailable.
A failed reread does not fail the refresh; it counts in availability_check_failures and makes the
refresh partial. A refresh updates price only for listings it actually observes; omission from
a later search neither refreshes nor clears an older price. Inspect the selected price evidence for
its source and observation time. A preview is not a complete gallery, and card prices may lack
currency. Search membership absence is not treated as proof that a listing is gone. A
price-partitioned search whose partitions were read only in part (search_coverage.complete=false)
has bounded comparison coverage, so absence_comparison_valid is false. Select an exact product-guide
record before analysis, and preserve record identifiers in conclusions. When creating a guide,
pass only its identity suffix; Carl adds the carl/product_guide namespace. Retire an unused identity
with set_product_guide_identity_retired after disabling all of its workspace bindings. Exact retired
versions remain readable, and include_retired=true reveals them in list_product_guides.
Product guides are versioned identification instructions, not typed extraction schemas or price/value
assessment recipes. Reports distinguish seller claims, visual evidence, and agent-reported external
research; those external pages are not independently archived by Carl. Keep later value or buyer-fit
judgments separate from this identification evidence.
For multi-step agent review, create a review workspace from a Facebook/eBay search run or a
marketplace search-group record and optional guide. A group becomes one track per source target.
Workspaces may mix sources. Review IDs use ebay:<item ID> for eBay and bare numeric Facebook IDs;
copy returned identities unchanged through reviews, claims, worksets, snapshots, and analysis. Add another phrase with create_workspace_search; after it
completes, refresh that track with request_workspace_refresh before requesting analysis. Refreshes
advance the selected track without replacing the workspace.
Use request_workspace_refresh_all with a workspace ID to refresh every enabled track whose initial
search completed, using each track's saved specification and default refresh options. It returns one
queued, active, skipped, or failed outcome per track, plus unique work IDs for get_work_status.
Disabled or incomplete tracks are skipped; one track's failure does not prevent the others from queueing.
An active refresh is reused atomically even if its captured options or specification differ from the
current track. Repeated bulk calls are safe while work remains active; after completion, another call
can queue a new refresh. request_workspace_refresh still requires a track ID when several tracks are eligible.
To adjust the same watch, read get_review_workspace, then revise_workspace_search_track with its
current search_specification_version as expected_version and the complete replacement search spec.
This preserves the track ID, listing first/last-seen history, and prior runs; inspect immutable
versions with list_workspace_search_track_versions. Revision alone performs no acquisition:
request_workspace_refresh queues the current version, while already queued refreshes keep their
captured version. Marketplace cannot change. Scope changes conservatively suppress absence
comparisons against other scopes; a listing outside a narrowed scope is not marked gone or sold.
request_search_refresh and request_workspace_refresh dispatch from the retained run; maximum_images is a global refresh
budget. eBay accepts maximum_pages and acquisition_stack overrides; Facebook traversal and route
overrides are not eBay settings and are rejected there. Analysis dispatches from retained observation
provenance and uses exact saved gallery and seller-description evidence for either source. Use list_workspace_listings for a
compact, available-only page over the deduplicated union of every track and its refresh ancestry.
It examines at most 500 candidates per call, defaults to a 10-second scan deadline (maximum 30),
and defaults to an 18,000-byte response budget. Rows are ordered by listing identifier.
Follow next_cursor even after an empty page; scan_stop_reason explains a partial scan.
On time_limit with an unchanged cursor, increase maximum_scan_seconds rather than repeatedly
submitting the same budget. Legacy listing cursors require a fresh scan.
Use location_query for a literal, case-insensitive location substring, or text_query to match
title, location or condition. These filters inspect retained scalar evidence, not descriptions.
Preview URLs are opt-in with include_preview_images; exact image counts, analyses and review
revision hashes require get_workspace_listing. Progress is reported every two seconds when
the client supplies a progress token. Search absence alone does not mark an older listing unavailable.
Use get_workspace_listing only
when the full composed fields and evidence for one exact listing are needed. Use
set_workspace_search_track_enabled to remove a track from
or restore it to the active union without deleting its retained history.
Facebook and eBay acquisition phases share the configured HTTP resource budget, with bounded
resident sessions for stateful requests. CPU phases are unmetered in the logical worker;
physical calls still drain before ownership is released, and callback/thread bounds still apply.
Providers add no separate CPU capacity limit. They have no additional built-in route-capacity or
temporal pacing limit. Explicit user schedules and custom constraints remain in force. If an initial track search
exhausts a transient transport or session failure, get_workspace_work_status reports it under
failed_work and successful=false; call retry_workspace_search_track with that stable track ID to
give the same track a fresh retry budget. Retried legacy tracks retain their route provenance.
When Proton is selected, a transport failure invalidates its shared transport before a replacement
is used; it does not add a delay to every queued search on that route.
Rename a workspace with rename_review_workspace. Archive or restore it with
set_review_workspace_archived; ordinary list_review_workspaces calls hide archived workspaces, while
include_archived=true reveals them and exact workspace operations remain available.
Use list_review_workspace_summaries for discovery: follow next_cursor while has_more is true.
It returns small identities and counts without per-track definitions. list_review_workspaces(compact=true)
adds concise track identities and states. Retrieve full work/run/specification references for one
workspace with get_review_workspace, or inspect exact versions with list_workspace_search_track_versions.
Attach multiple guides with add_workspace_product_guide. A binding is either pinned to one exact
record or follows the latest version of one guide identity; list_workspace_product_guides reports
the exact version currently resolved. Use update_workspace_product_guide_binding to rename,
enable, disable, pin, or advance it, and set_workspace_default_product_guide for the ordinary
workspace view. Analysis requests may override that default with either
product_guide_binding_identifier or an exact product_guide_record_identifier; every preview and
queued result reports both the binding and exact resolved guide record. Use
missing_for_selected_guide to reuse completed analysis under that exact guide across retained
observations. Preview reports new, reused, and excluded counts before work is queued.
After refresh work completes, use acquire_review_batch with its default unreviewed and stale states
to obtain the ordinary review set: newly discovered listings have no prior review, while listings
whose review-relevant projection components changed are stale. Unobserved listings are not classified
as changed merely because a search missed them. When several agents may review concurrently, use
acquire_review_batch with a stable, caller-generated
request_identifier and owner_identifier. It atomically issues a durable batch and claims only listings
not held by another active agent. Replay the same request identifier and unchanged request to recover
the exact response after interruption. Renew longer work with renew_review_claim, pass the claim token
and owner when recording reviews, using a new stable request identifier for that mutation, and release
unfinished members with release_review_claim. Successful review recording releases only the submitted
members; replay its unchanged request identifier after a lost response. MCP review writes require an
active claim-backed batch for ordinary per-listing work; uncoordinated batch issuance and direct
review writes are not exposed. After explicitly triaging the interesting listings, use
record_workspace_bulk_review to disposition a bounded workspace, workset, or selection snapshot.
Supplying claim credentials restricts bulk writes to matching active claim members; omit
both credentials only when intentionally reviewing the whole selection. Use
worksets or snapshots for explicit member-bounded writes; active-claim intersections
also bound the candidate set. These selections verify membership across full active ancestry
without the whole-workspace 100-run limit. Unrestricted workspace writes keep that safety bound. Use
revert_workspace_bulk_review with the bulk operation_identifier to restore prior review heads,
optionally excluding listings to preserve. Reversion retains audit history and later reviews.
It defaults to available, unreviewed listings,
records each current projection revision server-side, and aborts rather than writing a partial scan.
Exclude explicitly handled listing IDs when needed. Another owner's active claim or intervening review among the
selected listings aborts the entire mutation.
Batches distinguish issued work from inspected work. Use
get_review_workspace_activity to rediscover recent batches, reviews, worksets, snapshots, and active
claim summaries; claim tokens are intentionally omitted, so retain the acquisition response or replay
its request. Reuse overlapping static worksets for agent-created groupings, and freeze an exact bounded
group as a selection snapshot before a later bulk operation. Projection revisions report whether a
prior review is current or stale under the workspace's component policy; response size limits and
unrelated database activity do not change those revisions. Scalar revisions compare normalized
review values, not observation identities or redundant price formatting. Missing currency on a
new price observation carries forward retained known currency. Facebook does not assume USD;
eBay's explicit display convention is described above.
Review batches and get_workspace_listing expose scalar_field_changes (field, previous_value,
current_value) and scalar_comparison_available. An empty change list with comparison unavailable
is not proof of unchanged values. Older batch/bulk review baselines are recovered from retained
evidence only when verified against the recorded revision; new reviews retain scalar snapshots.
Use compact=true on acquire_review_batch for a bounded first summary page and the full claim.
Continue with get_review_batch_page using batch.next_cursor; workspace_next_cursor is a separate
short durable cursor for acquiring another batch. Treat it as opaque. Each summary carries only
projection_revision.aggregate_sha256. For a claimed batch, record_listing_reviews accepts this
aggregate-only revision and resolves the component hashes from the stored batch. Use an active
claim token or its owner identifier. It returns a compact receipt per review (record identifier,
disposition, aggregate hash); include_records=true adds full stored records with scalar
snapshots. Retrieve descriptions, images, seller details, and full
component hashes from that exact issued batch with get_review_batch_item; its evidence_table
contains exact evidence once, with evidence_reference keys
at each evidence location. get_workspace_listing returns current evidence; its compact=true mode
deduplicates seller profiles through a sellers map. Full stored batches remain
available for drill-down. Page responses report response_bytes and has_more. MCP results also report
size and continuation under _meta["carl/response"]. If kind=carl_tool_response_page appears, follow
get_tool_response_page and read json_fragment directly from structuredContent. All structured response
data is in structuredContent; text contains only a short notice for these responses. Concatenate json_fragment values as instructed. payload_format
distinguishes a single compact structured payload from a genuine text/image/mixed MCP result. The original operation
already ran; do not repeat it. After retaining every fragment, acknowledge the final page's cursor
with acknowledge=true for a small receipt. Retrieve unread pages before restarting this server.
Unread response capacity can block new mutations; read-only tools remain available and unread
pages stay retrievable. Compact acquisition always returns summary pages, with short durable
workspace and travel continuation references instead of raw ancestry cursors.
Preview analysis with preview_selection_analyses, then queue the unchanged intent with
request_selection_analyses. The workspace supplies the exact refreshed search run and product guide;
the selection may be the whole workspace, a claimed review batch, a workset, a frozen selection
snapshot, or an explicit bounded ID list. Available status is the default. Refresh the enabled tracks
containing the selected listings before requesting analyses; whole-workspace selection requires every
completed enabled track. The same workspace follows its refreshes.
Explicit IDs, batches, worksets, and snapshots look up their exact members directly and are independent
of the workspace candidate scan bound. Preview and request return skipped IDs with reasons for status,
scope, missing usable observations, policy exclusions, or maximum_items. Batch work preserves those skips
and adds runtime input failures. Whole-workspace selection scans at most maximum_candidate_listings_examined
members (2,500 by default). Check candidate_examination_limit_reached and increase that bound deliberately
when a complete whole-workspace plan is required.
get_listing_analysis omits Claude argv, its prompt, and output_metadata/modelUsage by default;
set include_details=true only for diagnostics.
Poll the returned work identifier with get_work_status when detailed diagnostics are needed. Prefer
get_workspace_work_status to check all root work requested by a workspace, or
wait_for_workspace_work for a short progress-reporting wait until it is idle. It defaults to 30
seconds, accepts at most 300 seconds, and returns the still-active status at timeout so callers can
poll again. Idle only means that no work is active; inspect successful,
terminal_failure_count, completed_with_failures_count, and failed_work to distinguish successful
completion from settled failures. Direct
observation-level analysis requests are not exposed through MCP.
"""


_TOOL_CONTEXT: ContextVar[tuple[str, int] | None] = ContextVar("carl_mcp_tool", default=None)


def _instrument_tool(function: Callable[..., Any], name: str) -> Callable[..., Any]:
    @wraps(function)
    async def instrumented(*args: Any, **kwargs: Any) -> Any:
        token = _TOOL_CONTEXT.set((name, perf_counter_ns()))
        try:
            return await function(*args, **kwargs)
        finally:
            _TOOL_CONTEXT.reset(token)

    return instrumented


async def _expected[T](
    operation: Callable[[], Awaitable[T]],
    *,
    error_log_path: Path | None = None,
    source_tree_sha256: str | None = None,
) -> T:
    try:
        return await operation()
    except IncompleteGalleryError as error:
        if error.gallery_absence_reason is not None:
            message = (
                f"The selected observation has no usable gallery ({error.gallery_absence_reason}). "
                "Set allow_incomplete_gallery=true to request text-only analysis."
            )
            raise ToolError(message) from error
        positions = ", ".join(str(value) for value in error.unavailable_gallery_orders)
        message = (
            f"The selected observation has unavailable gallery positions ({positions}). "
            "Set allow_incomplete_gallery=true to analyze the retained subset."
        )
        raise ToolError(message) from error
    except ReviewInputError as error:
        raise ToolError(str(error)) from error
    except TravelDataFailure as error:
        raise ToolError(f"{error.reason}: {error.message}") from None
    except KeyError as error:
        identifier = error.args[0] if error.args else "requested object"
        raise ToolError(f"Carl object was not found: {identifier}") from error
    except ToolError:
        raise
    except Exception as error:
        context = _TOOL_CONTEXT.get()
        message = await report_mcp_failure(
            error,
            log_path=error_log_path,
            tool_name=None if context is None else context[0],
            duration_ns=None if context is None else max(0, perf_counter_ns() - context[1]),
            source_tree_sha256=source_tree_sha256,
        )
        raise ToolError(message) from error


@dataclass(frozen=True, slots=True)
class ToolDefinition:
    name: str
    operation: tuple[str, ...]
    function: Callable[..., Any]
    description: str
    annotations: ToolAnnotations
    structured_output: bool = True


def _guide_result(
    value: ProductGuideDetails | ProductGuideConflict,
) -> ProductGuideMutationResult:
    if isinstance(value, ProductGuideConflict):
        return ProductGuideMutationResult(conflict=value)
    return ProductGuideMutationResult(product_guide=value)


async def _ready_operation[T](
    before_tool_call: Callable[[], Awaitable[None]],
    operation: Callable[[], Awaitable[T]],
) -> T:
    await before_tool_call()
    return await operation()


async def _already_ready() -> None:
    return None


_WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS = 2.0


def tool_definitions(
    application: ReviewApplication,
    *,
    before_tool_call: Callable[[], Awaitable[None]] = _already_ready,
    error_log_path: Path | None = None,
    response_store: ToolResponseStore | None = None,
) -> tuple[ToolDefinition, ...]:
    """Construct the immutable, duplicate-checked Carl MCP tool registry."""

    response_store = response_store or ToolResponseStore()

    async def get_travel_data_status(verify: bool = False) -> TravelDataStatus:
        """Read local readiness; verify=true queues exact selected-data verification and waits for the execution worker."""
        return await expected(lambda: application.get_travel_data_status(verify))

    async def list_travel_datasets(
        limit: Annotated[int, Field(ge=1, le=50)] = 20, cursor: str | None = None
    ) -> TravelDatasetPage:
        """Page installed immutable map and geocoder versions, marking selected datasets."""
        return await expected(lambda: application.list_travel_datasets(limit, cursor))

    async def request_travel_data_setup(
        request: TravelDataSetupRequest,
    ) -> RequestTravelDataSetupResult:
        """Explicitly queue setup/update of OSRM or GeoNames; requires a running worker, preserves old data, optionally activates after verification."""
        return await expected(lambda: application.request_travel_data_setup(request))

    async def activate_travel_dataset(
        provider: TravelDataProvider, dataset_identifier: str
    ) -> TravelDataStatus:
        """Queue verification and activation of an exact installed dataset, then wait for the execution worker; never rebuilds."""
        return await expected(
            lambda: application.activate_travel_dataset(provider, dataset_identifier)
        )

    async def get_tool_response_page(
        cursor: str, acknowledge: bool = False
    ) -> ToolResponseReadResult:
        """Continue an oversized response; acknowledge its final cursor after retaining every fragment."""

        try:
            return ToolResponseReadResult(response_store.get_page(cursor, acknowledge=acknowledge))
        except ValueError as error:
            raise ToolError(str(error)) from error

    async def expected[T](operation: Callable[[], Awaitable[T]]) -> T:
        return await _expected(
            lambda: _ready_operation(before_tool_call, operation),
            error_log_path=error_log_path,
            source_tree_sha256=application.server_source_tree_sha256,
        )

    async def get_server_info() -> ServerInfo:
        """Identify this live Carl process, its source, database, and capabilities."""

        return await expected(application.get_server_info)

    async def get_activity_snapshot(
        recent_window_minutes: Annotated[int, Field(ge=1, le=7 * 24 * 60)] = 60,
        maximum_rows: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> ActivitySnapshot:
        """Inspect logical work, host-scoped resource reservations, sampled blockers, and network activity. Held units remain occupied during cleanup; blocker observations are not admission guarantees."""

        return await expected(
            lambda: application.get_activity_snapshot(recent_window_minutes, maximum_rows)
        )

    async def get_composed_listing(
        request: GetComposedListingRequest,
    ) -> ComposedListingProjection:
        """Compose one listing from retained evidence at a fixed database boundary."""

        return await expected(lambda: application.get_composed_listing(request))

    async def list_composed_search(
        request: ListComposedSearchRequest,
    ) -> ComposedListingPage:
        """Page through an on-demand search projection, available-only by default."""

        return await expected(lambda: application.list_composed_search(request))

    async def create_review_workspace(
        request: CreateReviewWorkspaceRequest,
    ) -> ReviewWorkspace:
        """Create a durable review context for one search run and optional product guide."""

        return await expected(lambda: application.create_review_workspace(request))

    async def list_review_workspaces(
        include_archived: bool = False,
        compact: bool = False,
    ) -> tuple[ReviewWorkspace, ...] | tuple[CompactReviewWorkspace, ...]:
        """List active workspaces; compact mode omits full search specifications."""

        return await expected(
            lambda: application.list_review_workspaces(
                include_archived=include_archived, compact=compact
            )
        )

    async def get_review_workspace(record_identifier: str) -> ReviewWorkspace:
        """Get one workspace's full track specifications and work/run references."""

        return await expected(lambda: application.get_review_workspace(record_identifier))

    async def list_review_workspace_summaries(
        request: ListReviewWorkspaceSummariesRequest | None = None,
    ) -> ReviewWorkspaceSummariesPage:
        """Page small workspace identities and counts within a byte budget."""

        return await expected(
            lambda: application.list_review_workspace_summaries(
                request or ListReviewWorkspaceSummariesRequest()
            )
        )

    async def rename_review_workspace(
        workspace_record_identifier: str,
        name: str,
    ) -> ReviewWorkspace:
        """Rename a workspace without changing its stable identity or retained history."""

        request = RenameReviewWorkspaceRequest(
            workspace_record_identifier=workspace_record_identifier,
            name=name,
        )
        return await expected(lambda: application.rename_review_workspace(request))

    async def set_review_workspace_archived(
        workspace_record_identifier: str,
        archived: bool,
    ) -> ReviewWorkspace:
        """Archive or restore a workspace; archived workspaces remain exactly addressable."""

        request = SetReviewWorkspaceArchivedRequest(
            workspace_record_identifier=workspace_record_identifier,
            archived=archived,
        )
        return await expected(lambda: application.set_review_workspace_archived(request))

    async def add_workspace_product_guide(
        request: AddWorkspaceProductGuideRequest,
    ) -> WorkspaceProductGuideBinding:
        """Attach a pinned or follow-latest product guide to a review workspace."""

        return await expected(lambda: application.add_workspace_product_guide(request))

    async def update_workspace_product_guide_binding(
        request: UpdateWorkspaceProductGuideBindingRequest,
    ) -> WorkspaceProductGuideBinding:
        """Rename, enable, disable, pin, or advance one workspace guide binding."""

        return await expected(lambda: application.update_workspace_product_guide_binding(request))

    async def set_workspace_default_product_guide(
        request: SetWorkspaceDefaultProductGuideRequest,
    ) -> ReviewWorkspace:
        """Choose or clear the guide binding used by default for workspace operations."""

        return await expected(lambda: application.set_workspace_default_product_guide(request))

    async def list_workspace_product_guides(
        workspace_record_identifier: str,
        include_disabled: bool = False,
    ) -> tuple[WorkspaceProductGuideBinding, ...]:
        """List enabled workspace guide bindings, optionally including disabled bindings."""

        return await expected(
            lambda: application.list_workspace_product_guides(
                workspace_record_identifier,
                include_disabled=include_disabled,
            )
        )

    async def list_workspace_listings(
        request: ListWorkspaceListingsRequest,
        context: Context,
    ) -> WorkspaceListingPage:
        """Browse a bounded workspace index with text/location filters and progress; follow next_cursor for partial pages and use get_workspace_listing for details."""

        started = anyio.current_time()
        await context.report_progress(0, message="Scanning retained workspace listings")

        async def heartbeat() -> None:
            while True:
                await anyio.sleep(_WORKSPACE_LISTING_PROGRESS_INTERVAL_SECONDS)
                elapsed = anyio.current_time() - started
                await context.report_progress(
                    elapsed,
                    message=f"Scanning retained workspace listings ({elapsed:.0f}s elapsed)",
                )

        page: WorkspaceListingPage | None = None
        error: BaseException | None = None
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(heartbeat)
            try:
                page = await expected(lambda: application.list_workspace_listings(request))
            except BaseException as caught:
                # Preserve expected tool errors instead of wrapping them in a
                # task-group exception alongside the heartbeat's cancellation.
                error = caught
            finally:
                tasks.cancel_scope.cancel()
        if error is not None:
            raise error
        assert page is not None
        await context.report_progress(
            anyio.current_time() - started,
            message=(
                f"Examined {page.examined_candidate_listing_count} candidate listings; "
                f"returned {len(page.listings)}"
                + ("; continue with next_cursor" if page.next_cursor is not None else "")
            ),
        )
        return page

    async def get_workspace_listing(
        request: GetWorkspaceListingRequest,
    ) -> WorkspaceListingResponse:
        """Compose a workspace listing with review state and normalized scalar old-to-new changes."""

        return WorkspaceListingResponse(
            await expected(lambda: application.get_workspace_listing(request))
        )

    async def list_workspace_search_results(
        request: ListWorkspaceSearchResultsRequest,
    ) -> WorkspaceSearchResultsPage:
        """Read one track's latest retained cards and sold comparables without detail composition or network calls."""

        return await expected(lambda: application.list_workspace_search_results(request))

    async def create_workspace_search(
        request: CreateWorkspaceSearchRequest,
    ) -> CreateWorkspaceSearchResult:
        """Queue a new search phrase as another search track in a workspace."""

        return await expected(lambda: application.create_workspace_search(request))

    async def retry_workspace_search_track(
        request: RetryWorkspaceSearchTrackRequest,
    ) -> RetryWorkspaceSearchTrackResult:
        """Retry a workspace track creation that exhausted a transient network failure."""

        return await expected(lambda: application.retry_workspace_search_track(request))

    async def revise_workspace_search_track(
        request: ReviseWorkspaceSearchTrackRequest,
    ) -> WorkspaceSearchTrack:
        """Version a track's complete search spec without replacing its history or queueing acquisition; expected_version guards concurrent edits."""

        return await expected(lambda: application.revise_workspace_search_track(request))

    async def list_workspace_search_track_versions(
        workspace_record_identifier: str,
        track_identifier: str,
    ) -> tuple[WorkspaceSearchTrackSpecificationRecord, ...]:
        """Read immutable search-spec versions for one stable workspace track without network calls."""

        return await expected(
            lambda: application.list_workspace_search_track_versions(
                workspace_record_identifier, track_identifier
            )
        )

    async def request_workspace_refresh(
        request: RequestWorkspaceRefreshRequest,
    ) -> RequestWorkspaceRefreshResult:
        """Queue a refresh of one workspace search track, defaulting when only one exists."""

        return await expected(lambda: application.request_workspace_refresh(request))

    async def request_workspace_refresh_all(
        request: RequestWorkspaceRefreshAllRequest,
    ) -> RequestWorkspaceRefreshAllResult:
        """Refresh all enabled, initialized workspace tracks using saved specs and default options; return per-track outcomes and reuse active work."""

        return await expected(lambda: application.request_workspace_refresh_all(request))

    async def set_workspace_search_track_enabled(
        request: SetWorkspaceSearchTrackEnabledRequest,
    ) -> WorkspaceSearchTrack:
        """Enable or disable a workspace search track while retaining its history."""

        return await expected(lambda: application.set_workspace_search_track_enabled(request))

    async def get_review_workspace_activity(
        workspace_record_identifier: str,
        maximum_recent_batches: Annotated[int, Field(ge=0, le=100)] = 20,
        maximum_recent_reviews: Annotated[int, Field(ge=0, le=500)] = 100,
        maximum_recent_selection_snapshots: Annotated[int, Field(ge=0, le=100)] = 20,
    ) -> ReviewWorkspaceActivity:
        """Rediscover recent batches, reviews, worksets, and snapshots in one workspace."""

        return await expected(
            lambda: application.get_review_workspace_activity(
                workspace_record_identifier,
                maximum_recent_batches=maximum_recent_batches,
                maximum_recent_reviews=maximum_recent_reviews,
                maximum_recent_selection_snapshots=(maximum_recent_selection_snapshots),
            )
        )

    async def get_workspace_work_status(
        workspace_record_identifier: str,
        maximum_active_work: Annotated[int, Field(ge=1, le=100)] = 20,
        maximum_failed_work: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> WorkspaceWorkStatus:
        """Check active and failed root work; successful is false if any request failed."""

        return await expected(
            lambda: application.get_workspace_work_status(
                workspace_record_identifier,
                maximum_active_work=maximum_active_work,
                maximum_failed_work=maximum_failed_work,
            )
        )

    async def wait_for_workspace_work(
        workspace_record_identifier: str,
        context: Context,
        timeout_seconds: Annotated[float, Field(ge=0, le=300)] = 30,
        maximum_active_work: Annotated[int, Field(ge=1, le=100)] = 20,
        maximum_failed_work: Annotated[int, Field(ge=1, le=100)] = 20,
    ) -> WorkspaceWorkWaitResult:
        """Wait up to five minutes for workspace work, reporting progress every five seconds."""

        async def report_progress(status: WorkspaceWorkStatus, waited_seconds: float) -> None:
            await context.report_progress(
                waited_seconds,
                timeout_seconds,
                (f"{status.queued_count} queued, {status.in_progress_count} in progress"),
            )

        return await expected(
            lambda: application.wait_for_workspace_work(
                workspace_record_identifier,
                timeout_seconds=timeout_seconds,
                maximum_active_work=maximum_active_work,
                maximum_failed_work=maximum_failed_work,
                progress=report_progress,
            )
        )

    async def acquire_review_batch(
        request: AcquireReviewBatchRequest,
    ) -> ReviewBatchAcquisitionResponse:
        """Idempotently issue a batch and claim its listings for one concurrent agent."""

        return ReviewBatchAcquisitionResponse(
            await expected(lambda: application.acquire_review_batch(request))
        )

    async def renew_review_claim(request: RenewReviewClaimRequest) -> ReviewClaimLease:
        """Idempotently extend an active review claim owned by this agent."""

        return await expected(lambda: application.renew_review_claim(request))

    async def release_review_claim(
        request: ReleaseReviewClaimRequest,
    ) -> ReleaseReviewClaimResult:
        """Idempotently release every unfinished member of one active review claim."""

        return await expected(lambda: application.release_review_claim(request))

    async def get_review_batch(record_identifier: str) -> ReviewBatch:
        """Resume one exact durable review batch."""

        return await expected(lambda: application.get_review_batch(record_identifier))

    async def get_review_batch_page(request: GetReviewBatchPageRequest) -> ReviewBatchPage:
        """Read a byte-bounded page of immutable batch summaries without acquiring another claim."""

        return await expected(lambda: application.get_review_batch_page(request))

    async def get_review_batch_item(request: GetReviewBatchItemRequest) -> InternedReviewBatchItem:
        """Get one frozen item with exact evidence interned once in its evidence_table."""

        return intern_review_batch_item(
            await expected(lambda: application.get_review_batch_item(request))
        )

    async def record_listing_reviews(
        request: RecordClaimedListingReviewsRequest,
    ) -> RecordListingReviewsReceipt:
        """Record through an active claimed batch using its token or owner and full or aggregate-only projection hashes."""

        application_request = RecordListingReviewsRequest.model_validate(
            request.model_dump(exclude={"include_records"})
        )
        result = await expected(lambda: application.record_listing_reviews(application_request))
        return listing_review_receipt(
            result,
            workspace_record_identifier=request.workspace_record_identifier,
            batch_record_identifier=request.batch_record_identifier,
            include_records=request.include_records,
        )

    async def record_workspace_bulk_review(
        request: RecordWorkspaceBulkReviewRequest,
    ) -> RecordWorkspaceBulkReviewResult:
        """Review a bounded selection; claim credentials restrict writes to your active claim members."""

        return await expected(lambda: application.record_workspace_bulk_review(request))

    async def revert_workspace_bulk_review(
        request: RevertWorkspaceBulkReviewRequest,
    ) -> RevertWorkspaceBulkReviewResult:
        """Revert reviews from an exact bulk operation, optionally preserving excluded listings; retain history and later reviews. Idempotent by request_identifier."""
        return await expected(lambda: application.revert_workspace_bulk_review(request))

    async def create_review_workset(
        request: CreateReviewWorksetRequest,
        compact: bool = True,
    ) -> ReviewWorksetSummary | ReviewWorkset | ReviewWorksetConflict:
        """Create a workset with a compact membership-count receipt; compact=false returns IDs."""

        workset = await expected(lambda: application.create_review_workset(request))
        if compact and isinstance(workset, ReviewWorkset):
            return ReviewWorksetSummary(
                record_identifier=workset.record_identifier,
                workset_identifier=workset.workset_identifier,
                name=workset.name,
                version=workset.version,
                member_count=len(workset.listing_identifiers),
            )
        return workset

    async def update_review_workset(
        request: UpdateReviewWorksetRequest,
    ) -> ReviewWorkset | ReviewWorksetConflict:
        """Add or remove members using optimistic workset version control."""

        return await expected(lambda: application.update_review_workset(request))

    async def list_review_worksets(
        workspace_record_identifier: str,
    ) -> tuple[ReviewWorkset, ...]:
        """List the current versions of a workspace's reusable static groups."""

        return await expected(lambda: application.list_review_worksets(workspace_record_identifier))

    async def create_selection_snapshot(
        request: CreateSelectionSnapshotRequest,
    ) -> SelectionSnapshot:
        """Freeze exact listing identities and projection revisions for a later operation."""

        return await expected(lambda: application.create_selection_snapshot(request))

    async def get_selection_snapshot(record_identifier: str) -> SelectionSnapshot:
        """Get one exact frozen selection and its listing revisions."""

        return await expected(lambda: application.get_selection_snapshot(record_identifier))

    async def list_search_runs(query: str | None = None, limit: int = 50) -> SearchRunPage:
        """List recent retained searches so an exact run can be selected for refresh."""

        return await expected(lambda: application.list_search_runs(query, limit))

    async def get_search_run_listings(
        search_run_record_identifier: str,
        offset: Annotated[int, Field(ge=0)] = 0,
        limit: Annotated[int, Field(ge=1, le=500)] = 100,
    ) -> SearchRunListingsPage:
        """Page through the exact listing IDs returned by one retained search run."""

        return await expected(
            lambda: application.get_search_run_listings(search_run_record_identifier, offset, limit)
        )

    async def create_search(request: CreateMarketplaceSearchRequest) -> MarketplaceSearch:
        """Create a durable search group and queue each initial target once."""

        return await expected(lambda: application.create_marketplace_search(request))

    async def get_search(search_record_identifier: str) -> MarketplaceSearch:
        """Get targets, retained executions, and collection classifications, including failed runs."""

        return await expected(lambda: application.get_marketplace_search(search_record_identifier))

    async def list_search_results(
        request: ListMarketplaceSearchResultsRequest,
    ) -> MarketplaceSearchResultsPage:
        """Page retained cards with live execution warnings; zero cards need not mean success."""

        return await expected(lambda: application.list_marketplace_search_results(request))

    async def add_search_target(request: AddMarketplaceSearchTargetRequest) -> MarketplaceSearch:
        """Add and initially run one target without changing historical membership."""

        return await expected(lambda: application.add_marketplace_search_target(request))

    async def set_search_target_enabled(
        request: SetMarketplaceSearchTargetEnabledRequest,
    ) -> MarketplaceSearch:
        """Enable or disable future runs while retaining every historical execution."""

        return await expected(lambda: application.set_marketplace_search_target_enabled(request))

    async def run_search(request: RunMarketplaceSearchRequest) -> MarketplaceSearch:
        """Queue each enabled target and append the resulting executions to the group."""

        return await expected(lambda: application.run_marketplace_search(request))

    async def request_search_refresh(
        request: SearchRefreshRequest,
    ) -> SearchRefreshRequestResult:
        """Queue a durable search, detail-page, and missing-image refresh workflow."""

        return await expected(lambda: application.request_search_refresh(request))

    async def request_listing_route_refresh(
        request: RequestListingRouteRefresh,
    ) -> RequestListingRouteRefreshResult:
        """Queue only driving-distance/time refresh for one listing; retain an independent estimate record."""

        return await expected(lambda: application.request_listing_route_refresh(request))

    async def request_workspace_route_refresh(
        request: RequestWorkspaceRouteRefresh,
    ) -> WorkspaceRouteRefreshResult:
        """Queue routes for a bounded workspace or batch page; follow next_cursor with a new request ID. Skip current estimates by default; reviews and claims do not restrict routing."""
        return await expected(lambda: application.request_workspace_route_refresh(request))

    async def get_listing_route_estimate(record_identifier: str) -> TravelEstimateRecord:
        """Read one immutable driving estimate, its frozen destination and origin identity."""

        return await expected(lambda: application.get_listing_route_estimate(record_identifier))

    async def request_search_pipeline(
        request: RequestSearchPipelineRequest,
    ) -> SearchPipelineRequestResult:
        """Request bounded details, images, or exact-guide analysis for an explicit search scope; replay safely by request ID."""

        return await expected(lambda: application.request_search_pipeline(request))

    async def get_search_pipeline(work_identifier: str) -> SearchPipelineStatus:
        """Read a durable processing intent's frozen scope, stage counts, budgets, and bounded listing progress."""

        return await expected(lambda: application.get_search_pipeline(work_identifier))

    async def preview_selection_analyses(
        request: SelectionAnalysesRequest,
    ) -> SelectionAnalysesPreview:
        """Preview analysis counts for a workspace, batch, workset, snapshot, or ID list."""

        return await expected(lambda: application.preview_selection_analyses(request))

    async def request_selection_analyses(
        request: SelectionAnalysesRequest,
    ) -> SelectionAnalysesRequestResult:
        """Queue analysis for a workspace-native selection using its exact guide and search."""

        return await expected(lambda: application.request_selection_analyses(request))

    async def get_listing_analysis(
        record_identifier: str, include_details: bool = False
    ) -> AnalysisReport:
        """Get one complete retained analysis report by its exact record identifier."""

        return await expected(
            lambda: application.get_listing_analysis(
                record_identifier, include_details=include_details
            )
        )

    async def get_provenance(
        object_identifier: str,
        maximum_output_edges: Annotated[int | None, Field(ge=0, le=100)] = 0,
    ) -> ProvenanceObject:
        """Get provenance with no outputs by default, a bounded number, or all with null."""

        return await expected(
            lambda: application.get_provenance(object_identifier, maximum_output_edges)
        )

    async def request_listing_details(
        request: RequestEbayListingDetailsRequest,
    ) -> RequestListingDetailsResult:
        """Queue source-dispatched item/description/image follow-up; reuse a saved page unless refreshed."""
        return await expected(lambda: application.request_listing_details(request))

    async def get_listing_details(
        request: GetMarketplaceListingRequest,
    ) -> MarketplaceListingDetails:
        """Read retained Facebook or eBay item details and gallery outcomes without collection."""
        return await expected(lambda: application.get_listing_details(request))

    async def get_listing_image(artifact_identifier: str) -> ImageContent:
        """Return one exact validated listing image artifact for multimodal inspection."""

        image = await expected(lambda: application.get_image(artifact_identifier))
        encoded = await run_cpu(base64.b64encode, image.content)
        return ImageContent(
            data=encoded.decode("ascii"),
            mime_type=image.media_type,
            _meta={
                "carl/artifactIdentifier": image.artifact_identifier,
                "carl/sha256": image.sha256,
            },
        )

    async def list_product_guides(
        include_retired: bool = False,
    ) -> tuple[ProductGuideSummary, ...]:
        """List guide versions available for analysis, optionally including retired identities."""

        return await expected(
            lambda: application.list_product_guides(include_retired=include_retired)
        )

    async def get_product_guide(record_identifier: str) -> ProductGuideDetails:
        """Get an exact product-guide version and its retained text."""

        return await expected(lambda: application.get_product_guide(record_identifier))

    async def create_product_guide(
        request: CreateProductGuideRequest,
    ) -> ProductGuideMutationResult:
        """Create a guide; pass only the identity suffix because Carl adds carl/product_guide."""

        return _guide_result(await expected(lambda: application.create_product_guide(request)))

    async def revise_product_guide(
        request: ReviseProductGuideRequest,
    ) -> ProductGuideMutationResult:
        """Create a new guide version if the expected base is still current."""

        return _guide_result(await expected(lambda: application.revise_product_guide(request)))

    async def set_product_guide_identity_retired(
        request: SetProductGuideIdentityRetiredRequest,
    ) -> ProductGuideSummary:
        """Retire or restore a whole guide identity while preserving every exact version."""

        return await expected(lambda: application.set_product_guide_identity_retired(request))

    async def retry_refresh_finalization(
        request: RetryRefreshFinalizationRequest,
    ) -> RetryRefreshFinalizationResult:
        """Explicitly resume a failed refresh handler from retained results without rerunning search."""
        return await expected(lambda: application.retry_refresh_finalization(request))

    async def retry_item_failures(
        request: RetryItemFailuresRequest,
    ) -> RetryItemFailuresResult:
        """Retry a settled refresh's transient item-page failures without repeating its search."""
        return await expected(lambda: application.retry_item_failures(request))

    async def retry_image_failures(
        request: RetryImageFailuresRequest,
    ) -> RetryImageFailuresResult:
        """Requeue terminal image work linked to one exact search run or refresh."""

        return await expected(lambda: application.retry_image_failures(request))

    async def cancel_work(
        work_identifier: str,
        reason: Annotated[str, Field(min_length=1, max_length=2000)],
        include_descendants: bool = True,
    ) -> WorkCancellationResult:
        """Cancel an exact root and, by default, its descendants. Running work stops cooperatively; evidence and checkpoints remain. Large ID results continue with get_tool_response_page."""

        return await expected(
            lambda: application.cancel_work(work_identifier, reason, include_descendants)
        )

    async def cancel_workspace_work(
        workspace_record_identifier: str,
        reason: Annotated[str, Field(min_length=1, max_length=2000)],
    ) -> WorkCancellationResult:
        """Cancel all pending/running workspace roots and their descendants, even without workers. Large ID results continue with get_tool_response_page."""

        return await expected(
            lambda: application.cancel_workspace_work(workspace_record_identifier, reason)
        )

    async def cancel_all_work(
        reason: Annotated[str, Field(min_length=1, max_length=2000)],
        confirm: bool = False,
    ) -> WorkCancellationResult:
        """Stop every pending/running work item. Requires explicit confirm=true. Large ID results continue with get_tool_response_page."""

        return await expected(lambda: application.cancel_all_work(reason, confirm))

    async def get_work_status(
        work_identifier: str,
        include_details: bool = False,
    ) -> WorkStatus:
        """Get live progress and bounded scheduler observations; include details only for raw durable diagnostic fields. Logical cancellation does not imply physical resources have been released."""

        return await expected(lambda: application.get_work_status(work_identifier, include_details))

    definitions = (
        ToolDefinition(
            "cancel_work",
            ("carl", "work", "cancel"),
            cancel_work,
            cancel_work.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "cancel_workspace_work",
            ("carl", "work", "cancel_workspace"),
            cancel_workspace_work,
            cancel_workspace_work.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "cancel_all_work",
            ("carl", "work", "cancel_all"),
            cancel_all_work,
            cancel_all_work.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "get_review_batch_item",
            ("carl", "review", "get_batch_item"),
            get_review_batch_item,
            get_review_batch_item.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_tool_response_page",
            ("carl", "mcp", "get_tool_response_page"),
            get_tool_response_page,
            get_tool_response_page.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_server_info",
            ("carl", "mcp", "get_server_info"),
            get_server_info,
            get_server_info.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_activity_snapshot",
            ("carl", "activity", "get_snapshot"),
            get_activity_snapshot,
            get_activity_snapshot.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_composed_listing",
            ("carl", "review", "get_composed_listing"),
            get_composed_listing,
            get_composed_listing.__doc__ or "",
            _OPEN_WORLD_READ_ONLY,
        ),
        ToolDefinition(
            "list_composed_search",
            ("carl", "review", "list_composed_search"),
            list_composed_search,
            list_composed_search.__doc__ or "",
            _OPEN_WORLD_READ_ONLY,
        ),
        ToolDefinition(
            "create_review_workspace",
            ("carl", "review", "create_workspace"),
            create_review_workspace,
            create_review_workspace.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "list_review_workspaces",
            ("carl", "review", "list_workspaces"),
            list_review_workspaces,
            list_review_workspaces.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_review_workspace",
            ("carl", "review", "get_workspace"),
            get_review_workspace,
            get_review_workspace.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "list_review_workspace_summaries",
            ("carl", "review", "list_workspace_summaries"),
            list_review_workspace_summaries,
            list_review_workspace_summaries.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "rename_review_workspace",
            ("carl", "review", "rename_workspace"),
            rename_review_workspace,
            rename_review_workspace.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "set_review_workspace_archived",
            ("carl", "review", "set_workspace_archived"),
            set_review_workspace_archived,
            set_review_workspace_archived.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "add_workspace_product_guide",
            ("carl", "review", "add_workspace_product_guide"),
            add_workspace_product_guide,
            add_workspace_product_guide.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "update_workspace_product_guide_binding",
            ("carl", "review", "update_workspace_product_guide_binding"),
            update_workspace_product_guide_binding,
            update_workspace_product_guide_binding.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "set_workspace_default_product_guide",
            ("carl", "review", "set_workspace_default_product_guide"),
            set_workspace_default_product_guide,
            set_workspace_default_product_guide.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "list_workspace_product_guides",
            ("carl", "review", "list_workspace_product_guides"),
            list_workspace_product_guides,
            list_workspace_product_guides.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "list_workspace_listings",
            ("carl", "review", "list_workspace_listings"),
            list_workspace_listings,
            list_workspace_listings.__doc__ or "",
            _OPEN_WORLD_READ_ONLY,
        ),
        ToolDefinition(
            "get_workspace_listing",
            ("carl", "review", "get_workspace_listing"),
            get_workspace_listing,
            get_workspace_listing.__doc__ or "",
            _OPEN_WORLD_READ_ONLY,
        ),
        ToolDefinition(
            "list_workspace_search_results",
            ("carl", "review", "list_workspace_search_results"),
            list_workspace_search_results,
            list_workspace_search_results.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "create_workspace_search",
            ("carl", "review", "create_workspace_search"),
            create_workspace_search,
            create_workspace_search.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "retry_workspace_search_track",
            ("carl", "review", "retry_workspace_search_track"),
            retry_workspace_search_track,
            retry_workspace_search_track.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "revise_workspace_search_track",
            ("carl", "review", "revise_workspace_search_track"),
            revise_workspace_search_track,
            revise_workspace_search_track.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "list_workspace_search_track_versions",
            ("carl", "review", "list_workspace_search_track_versions"),
            list_workspace_search_track_versions,
            list_workspace_search_track_versions.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "request_workspace_refresh",
            ("carl", "review", "request_workspace_refresh"),
            request_workspace_refresh,
            request_workspace_refresh.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "request_workspace_refresh_all",
            ("carl", "review", "request_workspace_refresh_all"),
            request_workspace_refresh_all,
            request_workspace_refresh_all.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "set_workspace_search_track_enabled",
            ("carl", "review", "set_workspace_search_track_enabled"),
            set_workspace_search_track_enabled,
            set_workspace_search_track_enabled.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "get_review_workspace_activity",
            ("carl", "review", "get_workspace_activity"),
            get_review_workspace_activity,
            get_review_workspace_activity.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_workspace_work_status",
            ("carl", "review", "get_workspace_work_status"),
            get_workspace_work_status,
            get_workspace_work_status.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "wait_for_workspace_work",
            ("carl", "review", "wait_for_workspace_work"),
            wait_for_workspace_work,
            wait_for_workspace_work.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "acquire_review_batch",
            ("carl", "review", "acquire_batch"),
            acquire_review_batch,
            acquire_review_batch.__doc__ or "",
            _IDEMPOTENT_OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "renew_review_claim",
            ("carl", "review", "renew_claim"),
            renew_review_claim,
            renew_review_claim.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "release_review_claim",
            ("carl", "review", "release_claim"),
            release_review_claim,
            release_review_claim.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "get_review_batch",
            ("carl", "review", "get_batch"),
            get_review_batch,
            get_review_batch.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_review_batch_page",
            ("carl", "review", "get_batch_page"),
            get_review_batch_page,
            get_review_batch_page.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "record_listing_reviews",
            ("carl", "review", "record_listing_reviews"),
            record_listing_reviews,
            record_listing_reviews.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "record_workspace_bulk_review",
            ("carl", "review", "record_workspace_bulk_review"),
            record_workspace_bulk_review,
            record_workspace_bulk_review.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "revert_workspace_bulk_review",
            ("carl", "review", "revert_workspace_bulk_review"),
            revert_workspace_bulk_review,
            revert_workspace_bulk_review.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "create_review_workset",
            ("carl", "review", "create_workset"),
            create_review_workset,
            create_review_workset.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "update_review_workset",
            ("carl", "review", "update_workset"),
            update_review_workset,
            update_review_workset.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "list_review_worksets",
            ("carl", "review", "list_worksets"),
            list_review_worksets,
            list_review_worksets.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "create_selection_snapshot",
            ("carl", "review", "create_selection_snapshot"),
            create_selection_snapshot,
            create_selection_snapshot.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "get_selection_snapshot",
            ("carl", "review", "get_selection_snapshot"),
            get_selection_snapshot,
            get_selection_snapshot.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "list_search_runs",
            ("carl", "facebook", "list_search_runs"),
            list_search_runs,
            list_search_runs.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_search_run_listings",
            ("carl", "facebook", "get_search_run_listings"),
            get_search_run_listings,
            get_search_run_listings.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "create_search",
            ("carl", "marketplace", "create_search"),
            create_search,
            create_search.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "get_search",
            ("carl", "marketplace", "get_search"),
            get_search,
            get_search.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "list_search_results",
            ("carl", "marketplace", "list_search_results"),
            list_search_results,
            list_search_results.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "add_search_target",
            ("carl", "marketplace", "add_search_target"),
            add_search_target,
            add_search_target.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "set_search_target_enabled",
            ("carl", "marketplace", "set_search_target_enabled"),
            set_search_target_enabled,
            set_search_target_enabled.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "run_search",
            ("carl", "marketplace", "run_search"),
            run_search,
            run_search.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "request_search_refresh",
            ("carl", "facebook", "request_search_refresh"),
            request_search_refresh,
            request_search_refresh.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "request_search_pipeline",
            ("carl", "marketplace", "request_search_pipeline"),
            request_search_pipeline,
            request_search_pipeline.__doc__ or "",
            _IDEMPOTENT_OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "get_search_pipeline",
            ("carl", "marketplace", "get_search_pipeline"),
            get_search_pipeline,
            get_search_pipeline.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "preview_selection_analyses",
            ("carl", "review", "preview_selection_analyses"),
            preview_selection_analyses,
            preview_selection_analyses.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "request_selection_analyses",
            ("carl", "review", "request_selection_analyses"),
            request_selection_analyses,
            request_selection_analyses.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "request_listing_route_refresh",
            ("carl", "travel", "request_listing_route_refresh"),
            request_listing_route_refresh,
            request_listing_route_refresh.__doc__ or "",
            _IDEMPOTENT_OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "request_workspace_route_refresh",
            ("carl", "travel", "request_workspace_route_refresh"),
            request_workspace_route_refresh,
            request_workspace_route_refresh.__doc__ or "",
            _IDEMPOTENT_OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "get_travel_data_status",
            ("carl", "travel", "get_travel_data_status"),
            get_travel_data_status,
            get_travel_data_status.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "list_travel_datasets",
            ("carl", "travel", "list_travel_datasets"),
            list_travel_datasets,
            list_travel_datasets.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "request_travel_data_setup",
            ("carl", "travel", "request_travel_data_setup"),
            request_travel_data_setup,
            request_travel_data_setup.__doc__ or "",
            _IDEMPOTENT_OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "activate_travel_dataset",
            ("carl", "travel", "activate_travel_dataset"),
            activate_travel_dataset,
            activate_travel_dataset.__doc__ or "",
            _IDEMPOTENT_LOCAL_MUTATION,
        ),
        ToolDefinition(
            "get_listing_route_estimate",
            ("carl", "travel", "get_listing_route_estimate"),
            get_listing_route_estimate,
            get_listing_route_estimate.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_listing_analysis",
            ("carl", "review", "get_listing_analysis"),
            get_listing_analysis,
            get_listing_analysis.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_provenance",
            ("carl", "review", "get_provenance"),
            get_provenance,
            get_provenance.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_listing_image",
            ("carl", "review", "get_listing_image"),
            get_listing_image,
            get_listing_image.__doc__ or "",
            _READ_ONLY,
            structured_output=False,
        ),
        ToolDefinition(
            "request_listing_details",
            ("carl", "marketplace", "request_listing_details"),
            request_listing_details,
            request_listing_details.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "get_listing_details",
            ("carl", "marketplace", "get_listing_details"),
            get_listing_details,
            get_listing_details.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "list_product_guides",
            ("carl", "review", "list_product_guides"),
            list_product_guides,
            list_product_guides.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "get_product_guide",
            ("carl", "review", "get_product_guide"),
            get_product_guide,
            get_product_guide.__doc__ or "",
            _READ_ONLY,
        ),
        ToolDefinition(
            "create_product_guide",
            ("carl", "review", "create_product_guide"),
            create_product_guide,
            create_product_guide.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "revise_product_guide",
            ("carl", "review", "revise_product_guide"),
            revise_product_guide,
            revise_product_guide.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "set_product_guide_identity_retired",
            ("carl", "review", "set_product_guide_identity_retired"),
            set_product_guide_identity_retired,
            set_product_guide_identity_retired.__doc__ or "",
            _LOCAL_MUTATION,
        ),
        ToolDefinition(
            "retry_image_failures",
            ("carl", "facebook", "retry_image_failures"),
            retry_image_failures,
            retry_image_failures.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "retry_refresh_finalization",
            ("carl", "marketplace", "retry_refresh_finalization"),
            retry_refresh_finalization,
            retry_refresh_finalization.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "retry_item_failures",
            ("carl", "marketplace", "retry_item_failures"),
            retry_item_failures,
            retry_item_failures.__doc__ or "",
            _OPEN_WORLD_MUTATION,
        ),
        ToolDefinition(
            "get_work_status",
            ("carl", "review", "get_work_status"),
            get_work_status,
            get_work_status.__doc__ or "",
            _READ_ONLY,
        ),
    )
    if len({definition.name for definition in definitions}) != len(definitions):
        raise ValueError("Duplicate MCP tool name")
    if len({definition.operation for definition in definitions}) != len(definitions):
        raise ValueError("Duplicate MCP operation identity")
    return tuple(
        replace(definition, function=_instrument_tool(definition.function, definition.name))
        for definition in definitions
    )


def build_server(
    application: ReviewApplication,
    *,
    before_tool_call: Callable[[], Awaitable[None]] = _already_ready,
    error_log_path: Path | None = None,
) -> MCPServer:
    """Build a transport-independent Carl MCP server."""

    response_store = ToolResponseStore()
    definitions = tool_definitions(
        application,
        before_tool_call=before_tool_call,
        error_log_path=error_log_path,
        response_store=response_store,
    )
    package_version = version("carl")
    source_version = application.server_source_tree_sha256
    advertised_version = (
        package_version
        if source_version is None
        else f"{package_version}+source.{source_version[:12]}"
    )
    server = BudgetedMCPServer(
        response_store=response_store,
        name="carl",
        description="Review retained Carl evidence and request provenance-linked analysis",
        instructions=_INSTRUCTIONS,
        version=advertised_version,
    )
    for definition in definitions:
        server.add_tool(
            definition.function,
            name=definition.name,
            description=definition.description,
            annotations=definition.annotations,
            meta={
                "carl/operation": list(definition.operation),
            },
            structured_output=definition.structured_output,
        )
    return server


@dataclass(frozen=True, slots=True)
class McpRuntime:
    application: ReviewApplication
    server: MCPServer


class _DatabaseReadiness:
    """Gate tool execution while allowing the MCP transport to start immediately."""

    def __init__(self, error_log_path: Path | None = None) -> None:
        self._ready: anyio.Event = anyio.Event()
        self._error: Exception | None = None
        self._shutting_down = False
        self._error_log_path = error_log_path
        self._failure_message: str | None = None

    def begin_shutdown(self) -> None:
        self._shutting_down = True

    async def prepare(self, database: Database) -> None:
        try:
            await database.validate_schema()
        except Exception as error:
            if self._shutting_down:
                return
            self._error = error
            self._failure_message = await report_mcp_failure(
                error, log_path=self._error_log_path, stage="database_preparation"
            )
            if isinstance(error, RuntimeError) and str(error).startswith(
                "Unsupported database schema metadata:"
            ):
                self._failure_message = (
                    "The execution worker must upgrade this database schema. "
                    f"Start `carl work --database {database.path}`, then restart Carl MCP."
                )
        finally:
            self._ready.set()

    async def wait(self) -> None:
        await self._ready.wait()
        if self._error is not None:
            raise ToolError(
                self._failure_message or "Carl MCP database preparation failed"
            ) from self._error


@asynccontextmanager
async def managed_mcp_runtime(
    database_path: Path,
    repository_root: Path,
    *,
    error_log_path: Path | None = None,
) -> AsyncGenerator[McpRuntime]:
    """Own the review application without implicitly running queue workers."""

    code_provenance = await collect_code_provenance_async(repository_root)
    source_sha256 = await source_tree_sha256_async(repository_root)
    readiness = _DatabaseReadiness(error_log_path)
    async with (
        Database.managed(database_path, prepare_schema=False) as database,
        anyio.create_task_group() as task_group,
    ):
        task_group.start_soon(readiness.prepare, database)
        application = ReviewApplication(
            database=database,
            repository_root=repository_root,
            claude=ClaudeCli(),
            server_code_provenance=code_provenance,
            server_source_tree_sha256=source_sha256,
            travel_service=ConfiguredTravelService(directories=user_directories()),
        )
        try:
            yield McpRuntime(
                application=application,
                server=build_server(
                    application, before_tool_call=readiness.wait, error_log_path=error_log_path
                ),
            )
        finally:
            readiness.begin_shutdown()
            task_group.cancel_scope.cancel()


async def serve_stdio(
    database_path: Path, repository_root: Path, *, error_log_path: Path | None = None
) -> None:
    """Serve Carl over stdio while preserving Trio-compatible async ownership."""

    try:
        async with managed_mcp_runtime(
            database_path, repository_root, error_log_path=error_log_path
        ) as runtime:
            await runtime.server.run_stdio_async()
    except Exception as error:
        await report_mcp_failure(error, log_path=error_log_path, stage="server")
        raise
