#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GitHubRepo {
    pub repo_key: String,
    pub owner: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestRecord {
    pub number: i64,
    pub state: String,
    pub draft: bool,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub closed_at: Option<String>,
    pub merged_at: Option<String>,
    pub base_ref: Option<String>,
    pub head_ref: Option<String>,
    pub html_url: Option<String>,
    /// The commit the PR put on its base branch: merge, squash or last rebased commit.
    pub merge_commit_sha: Option<String>,
}

/// A published GitHub release, keyed by the tag it points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseRecord {
    pub tag: String,
    pub name: Option<String>,
    pub published_at: Option<String>,
    pub html_url: Option<String>,
    pub prerelease: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueRecord {
    pub number: i64,
    pub state: String,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub closed_at: Option<String>,
    pub is_pull_request: bool,
    pub label_names: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueTimelineEvent {
    pub event: String,
    pub created_at: Option<String>,
    pub source_pr_number: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestFileRecord {
    pub filename: String,
    pub previous_filename: Option<String>,
    pub status: String,
    pub patch: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitLookupStatus {
    Resolved,
    NoPr,
    Failed,
    RateLimited,
}

impl CommitLookupStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            CommitLookupStatus::Resolved => "resolved",
            CommitLookupStatus::NoPr => "no_pr",
            CommitLookupStatus::Failed => "failed",
            CommitLookupStatus::RateLimited => "rate_limited",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CommitLookupResult {
    pub repo: GitHubRepo,
    pub commit_sha: String,
    pub status: CommitLookupStatus,
    pub owning_pr_number: Option<i64>,
    pub pull_requests: Vec<PullRequestRecord>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct PullRequestRefreshResult {
    pub repo: GitHubRepo,
    pub pull_request: PullRequestRecord,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GitHubSyncWorkPlan {
    pub commit_lookup_units: usize,
    pub pull_request_refresh_units: usize,
    pub issue_scan_units: usize,
}

impl GitHubSyncWorkPlan {
    pub fn total_units(&self) -> usize {
        self.commit_lookup_units + self.pull_request_refresh_units + self.issue_scan_units
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct GitHubSyncSummary {
    pub repos_considered: usize,
    pub commit_lookups_enqueued: usize,
    pub commit_lookups_completed: usize,
    pub pull_requests_upserted: usize,
    pub pull_request_commits_upserted: usize,
    pub resolved_commits: usize,
    pub no_pr_commits: usize,
    pub failed_commits: usize,
    pub rate_limited_commits: usize,
    pub open_pull_requests_refreshed: usize,
    pub issue_scans_enqueued: usize,
    pub issue_scans_completed: usize,
    pub issue_scans_refreshed: usize,
    pub issues_upserted: usize,
    pub issue_fix_pull_requests_upserted: usize,
    pub pull_request_removed_hashes_upserted: usize,
    pub releases_upserted: usize,
}
