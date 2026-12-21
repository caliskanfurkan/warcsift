# InternetScanner

**Find mentions across the archived web. Spin up a temporary AWS worker cluster, sift Common Crawl's HTML, take the evidence home, and tear the cluster down.**

InternetScanner is a single-file Python CLI for searching a literal domain, URL fragment, identifier, or arbitrary text in archived HTTP response bodies. It combines the Common Crawl columnar URL index, Amazon Athena, S3 byte-range reads, and ephemeral EC2 Spot workers. Results are written to an offline HTML report, CSV, and JSON Lines files.

The tool is designed for **scoped threat hunting, OSINT, incident response, web research, and historical reference discovery**. It does not contact the websites in the search results.

> **Start small.** The code has a conservative $5 cloud-run budget setting, not a guaranteed AWS bill ceiling. It requires an explicit source TLD and search term for live hunts. A complete global crawl cannot reasonably be scanned under this budget with a small cluster.

## Contents

- [Use cases and scope](#use-cases-and-scope)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [AWS configuration](#aws-configuration)
- [Service quotas and AWS Support](#service-quotas-and-aws-support)
- [Running a search](#running-a-search)
- [Reading results](#reading-results)
- [Configuration reference](#configuration-reference)
- [Cost, speed and coverage](#cost-speed-and-coverage)
- [Cleanup and recovery](#cleanup-and-recovery)
- [Troubleshooting](#troubleshooting)
- [Security and privacy](#security-and-privacy)
- [Limitations and development](#limitations-and-development)
- [References](#references)

## Use cases and scope

Imagine a researcher has identified a suspicious infrastructure hostname, represented here by the reserved example `example.invalid`. They want to determine which historical websites referenced it in a script URL, iframe, hyperlink, inline configuration, or inline JavaScript.

WarcSift searches the archived HTML bodies of candidate pages and records evidence about each matching archived response.

| Example task | Search term |
|---|---|
| Find pages that mention a domain | `example.invalid` |
| Hunt for an external script path | `/assets/loader.js` |
| Find a specific URL inside HTML | `https://example.invalid/resource` |
| Find references to a named JavaScript object | `window.exampleConfig` |
| Look for a historical campaign identifier | `demo-campaign-001` |

All examples use reserved or synthetic data. Replace the term with a **non-sensitive** indicator or literal string of your own.

### Search string versus source TLD

These are deliberately separate concepts:

- `--term example.invalid` is the string to find **inside** the archived response.
- `--tld tr` restricts **the websites being searched** to archived pages whose indexed hostname TLD is `.tr`. It does not restrict the extension of the searched string.
- `--crawl CC-MAIN-2026-51` selects a Common Crawl snapshot, not a date during which live sites are queried.

For example, select `--tld de` to search archived German-domain pages for the exact same indicator, or `--tld uk` for UK-domain pages. The tool is not limited to a particular country or indicator. A source TLD is required because source-side filtering dramatically reduces the candidate population and cost.

The match is a literal byte-substring match in the archived, decoded HTTP response body. It is ASCII case-insensitive by default; use `--case-sensitive` for exact byte case. It is not a regex, DOM search, URL parser, domain ownership test, or Unicode-aware case-folding engine. For example, a search for `example.invalid` can match that substring within a longer string. Each matching archive record is reported once, with the first match offset.

## How it works

```mermaid
flowchart TD
    A["Local controller<br/>Literal term + source TLD + crawl"] --> B["Athena<br/>Query Common Crawl Parquet URL index"]
    B --> C["Candidate count and WARC record locations"]
    C --> D["Private temporary S3 bucket<br/>Gzip JSON manifests split into shards"]
    D --> E1["EC2 Spot worker 1"]
    D --> E2["EC2 Spot worker 2"]
    D --> E3["EC2 Spot worker N"]
    F["Public Common Crawl WARC files<br/>S3 in us-east-1"] --> E1
    F --> E2
    F --> E3
    E1 --> G["Compressed progress and evidence checkpoints"]
    E2 --> G
    E3 --> G
    G --> H["Local HTML, CSV, JSONL and summary"]
    H --> I["Terminate workers and delete temporary AWS resources"]
```

1. The controller uses AWS credentials from the normal Boto3 credential chain. It checks the available EC2 Standard Spot vCPU quota and an eligible network.
2. Athena registers a temporary Glue database/table over the Common Crawl Parquet index, selects the requested snapshot and source TLD, and filters to status-200 HTML/XHTML responses with valid WARC locations. It counts candidates and compressed bytes in cloud mode.
3. Athena `UNLOAD` writes candidate metadata directly to a private, temporary S3 prefix. Records are assigned to shards by a hash of their WARC filename; candidate lists are not downloaded in full to the laptop.
4. A small fleet of Arm-based `c7g.2xlarge` Spot instances reads the manifests. Workers sort batches by WARC file and offset, merge nearby byte ranges where appropriate, fetch them from Common Crawl, parse WARC responses using `warcio`, and search the content for the literal string.
5. Workers periodically upload gzip-compressed progress counters and match/error records. The controller harvests them into local JSONL files and reports coverage.
6. On completion, interruption, timeout, or failure, the controller attempts termination and verifies it before removing associated resources. Reports remain on the local machine.

**Athena searches the index, not the HTML body.** The body search is performed by the workers. This distinction matters for performance, pricing, and coverage.

## Quick start

### 1. Install dependencies

Prerequisites:

- Python 3.10+ (Python 3.12 recommended).
- AWS CLI v2 installed separately ([installation guide](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html)).
- An AWS account where the operator is authorised to create and remove the resources described below.
- Network access to AWS and, for cloud worker bootstrap, Python package repositories.

From the extracted repository:

```bash
cd warcsift
python3 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python warcsift.py --version
python warcsift.py --self-test
```

On Windows PowerShell, activate the environment with `.\.venv\Scripts\Activate.ps1`. On macOS, using a virtual environment avoids the externally-managed-environment error from Homebrew Python. Do not bypass the system Python protection.

The two runtime dependencies are [Boto3](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html), the AWS SDK for Python, and [warcio](https://github.com/webrecorder/warcio), used to parse WARC records. Botocore is installed transitively. No external threat-intelligence API, access token, or paid search service is required. The controller and worker code are distributed in one Python file.

### 2. Authenticate

If you already have a working, authorised AWS CLI profile, use it. Otherwise use the IAM Identity Center workflow described below. In the examples, `warcsift-lab` is an illustrative profile name.

```bash
aws sso login --profile warcsift-lab
aws sts get-caller-identity --profile warcsift-lab
```

The second command displays your actual account identity locally — do not commit or publish its output.

### 3. Inspect the generated SQL (no AWS calls)

```bash
python warcsift.py --dry-run --cloud \
  --tld tr --term example.invalid
```

### 4. Start with a small local test

```bash
python warcsift.py --profile warcsift-lab \
  --tld tr --term example.invalid \
  --max-pages 1000 --workers 24 \
  --output-dir runs/local-smoke
```

This uses Athena and S3 but does **not** create EC2 machines. It may incur AWS charges even though it is a small test. Use a new output directory for every run.

### 5. Launch a small cloud test

```bash
python warcsift.py --profile warcsift-lab \
  --cloud --cloud-instances 4 --cloud-minutes 15 \
  --tld tr --term example.invalid --max-pages 10000 \
  --output-dir runs/cloud-smoke
```

This is a deliberately partial sample, not a complete crawl search. After validating the outputs and cleanup, use the full scoped command in [Running a search](#running-a-search).

## AWS configuration

### Region

The implementation uses **`us-east-1` (N. Virginia)** throughout because the Common Crawl dataset is hosted there. This also allows direct same-region S3 access rather than transferring WARC content across regions. The local AWS CLI default region is convenient, but the script explicitly selects `us-east-1` for its clients.

No separate data copy, persistent EC2 cluster, NAT gateway, load balancer, or allocated Elastic IP is required.

### Identity and credentials

Use a dedicated sandbox AWS account or an authorised sandbox role. Do not use root access keys. Temporary credentials are preferred.

**Recommended: IAM Identity Center + CLI v2**

```bash
aws configure sso --profile warcsift-lab
aws sso login --profile warcsift-lab
aws configure set region us-east-1 --profile warcsift-lab
aws sts get-caller-identity --profile warcsift-lab
```

During the wizard, enter your organisation's real SSO start URL and the region that hosts its Identity Center directory (which can differ from the data region), select the authorised account/role, and set the profile name. See the [official setup guide](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sso.html).

For reference, this is an illustrative, **non-functional** profile shape. Do not copy any real account identifiers, credentials, or SSO endpoints into the project:

```ini
[profile warcsift-lab]
sso_session = warcsift-session
sso_account_id = <YOUR_AWS_ACCOUNT_ID>
sso_role_name = <YOUR_AUTHORIZED_ROLE>
region = us-east-1
output = json

[sso-session warcsift-session]
sso_start_url = <YOUR_ORGANIZATION_SSO_START_URL>
sso_region = <YOUR_IDENTITY_CENTER_REGION>
sso_registration_scopes = sso:account:access
```

AWS stores the profile configuration and temporary credentials outside the repository. Pass `--profile warcsift-lab`, or omit `--profile` to use the default Boto3 credential chain. Running from an authorised AWS instance role or using an existing assume-role profile also works. Ensure the session remains valid for the entire hunt **and cleanup**.

### Controller permissions

The controller needs permissions both to create run-owned infrastructure **and to delete it**. Read-only access is insufficient. Use a dedicated operator role, with permissions limited by your organisation's policies and permission boundaries. This is a service/action checklist for an AWS administrator, not a copy-paste administrator policy or a fully validated least-privilege policy:

| Service | Required capabilities |
|---|---|
| STS | `GetCallerIdentity` |
| Service Quotas | `GetServiceQuota` for the Standard Spot quota; optional, separate permissions for requesting increases |
| EC2 + EBS | Describe VPCs, subnets, routes, instances, types, offerings, images, Spot requests/prices, volumes and security groups; create/tag the run-specific security group, launch/tag/terminate Spot instances, cancel run-owned Spot requests and delete orphaned run-owned volumes/security groups |
| Systems Manager (SSM) | `GetParameter` for the public Amazon Linux 2023 Arm64 AMI parameter |
| IAM | Create/tag/get/delete narrowly scoped temporary roles and instance profiles; attach/detach the temporary role to its instance profile; put/get/delete inline role policies; narrowly scoped `PassRole` to EC2 and EventBridge Scheduler |
| Athena | Create/get/delete the temporary workgroup in cloud mode; start/get/stop/list query executions, get/query results, access the Glue-backed data catalog |
| AWS Glue | Create/get/delete the unique database, create/get/list/delete table metadata and add/read partitions for common crawl indexes |
| S3 | Read the public Common Crawl index/WARC data; create the run bucket, check ownership, list/get objects, put output objects, set block-public-access and lifecycle, delete objects and versions, abort incomplete multipart uploads, delete the run bucket |
| EventBridge Scheduler | Create/delete the uniquely named, one-shot worker termination schedules in the default schedule group; pass only the run-specific watchdog role |

Common Crawl source resources are read-only. The temporary worker instance role can read the run's manifests and Common Crawl WARC objects and write progress checkpoints; it is not granted resource-provisioning permissions. The separate scheduler role can terminate EC2 instances bearing that run's unique tag.

Further account-specific capabilities may be required, e.g. initial AWS service-linked role creation for Spot, Lake Formation grants in a governed catalog, or KMS use for a customer-managed EBS/S3 encryption key. In organisations that mandate a permission boundary on newly created roles, the code must be adapted to attach the approved boundary. **Do not weaken organisation guardrails or grant unrestricted `iam:PassRole` to make the example work.**

### Network

In EC2, use an existing VPC and subnet in `us-east-1` with:

- an active internet-gateway route (public IPv4 egress for worker bootstrap);
- sufficient available private IP addresses for the requested number of workers;
- outbound connectivity to S3 and the required package repositories;
- an Availability Zone offering `c7g.2xlarge` Spot capacity below the configured price cap.

The controller looks for an eligible **default VPC** subnet by default. If you do not have one, supply an existing eligible subnet ID with `--subnet-id`. It refuses to create a NAT gateway or new VPC.

```bash
aws ec2 describe-vpcs --region us-east-1 --profile warcsift-lab \
  --filters Name=is-default,Values=true

aws ec2 describe-subnets --region us-east-1 --profile warcsift-lab
```

Inspect results locally in the AWS console or CLI. The script creates a temporary outbound-only security group with no inbound rules, assigns public IPv4 addresses, uses IMDSv2, and creates encrypted 16 GiB gp3 root volumes with DeleteOnTermination. Public IPs and disks can still incur hourly charges. Workers use their own temporary instance role, not copies of the controller's credentials.

## Service quotas and AWS Support

The EC2 **All Standard (A, C, D, H, I, M, R, T, Z) Spot Instance Requests** quota is a regional vCPU quota, not an instance count. Existing running Spot instances and relevant pending requests may consume it.

Each `c7g.2xlarge` has 8 vCPUs:

| Workers | Required free Standard Spot vCPUs |
|---:|---:|
| 1 | 8 |
| 2 | 16 |
| 4 | 32 |
| 8 | 64 |

Check the applied quota in the data region:

```bash
aws service-quotas get-service-quota --profile warcsift-lab \
  --service-code ec2 --quota-code L-34B43A08 \
  --region us-east-1 --query Quota.Value --output text
```

For a four-worker run, if your applied quota is below 32 vCPUs and you need all four workers, request an increase:

```bash
aws service-quotas request-service-quota-increase \
  --profile warcsift-lab --service-code ec2 \
  --quota-code L-34B43A08 --desired-value 32 \
  --region us-east-1
```

A quota request does **not** launch machines. Do not repeatedly submit the request; an open request can block duplicate requests. AWS may approve it automatically, open a Support case, partially approve, or decline it. Larger changes may take days. Track it under [Service Quotas](https://console.aws.amazon.com/servicequotas/home) in the `us-east-1` region or [AWS Support Center](https://console.aws.amazon.com/support/home).

```bash
aws service-quotas list-requested-service-quota-change-history-by-quota \
  --profile warcsift-lab --service-code ec2 \
  --quota-code L-34B43A08 --region us-east-1 \
  --query 'RequestedQuotas[].{Status:Status,Desired:DesiredValue,Case:CaseId}'
```

Wait for the applied quota value to change before expecting more workers. If you wish to withdraw a pending increase, contact AWS Support through the existing case; do not submit a second request.

WarcSift preflights the quota and automatically reduces the requested count when needed, then repartitions candidates accordingly. If less than 8 vCPUs are free, it refuses to launch. `--require-cloud-instances` makes the requested count mandatory instead. Quota is not a capacity guarantee; Spot pricing, capacity changes, pending requests or concurrent jobs can still make a launch fail. This release supports up to eight workers; increasing the quota alone does not increase the script's maximum.

## Running a search

### Step A — select a crawl

Use [Common Crawl's index list](https://index.commoncrawl.org/collinfo.json) or [crawl archive releases](https://www.commoncrawl.org/blog). This version defaults to `CC-MAIN-2026-51`, the December 2026 snapshot. Set `--crawl` to a published, available snapshot. You may repeat `--crawl` to include additional snapshots; this increases workload and duplicates are possible.

### Step B — estimate workload

```bash
python warcsift.py --profile warcsift-lab \
  --tld tr --crawl CC-MAIN-2026-51 \
  --plan-only --output-dir runs/plan-tr
```

This counts eligible index rows and sums their compressed WARC lengths; it does **not** search their contents or launch EC2. Do not confuse candidate counts with matches. It creates and attempts to clean temporary Athena/Glue/S3 assets.

**Planning can incur Athena charges.** Standalone plan-only and local-mode queries use the supplied/default Athena workgroup rather than the cloud-specific workgroup cutoff. For strict planning cost control, ask your AWS administrator to configure a dedicated workgroup with a per-query data-scan limit and a compatible caller-specified output location, then supply `--workgroup NAME`. Avoid using an enforced shared output location; the controller refuses to write to it. The cloud budget parameter is not an invoice cap for local or plan-only mode.

### Step C — full scoped cloud hunt

```bash
python warcsift.py --profile warcsift-lab \
  --cloud --cloud-instances 4 \
  --tld tr \
  --crawl CC-MAIN-2026-51 \
  --term example.invalid \
  --budget-usd 5 \
  --output-dir runs/full-tr
```

With `--cloud` and no `--max-pages`, **all eligible records within the selected TLD and crawl are targeted**, rather than a sample. The run is still bounded by budget, errors and Spot availability. The default budget-derived deadline is not a fixed 60-minute cutoff.

Search another source TLD with a different literal:

```bash
python warcsift.py --profile warcsift-lab \
  --cloud --cloud-instances 2 \
  --tld de --term '/assets/loader.js' \
  --max-pages 20000 --output-dir runs/de-sample
```

Search exact case in local mode:

```bash
python warcsift.py --profile warcsift-lab \
  --tld uk --term 'window.exampleConfig' --case-sensitive \
  --max-pages 5000 --max-archive-gib 1 \
  --output-dir runs/uk-case-sensitive
```

Each example is a distinct operation with its own possible charges. Avoid overlapping runs when the total budget or quota is limited.

## Reading results

During cloud mode, the controller prints progress approximately every 20 seconds. Output below is **fictional** and illustrates formatting, not a real search or benchmark:

```
INFO Cloud: 50000/100000 pages completed (50.00% successful coverage),
     3 matches, 0 errors, workers 0/4, conservative cost envelope $1.090
```

- **Pages completed** includes attempted records; record errors are shown separately.
- **Successful coverage** is based on successfully scanned records divided by the independent count of eligible records. A sample deliberately does not cover the full scope.
- **workers 0/4** means zero of four worker shards have reported successful completion; it does not mean no machines are running.
- **Matches** are matching WARC response records, not unique domains or total occurrences.
- **Conservative cost envelope** is an estimate in US dollars; `$1.090` means approximately 1 dollar 9 cents, not 1,090 dollars.

All ordinary result files are stored locally. Cloud mode also preserves the recovery journal:

```text
runs/full-tr/
├── report.html              # Offline, human-readable summary and evidence table
├── summary.txt              # Plain-text run and cleanup summary
├── summary.json             # Machine-readable metrics, costs and cleanup results
├── matches.csv              # Complete locally recorded match table
├── matches.jsonl            # One JSON object per recorded matching archived response
├── errors.csv               # Locally recorded processing errors
├── errors.jsonl
└── aws-cleanup-state.json   # Cloud-only recovery journal; keep it until cleanup is verified
```

Plan-only mode additionally writes `plan.json`. HTML previews show at most 5,000 rows per section; CSV/JSONL retain the locally recorded entries. Open the report on macOS:

```bash
open runs/full-tr/report.html
```

On Linux use `xdg-open runs/full-tr/report.html`, or open the file directly in your preferred browser. The report does not load archived HTML or remote assets; untrusted URLs are inert text. CSV cells are protected against common formula-injection prefixes.

### Inspect partial results while running

In a separate terminal, with optional `jq`:

```bash
jq -r '.url' runs/full-tr/matches.jsonl | sort -u
jq -r '.domain' runs/full-tr/matches.jsonl | sort -u
```

Without `jq`, use Python:

```bash
python -c 'import json, pathlib; p=pathlib.Path("runs/full-tr/matches.jsonl"); print("\n".join(sorted({json.loads(line)["url"] for line in p.open() if line.strip()})))'
```

A record contains fields such as `domain`, `host`, `url`, `fetch_time`, `crawl`, `term`, `html_byte_offset`, `warc_filename`, `warc_record_offset`, `warc_record_length`, content digest, and archive response date. The HTML byte offset is within the decoded body, not a compressed-file offset or visual DOM position.

### Interpret the final status

A complete cloud hunt should show:

```
Run status: completed
Full candidate count verified: True
Successful coverage (%): 100.0
Complete within selected index scope: True
AWS cleanup: ok
```

A partial, interrupted or failed hunt can still have useful matches, but a zero-match partial result is **not proof of absence**. A successful cleanup is separate from successful search coverage. Runtime evidence can include repeat captures of the same URL or different URLs on one registered domain; deduplicate for your use case.

## Configuration reference

| Option | Purpose / default |
|---|---|
| `--term TEXT` | Required for actual content searches; a literal string, not a regex |
| `--tld TLD` | Required source TLD, one per run, without leading dot (e.g. `tr`, `de`, `uk`, `com`) |
| `--crawl ID` | Repeatable snapshot selector; default `CC-MAIN-2026-51` |
| `--profile NAME` | Optional Boto3 credential profile |
| `--dry-run` | Print SQL/configuration, **no AWS calls** |
| `--self-test` | Run offline tests; synthetic WARC test needs warcio |
| `--plan-only` | Count eligible records/compressed bytes; AWS queries only |
| `--cloud` | Ephemeral EC2 Spot mode; targets all scoped records unless capped |
| `--cloud-instances N` | Requested maximum workers, 1–8; default 4, auto-fit to quota |
| `--require-cloud-instances` | Refuse downscaling when requested quota is unavailable |
| `--cloud-threads N` | Concurrent requests per worker; default 128, max 256 |
| `--cloud-minutes N` | Optional shorter safety deadline; otherwise calculated from budget |
| `--budget-usd N` | Cloud operational budget estimate; default and max $5 |
| `--max-pages N` | Limit candidate records. Local default 1,000; cloud default all within scope |
| `--all-pages` | Disable the SQL record cap (cannot combine with `--max-pages`) |
| `--workers N` | Local request threads; default 24, max 128 |
| `--max-archive-gib N` | Local scheduled-byte cap; 2 GiB by default; 0 removes it. Cloud mode is deadline/budget-bounded instead |
| `--case-sensitive` | Use exact byte case |
| `--query-timeout N` | Maximum seconds to wait per Athena query; default 1,800 |
| `--output-dir PATH` | New or empty local directory |
| `--subnet-id ID` | Existing eligible public subnet in `us-east-1` |
| `--cleanup-state FILE` | Cloud cleanup-only command for a surviving journal; optional `--profile` |
| `--version` | Show release version |

Advanced local-mode switches (`--results-s3`, `--create-results-bucket`, `--database`, `--table`, `--workgroup`, `--skip-setup`, `--keep-aws`, `--upload-results`) are documented by `--help`. The last two are intentionally disallowed in cloud mode, where automatic cleanup is mandatory. Avoid explicit shared assets unless you understand ownership and retention behavior.

Run `python warcsift.py --help` for the complete current option list.

## Cost, speed and coverage

### What AWS charges for

| Component | Considerations |
|---|---|
| EC2 Spot | Actual Spot price while workers run; cap in code: $0.16/hour per instance. Capacity/price can change |
| EBS | Encrypted 16 GiB gp3 root per worker; storage charged until release |
| Public IPv4 | Assigned public address per worker; normally $0.005/hour |
| Athena | Data scanned by queries; on-demand pricing estimates use $5/TB, subject to pricing, rounding and minimums |
| Temporary S3 | Manifest storage, output storage, requests, transfers, multipart activity |
| Glue, Scheduler and others | Catalog and scheduling usage, applicable fees and taxes |
| Network | Common Crawl and workers are in the same region; direct S3↔EC2 same-region transfer avoids inter-region transfer fees. Other traffic and routed services can cost money |

The cloud cost envelope uses the maximum Spot price rather than the live discounted rate. It includes an estimated IPv4 and gp3 charge, a fixed $0.85 reserve for non-instance costs and uncertainty, and a 20% VAT allowance (conservative assumption; taxes depend on your account). It is **not an estimate of actual invoice charges already incurred**.

The current model for `N` workers and `t` minutes is:

```text
1.20 × [ N × (0.16 + 0.005 + (16 × 0.08 / 720)) × t / 60 + 0.85 ]
```

Illustrative examples for four workers at the price ceiling:

| Worker runtime | Conservative envelope |
|---:|---:|
| 15 minutes | ~$1.22 |
| 60 minutes | ~$1.82 |
| 120 minutes | ~$2.62 |
| 218 minutes | ~$3.93 |

The script computes a safety window at 80% of the requested operational budget, subtracting five minutes for graceful teardown. For four workers and a $5 budget, that is approximately 218 minutes. A shorter run stops early when all worker shards finish. If a user-specified runtime exceeds the safe window, it is rejected. A 10 GiB **per-query** Athena workgroup limit is also enforced in cloud mode. The reserve is a model, not a separate prepaid amount or guaranteed cap.

**No hard AWS invoice ceiling is possible here.** Delayed billing, interrupted connections, unusual manifest size, query cancellation, pricing changes, extra fees, account settings, credential failures, or residual resources may cause different charges. An AWS budget alert is useful but is not a synchronous circuit breaker. Check [AWS Billing and Cost Management](https://console.aws.amazon.com/billing/) and actual resource state after every run. Charges from previous or concurrent runs are not included.

### Why the TLD filter matters

The December 2026 Common Crawl release reports approximately 2.36 billion captured pages and 97 TiB of compressed WARC files for the full snapshot. A country-code TLD subset can be orders of magnitude smaller. In the development benchmark, a scoped TLD crawl had about 8.5 million eligible records. Four workers were observed near 1,300 records/second in the early stage, implying about 1.8 hours of scanning if that rate remained constant. This is an illustrative projection, not an end-to-end performance guarantee.

A full global metadata query may exceed the 10 GiB Athena guard before any worker starts. A global content scan would also be far larger than that scoped benchmark; raising a SQL limit does not solve the WARC scanning cost. This release therefore requires a **single, explicit source TLD**. It does not implement an unbounded all-domain mode, cross-run checkpoint/resume or automatic replacement of interrupted workers.

To research several regions, run separately scoped jobs (monitor cumulative costs). For very large datasets, first plan and review the candidate count; a bounded sample helps evaluate throughput, but an SQL LIMIT alone does not guarantee a small Athena source scan. For a genuine full-world archive pipeline, design a larger-scale WARC stream/shard processor with resumable tasks, a separate budget and manifest-storage planning. WAT metadata can be useful when link extraction alone meets the use case, but it is not equivalent to searching every byte of raw HTML.

## Cleanup and recovery

Cloud mode creates unique names/prefixes and tags resources with a run identifier (EC2 tag key: `cc-hunt-run`). It attempts to:

1. Stop active Athena work and terminate the run's Spot instances/requests; verify termination.
2. Collect final available worker checkpoints.
3. Remove termination schedules, worker/watchdog IAM policies and roles, instance profiles, workgroup, security group and any run-tagged orphan EBS volumes.
4. Remove the temporary Glue database/table, abort incomplete S3 multipart uploads, delete the run's S3 objects and private bucket.
5. Preserve the local report/results and cleanup journal.

The exact removal order prioritises terminating instances; if termination cannot be verified, some cloud resources are retained for recovery. Additional protection includes instance-initiated termination, a shutdown timer in each worker, an independent one-shot EventBridge Scheduler termination schedule for each successfully launched worker, and a one-day S3 lifecycle/abort policy. These are best-effort safeguards, not guaranteed garbage collectors for every AWS resource. IAM roles, workgroups and buckets may need explicit recovery after a hard crash.

### If you want to stop a hunt

Press **Ctrl+C once**. Allow the process to finish cleanup; further SIGINT/SIGTERM signals during guarded cleanup are ignored. Avoid forcibly killing the Python process, closing the terminal, or deleting the result directory before cleanup succeeds.

### If cleanup is incomplete or the controller crashes

Keep the original run directory and authenticate again using the same AWS account. Execute this cleanup-only command, which does not start a new hunt:

```bash
python warcsift.py --profile warcsift-lab \
  --cleanup-state runs/full-tr/aws-cleanup-state.json
```

This reads the run journal, checks its scope and account, discovers run-tagged instances and attempts cleanup of only the resources belonging to that run. It writes `recovery-cleanup.json`. Watch for `"status": "ok"` and an empty `"errors": []` list. Recovery is for teardown, not resuming the scan; it does not reconstruct evidence that was not harvested before cleanup.

You can independently inspect the specific run's EC2 instances in the console (region `us-east-1`) or CLI. The following uses the exact run ID from the local journal, **not a real hard-coded identifier**:

```bash
RUN_ID=$(python -c 'import json; print(json.load(open("runs/full-tr/aws-cleanup-state.json"))["run_id"])')
aws ec2 describe-instances --profile warcsift-lab --region us-east-1 \
  --filters "Name=tag:cc-hunt-run,Values=$RUN_ID" \
  --query 'Reservations[].Instances[].[InstanceId,State.Name]' --output table
```

No running instances is a good sign, but also check the journal and relevant S3/Glue/Athena/IAM/Scheduler resources. AWS records of terminated instances and query executions can remain without active compute. Do not delete unrelated account resources. AWS may bill usage that occurred before deletion.

## Troubleshooting

| Symptom | Explanation / action |
|---|---|
| `pip: command not found` or externally-managed-environment | Use `python3 -m venv .venv`, activate it, and run `python -m pip install -r requirements.txt` |
| `Unable to locate credentials`, expired session, or wrong account | Reauthenticate the authorised profile with `aws sso login`; verify with STS; use the same account for recovery |
| `AccessDenied` | Check operator permissions, resource policies, permission boundaries, service-linked roles, Lake Formation/KMS requirements; do not switch to root |
| `MaxSpotInstanceCountExceeded` | Check regional Standard Spot vCPU quota and existing/pending Spot usage. Four of these workers require 32 free vCPUs |
| Quota request `PENDING` or duplicate request exception | Wait for existing AWS Support/quota request; request only one increase per quota at a time |
| `No eligible public subnet` | Use an existing eligible subnet with active IGW route and enough addresses; pass `--subnet-id`. Check Spot offerings/prices |
| `Bytes scanned limit was exceeded` | The cloud workgroup cancelled an Athena query after exceeding its 10 GiB limit. Use a narrower source TLD/crawl, or plan carefully in a controlled workgroup. Do not assume skipped/failed queries are free. Do not remove the guard without revisiting the budget |
| `Output directory must be empty` | Use a fresh `--output-dir runs/another-run`. Do not run `rm -rf` on a previous run folder before verifying cleanup; it contains results and recovery state |
| Worker progress stays at 0 initially | Startup includes ARM instance provisioning, Amazon Linux bootstrap and package installation; wait for progress checkpoints. If workers end or bootstrap fails, inspect status/cleanup |
| Workers stop early or `Complete within selected index scope: False` | Safety deadline, Spot interruption, record errors, failed manifests or sample limit. Preserve partial results; reruns are not resume operations |
| `AWS cleanup: incomplete` | Reauthenticate and run `--cleanup-state` against the original journal; inspect any listed errors |
| Local report has zero matches | Check successful coverage, exact term, case, source TLD, selected crawl and archived HTML scope. Zero is not proof of absence |
| `workers 0/4` | No shards have reported successful completion yet, not necessarily a failure |
| Cost appears around $1 at the first progress line | The model includes non-instance reserve and a tax allowance from the outset, not actual accrued billing |

If an Athena query is cancelled, this release records available terminal scan statistics and cancellation status in `summary.json`; the reported approximate scan cost includes known scanned bytes from cancelled queries. If statistics are unavailable or a query was interrupted before terminal status was captured, the estimate can undercount. AWS billing is authoritative.

For a specific query, if retained in history, inspect actual reported scan statistics with your own query execution ID:

```bash
aws athena get-query-execution --profile warcsift-lab --region us-east-1 \
  --query-execution-id '<YOUR_QUERY_EXECUTION_ID>' \
  --query 'QueryExecution.{State:Status.State,Bytes:Statistics.DataScannedInBytes}'
```

## Security and privacy

- There are **no embedded real AWS account IDs, personal identities, API keys, tokens, passwords, or hunt indicators** in this repository. Numerical account IDs used in unit tests are synthetic placeholders; examples refer to reserved example domains.
- Never commit `~/.aws/`, environment files, access credentials, key files, runtime logs, AWS identifiers associated with your account, real evidence, or recovery journals. The included `.gitignore` provides a baseline; inspect `git status` and the staged diff.
- Never use root user credentials. Prefer an authorised temporary identity with a confined role.
- Do not search for or pass secrets, passwords or private personal data as search terms. Terms can appear in command history, worker user data, temporary progress objects and local reports. Use only authorised non-sensitive indicators. Worker code does not embed controller credentials.
- Treat archived content, live links and matching URLs as untrusted. Reports escape HTML and keep URLs inert, and code does not execute archived scripts or fetch matched websites. Do not open suspicious destinations simply to validate a hit.
- Practice responsible research and respect applicable law, policies, privacy obligations and Common Crawl's usage guidance. Archived content may be outdated, truncated or removed. Review data before sharing.

## Limitations and development

WarcSift is an experimental research CLI, not a hosted full-text search index.

- Coverage concerns only index rows selected by the TLD, crawl snapshot(s), status-200 filter, HTML/XHTML MIME filter and valid WARC locations. It is not a claim about every page ever published, all content formats, other status codes or all Common Crawl data.
- No browser rendering, JavaScript execution, runtime network traffic, linked-resource fetching or DOM reconstruction. Encoded/obfuscated strings, externally fetched scripts, excluded MIME types, uncrawled or truncated pages may be missed.
- String search is literal, not regex or semantic search. A record is a hit even if the string appears in benign content. Findings are evidence for manual triage, not a verdict.
- Fixed maximum of eight Spot workers and one selected TLD per run. No cross-run resume, adaptive global task queue, or automatic Spot replacement in this release. Checkpoint files support progress collection and cleanup, not resuming at the last byte.
- The tool preserves the cost and workload safeguards of the scoped implementation. No 100% coverage, runtime, or dollar amount can be guaranteed when AWS fails or the dataset is larger than the budget.
- The dependency file uses compatible version ranges; worker bootstrap installs Boto3 and warcio from the package index at runtime. For reproducible production use, pin and audit controller **and** worker dependencies and review a pre-baked image or trusted wheel distribution.
- IAM capability checklist is not a formally audited least-privilege policy. Validate with your own cloud security controls before deployment.

Offline validation:

```bash
python -m py_compile warcsift.py
python warcsift.py --self-test
python warcsift.py --dry-run --cloud --tld de --term example.invalid
```

The tests cover SQL/TLD selection, streaming candidate handling, mocked S3 cleanup and range operations, report escaping, quota downscaling, gzip checkpoints, budget-derived deadlines, coverage checks, Spot launch parameters and cancellation accounting. If warcio is not installed, the synthetic WARC parser test is skipped. The packaged release passed the full offline suite with Python 3.12, Boto3 1.45.5 and warcio 1.8.2, including a synthetic gzip WARC response. No live AWS resources were created during release testing. An offline test is not a substitute for a small, authorised live AWS test with your own profile.

### Repository layout

```
warcsift/
├── README.md         # This guide
├── warcsift.py       # Controller and embedded EC2 worker
├── requirements.txt # Python dependencies
└── .gitignore       # Excludes local environment and hunt artifacts
```

To publish in a repository you own:

```bash
git init
git add README.md warcsift.py requirements.txt .gitignore
git diff --cached
git commit -m "Initial WarcSift release"
git branch -M main
git remote add origin "YOUR_REPOSITORY_URL" # replace with your repository URL
git push -u origin main
```

Choose a suitable license before making the repository public; no particular license is asserted by this draft package. Review the name for conflicts before publishing to package registries or distributing under a trademark.

## References

- [Common Crawl — URL Index and Athena](https://www.commoncrawl.org/url-index)
- [Common Crawl — getting started](https://www.commoncrawl.org/get-started)
- [Common Crawl — index catalogue](https://index.commoncrawl.org/collinfo.json)
- [Common Crawl — December 2026 crawl release](https://www.commoncrawl.org/blog/december-2026-crawl-archive-now-available)
- [AWS CLI — IAM Identity Center setup](https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sso.html)
- [AWS IAM — root user best practices](https://docs.aws.amazon.com/IAM/latest/UserGuide/root-user-best-practices.html)
- [AWS EC2 — Spot Instance quotas](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/using-spot-limits.html)
- [AWS — requesting a service quota increase](https://docs.aws.amazon.com/servicequotas/latest/userguide/request-quota-increase.html)
- [AWS Athena — per-query scan limits and cancelled queries](https://docs.aws.amazon.com/athena/latest/ug/workgroups-setting-control-limits-cloudwatch.html)
- [AWS Athena pricing](https://aws.amazon.com/athena/pricing/)
- [AWS Spot pricing](https://aws.amazon.com/ec2/spot/pricing/)
- [AWS VPC pricing](https://aws.amazon.com/vpc/pricing/)
- [AWS EBS pricing](https://aws.amazon.com/ebs/pricing/)
- [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/)
- [S3 performance guidelines — range requests and concurrency](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html)

*WarcSift is an independent research utility and is not affiliated with Common Crawl or AWS.*
