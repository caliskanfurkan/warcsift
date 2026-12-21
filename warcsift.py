#!/usr/bin/env python3
"""WarcSift: literal archived HTML search using Common Crawl and ephemeral AWS workers.

Install: python -m pip install boto3 warcio
AWS credentials: AWS CLI/SSO profile, environment or EC2 IAM role.
Select a source TLD and a literal search term. Local mode defaults to 1,000 records
and at most 2 GiB of planned compressed WARC ranges.
Use --plan-only to estimate a whole crawl, --dry-run for SQL without AWS.
Default: delete only this run's AWS resources; preserve local CSV/HTML/JSONL.
Use --cloud for 4 Spot instances by default; local mode creates no EC2 instances.
Cloud scans all selected candidates by default with a budget-derived deadline.
--cloud uses automatic cleanup and a conservative operational budget (not a guaranteed AWS invoice ceiling).
"""
from __future__ import annotations

import argparse
import csv
import io
import gzip
import html
import signal
import json
import logging
import re
import sys
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

REGION = 'us-east-1'
CC_BUCKET = 'commoncrawl'
INDEX = 's3://commoncrawl/cc-index/table/cc-main/warc/'
DEFAULT_CRAWL = 'CC-MAIN-2026-51'
GIB = 1024 ** 3
VERSION = '0.1.0'
LOG = logging.getLogger('warcsift')


def s3_uri(value):
    u = urlsplit(value)
    if u.scheme != 's3' or not u.netloc or u.query or u.fragment:
        raise ValueError('Expected s3://bucket/prefix URI')
    if u.netloc == CC_BUCKET:
        raise ValueError('Use your own S3 bucket for results, not commoncrawl')
    return u.netloc, u.path.lstrip('/')


def build_sql(a):
    db, table = a.database, a.table
    name = f'{db}.{table}'
    setup = [
        ('Register Common Crawl table', f'''CREATE EXTERNAL TABLE IF NOT EXISTS {name} (
            url STRING,
            url_host_name STRING,
            url_host_tld STRING,
            url_host_registered_domain STRING,
            fetch_time TIMESTAMP,
            fetch_status SMALLINT,
            content_digest STRING,
            content_mime_type STRING,
            content_mime_detected STRING,
            warc_filename STRING,
            warc_record_offset INT,
            warc_record_length INT
        ) PARTITIONED BY (crawl STRING, subset STRING)
          STORED AS PARQUET
          LOCATION '{INDEX}'
          TBLPROPERTIES ('parquet.column.index.access'='false')'''),
    ]
    parts = '\n'.join(
        f"PARTITION (crawl='{c}', subset='warc') LOCATION '{INDEX}crawl={c}/subset=warc/'"
        for c in a.crawl
    )
    setup.append(('Register selected partitions', f'ALTER TABLE {name} ADD IF NOT EXISTS\n{parts}'))
    crawls = ', '.join(f"'{c}'" for c in a.crawl)
    where = f'''FROM {name}
WHERE crawl IN ({crawls})
  AND subset = 'warc'
  AND url_host_tld = '{a.tld}'
  AND fetch_status = 200
  AND (content_mime_detected IN ('text/html', 'application/xhtml+xml')
       OR content_mime_type IN ('text/html', 'application/xhtml+xml'))
  AND warc_filename IS NOT NULL
  AND warc_record_offset >= 0
  AND warc_record_length > 0'''
    plan = f'''SELECT COUNT(*) AS candidate_pages,
    COALESCE(SUM(CAST(warc_record_length AS BIGINT)), 0) AS compressed_bytes
{where}'''
    candidates = f'''SELECT url, url_host_name AS host,
    url_host_registered_domain AS domain, fetch_time, crawl,
    content_digest, warc_filename, warc_record_offset, warc_record_length
{where}'''
    if not a.all_pages:
        candidates += f'\nLIMIT {a.max_pages}'
    return setup, plan, candidates


def args_from(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--version', action='version', version=f'WarcSift {VERSION}')
    p.add_argument('--term', help='Literal string to search inside archived HTML (required for live searches)')
    p.add_argument('--tld', help='Source web-page top-level domain, e.g. tr or de (required for live runs)')
    p.add_argument('--crawl', action='append', help=f'Crawl ID (repeatable; default {DEFAULT_CRAWL})')
    p.add_argument('--profile', help='Optional AWS credentials/SSO profile')
    p.add_argument('--results-s3', help='Existing private S3 bucket/prefix for Athena results')
    p.add_argument('--create-results-bucket', action='store_true', help='Create a missing explicit results bucket; a unique temporary bucket is automatic if no --results-s3 is supplied')
    p.add_argument('--database', default='cc_aws_hunt', help='Prefix for temporary Glue database; exact name with --skip-setup')
    p.add_argument('--table', default='cc_url_index')
    p.add_argument('--workgroup', default='primary', help='Athena SQL workgroup; optional preconfigured scan limit')
    p.add_argument('--skip-setup', action='store_true', help='Use an already configured table and partitions')
    p.add_argument('--plan-only', action='store_true', help='Run COUNT/SUM over selected crawl(s); do not fetch WARCs (Athena charges still possible)')
    p.add_argument('--dry-run', action='store_true', help='Print SQL only; no AWS requests or charges')
    mode = p.add_mutually_exclusive_group()
    mode.add_argument('--max-pages', type=int, default=None, help='Cap candidate records (default 1000)')
    mode.add_argument('--all-pages', action='store_true', help='Remove SQL LIMIT; byte budget still applies')
    p.add_argument('--max-archive-gib', type=float, default=2.0, help='Cap summed scheduled compressed range sizes; 0 removes cap (default 2 GiB, excludes retries/overhead)')
    p.add_argument('--workers', type=int, default=24, help='Concurrent S3 range requests (default 24, max 128)')
    p.add_argument('--case-sensitive', action='store_true')
    p.add_argument('--query-timeout', type=int, default=1800, help='Athena query timeout in seconds')
    p.add_argument('--output-dir', type=Path, help='New or empty directory for local JSONL/JSON outputs')
    p.add_argument('--keep-aws', action='store_true', help='Disable automatic cleanup; keep this run’s AWS resources')
    p.add_argument('--upload-results', action='store_true', help='Upload local report files to results bucket; requires --keep-aws')
    p.add_argument('--cleanup-state', type=Path, help='Cleanup-only mode for a prior aws-cleanup-state.json journal; no new AWS resources')
    p.add_argument('--cloud', action='store_true', help='Launch capped-price EC2 Spot workers; defaults to all selected records')
    p.add_argument('--cloud-instances',type=int,default=4,help='Requested maximum Spot workers (1–8); automatically fit available quota')
    p.add_argument('--require-cloud-instances',action='store_true',help='Fail before provisioning rather than reduce requested worker count')
    p.add_argument('--cloud-minutes', type=int, default=None, help='Optional cloud lifetime ceiling in minutes; default derives the safety deadline from the budget and selected Spot worker count (no fixed 60-minute cutoff)')
    p.add_argument('--cloud-threads', type=int, default=128, help='Concurrent range fetches per cloud worker (maximum 256)')
    p.add_argument('--budget-usd', type=float, default=5.0, help='Conservative operational cloud budget, maximum $5 (not an AWS invoice guarantee)')
    p.add_argument('--subnet-id', help='Existing public subnet in us-east-1; defaults to eligible default-VPC subnet')
    p.add_argument('--self-test', action='store_true', help='Offline SQL and synthetic WARC tests (warcio optional)')
    a = p.parse_args(argv)
    if a.max_pages is None:
        a.max_pages=1000
        if a.cloud:a.all_pages=True
    a.crawl = list(dict.fromkeys(a.crawl or [DEFAULT_CRAWL]))
    # Require explicit scan scope rather than silently spending money on a default hunt.
    if a.tld is None:
        if a.dry_run or a.self_test:
            a.tld='tr'  # safe offline example; never launches anything
        else:
            p.error('Specify a single source TLD, e.g. --tld tr; unbounded global scans are not supported by this budget-limited release')
    a.tld = a.tld.lower().lstrip('.')
    if a.tld == 'all' or not re.fullmatch(r'[a-z0-9-]{1,63}', a.tld):
        p.error('Specify a single source TLD, e.g. tr, de, uk or com; all-domain scans are not supported')
    if a.term is None and (a.self_test or a.dry_run or a.plan_only):
        a.term='example.invalid'  # only a placeholder for planning/offline checks
    if any(not re.fullmatch(r'CC-MAIN-\d{4}-\d{2}', c) for c in a.crawl):
        p.error('Invalid crawl ID: use CC-MAIN-YYYY-WW')
    if any(not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', x) for x in (a.database, a.table)):
        p.error('Database/table names must be lowercase SQL identifiers')
    if not a.term or not a.term.strip():
        p.error('Specify a non-empty literal search term with --term (e.g. example.invalid)')
    if a.max_pages < 1 or not 1 <= a.workers <= 128 or a.query_timeout < 1:
        p.error('Invalid positive max-pages/workers/query-timeout value')
    import math
    if not math.isfinite(a.max_archive_gib) or a.max_archive_gib < 0:
        p.error('Invalid max-archive-gib (use 0 for unlimited)')
    if a.results_s3:
        try:
            s3_uri(a.results_s3)
        except ValueError as e:
            p.error(str(e))
    if not a.results_s3:
        a.create_results_bucket = True
    if not 1 <= a.cloud_instances <= 8 or (a.cloud_minutes is not None and not 3 <= a.cloud_minutes <= 1440) or not 1 <= a.cloud_threads <= 256 or not math.isfinite(a.budget_usd) or not 0 < a.budget_usd <= 5:
        p.error('Cloud limits: 1–8 workers, optional 3–1440 min (budget cap also applies), 1–256 threads, budget >0 and <=$5')
    if a.cloud and (a.results_s3 or a.skip_setup or a.keep_aws or a.upload_results):
        p.error('Cloud mode requires temporary resources and automatic cleanup; no shared bucket/table or --keep-aws/--upload-results')
    if a.cloud and a.plan_only:
        a.cloud=False  # count only; never launch EC2
    if a.upload_results and not a.keep_aws:
        p.error('--upload-results requires --keep-aws; default cleanup retains only local results')
    return a


class StreamingReader(io.RawIOBase):
    """Adapter for botocore StreamingBody across SDK versions."""
    def __init__(self, body):
        super().__init__()
        self.body = body

    def readable(self):
        return True

    def readinto(self, buffer):
        data = self.body.read(len(buffer))
        n = len(data)
        buffer[:n] = data
        return n

    def close(self):
        if not self.closed:
            self.body.close()
        super().close()


def athena_terminal_stats(label,qid,info):
    """Retain terminal statistics, including charged bytes from cancelled queries."""
    state=info['Status']['State']
    scanned=info.get('Statistics',{}).get('DataScannedInBytes')
    known=isinstance(scanned,int) and scanned>=0
    scanned=scanned if known else 0
    # A raw scan estimate; actual Athena billing rounds each query and may apply a minimum.
    approx=round(scanned/1e12*5,8) if state in ('SUCCEEDED','CANCELLED') else 0.0
    return {'label':label,'query_id':qid,'state':state,'bytes_scanned':scanned,
            'scan_bytes_available':known,'approx_athena_usd_at_5_per_tb':approx}


class Aws:
    def __init__(self, a, run_id):
        """Initialize clients only; prepare() performs tracked mutations."""
        import boto3
        from botocore.config import Config
        from botocore.exceptions import ClientError
        self.ClientError = ClientError
        self.a = a
        self.run_id = run_id
        self.created_bucket = False
        self.created_database = False
        self.prefix_reserved = False
        self.active_queries = set()
        self.query_stats = []
        self.session = boto3.Session(profile_name=a.profile, region_name=REGION)
        config = Config(region_name=REGION, connect_timeout=10, read_timeout=60,
                        max_pool_connections=a.workers + 8,
                        retries={'mode': 'standard', 'total_max_attempts': 5})
        self.s3 = self.session.client('s3', config=config)
        self.athena = self.session.client('athena', config=config)
        self.glue = self.session.client('glue', config=config)
        self.account = self.session.client('sts', config=config).get_caller_identity()['Account']
        if a.results_s3:
            self.bucket, self.prefix = s3_uri(a.results_s3)
        else:
            self.bucket = f'cc-hunt-{self.account}-{uuid.uuid4().hex[:16]}'
            self.prefix = 'results/'
        self.run_prefix = '/'.join(filter(None, [self.prefix.strip('/'), self.run_id]))
        self.athena_output = f's3://{self.bucket}/{self.run_prefix}/athena/'

    def prepare(self):
        # Do not write to a workgroup's shared/managed output path.
        if not getattr(self.a, 'cloud', False):
            config = self.athena.get_work_group(WorkGroup=self.a.workgroup)['WorkGroup']['Configuration']
            if config.get('ManagedQueryResultsConfiguration', {}).get('Enabled'):
                raise RuntimeError('Use an Athena workgroup with S3 results, not managed query results')
            if config.get('EnforceWorkGroupConfiguration'):
                forced = config.get('ResultConfiguration', {}).get('OutputLocation', '')
                if forced.rstrip('/') != self.athena_output.rstrip('/'):
                    raise RuntimeError('Workgroup forces a shared output location. Choose a workgroup that permits client S3 output.')
        try:
            self.s3.head_bucket(Bucket=self.bucket, ExpectedBucketOwner=self.account)
        except self.ClientError as exc:
            if exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode') != 404 or not self.a.create_results_bucket:
                raise
            self.s3.create_bucket(Bucket=self.bucket)
            self.created_bucket = True
            self.s3.put_public_access_block(Bucket=self.bucket, ExpectedBucketOwner=self.account,
                PublicAccessBlockConfiguration={'BlockPublicAcls': True, 'IgnorePublicAcls': True,
                    'BlockPublicPolicy': True, 'RestrictPublicBuckets': True})
            LOG.info('Created private temporary bucket: %s', self.bucket)
        # Bucket may predate this run. Reserve an empty, unpredictable prefix only.
        self.check_prefix_empty()
        self.prefix_reserved = True
        if not self.a.skip_setup:
            # Exact CREATE (not IF NOT EXISTS) ensures we own the unique database.
            self.glue.create_database(DatabaseInput={'Name': self.a.database,
                'Description': f'Temporary Common Crawl hunt {self.run_id}'})
            self.created_database = True
        LOG.info('Athena output: %s', self.athena_output)

    def check_prefix_empty(self):
        prefix = self.run_prefix + '/'
        versioning = self.s3.get_bucket_versioning(Bucket=self.bucket, ExpectedBucketOwner=self.account).get('Status')
        if versioning in ('Enabled', 'Suspended'):
            page = self.s3.list_object_versions(Bucket=self.bucket, Prefix=prefix, MaxKeys=1, ExpectedBucketOwner=self.account)
            occupied = bool(page.get('Versions') or page.get('DeleteMarkers'))
        else:
            page = self.s3.list_objects_v2(Bucket=self.bucket, Prefix=prefix, MaxKeys=1, ExpectedBucketOwner=self.account)
            occupied = bool(page.get('Contents'))
        if occupied:
            raise RuntimeError('Generated run prefix is not empty; refusing to touch it')

    def cleanup(self):
        """Clean only positively owned resources. Return machine-readable results."""
        result = {'status': 'ok', 'actions': [], 'errors': [], 'database': self.a.database,
                  'bucket': self.bucket, 'run_prefix': self.run_prefix + '/'}
        if self.a.keep_aws:
            result['status'] = 'kept_by_request'
            return result
        def action(label, fn):
            try:
                fn()
                result['actions'].append(label)
                LOG.info('Cleanup: %s', label)
                return True
            except Exception as exc:
                msg = f'{label}: {type(exc).__name__}: {exc}'
                result['errors'].append(msg)
                LOG.error('Cleanup: %s', msg)
                return False
        # Query cancellation must reach a terminal state before deleting results/catalog.
        if self.active_queries and not action('Stopped outstanding Athena queries', self.stop_active):
            result['status'] = 'incomplete'
            return result
        if self.created_database:
            action(f'Deleted temporary Glue database {self.a.database}', self.delete_owned_database)
        if self.prefix_reserved:
            if getattr(self.a,'cloud',False):action('Aborted owned incomplete S3 multipart uploads',self.abort_run_uploads)
            action(f'Deleted only s3://{self.bucket}/{self.run_prefix}/', self.delete_run_objects)
        if self.created_bucket:
            # S3 refuses to delete a bucket containing any unrelated object/version.
            # Never enumerate/delete objects outside the reserved run prefix.
            action(f'Deleted temporary S3 bucket {self.bucket}', lambda: self.s3.delete_bucket(
                Bucket=self.bucket, ExpectedBucketOwner=self.account))
        if result['errors']:
            result['status'] = 'incomplete'
        return result

    def stop_active(self):
        deadline = time.monotonic() + 90
        for qid in list(self.active_queries):
            state = self.athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']['State']
            if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
                self.active_queries.discard(qid)
            else:
                self.athena.stop_query_execution(QueryExecutionId=qid)
        while self.active_queries:
            for qid in list(self.active_queries):
                state = self.athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']['State']
                if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
                    self.active_queries.discard(qid)
            if not self.active_queries:
                return
            if time.monotonic() >= deadline:
                raise TimeoutError(f'Queries did not terminate: {sorted(self.active_queries)}')
            time.sleep(2)

    def delete_owned_database(self):
        # Unique DB was actually created by this invocation. Avoid cascading if
        # something else unexpectedly added tables to it while the scan ran.
        tables = self.glue.get_paginator('get_tables').paginate(DatabaseName=self.a.database)
        names = {t['Name'] for page in tables for t in page.get('TableList', [])}
        if names - {self.a.table}:
            raise RuntimeError(f'Unexpected tables present; not deleting database: {sorted(names)}')
        if self.a.table in names:
            self.glue.delete_table(DatabaseName=self.a.database, Name=self.a.table)
        self.glue.delete_database(Name=self.a.database)

    def abort_run_uploads(self):
        prefix=self.run_prefix+'/'
        if not self.prefix_reserved or self.bucket==CC_BUCKET:raise RuntimeError('Unsafe multipart cleanup')
        for page in self.s3.get_paginator('list_multipart_uploads').paginate(Bucket=self.bucket,Prefix=prefix,ExpectedBucketOwner=self.account):
            for up in page.get('Uploads',[]):
                if not up['Key'].startswith(prefix):raise RuntimeError('Multipart key outside owned prefix')
                self.s3.abort_multipart_upload(Bucket=self.bucket,Key=up['Key'],UploadId=up['UploadId'],ExpectedBucketOwner=self.account)

    def delete_run_objects(self):
        if not self.prefix_reserved or not self.run_prefix or self.bucket == CC_BUCKET:
            raise RuntimeError('Cleanup scope is not owned by this run')
        prefix = self.run_prefix + '/'
        versioning = self.s3.get_bucket_versioning(Bucket=self.bucket, ExpectedBucketOwner=self.account).get('Status')
        while True:
            common = dict(Bucket=self.bucket, Prefix=prefix, MaxKeys=1000, ExpectedBucketOwner=self.account)
            if versioning in ('Enabled', 'Suspended'):
                page = self.s3.list_object_versions(**common)
                objects = [{'Key': x['Key'], 'VersionId': x['VersionId']}
                           for k in ('Versions', 'DeleteMarkers') for x in page.get(k, [])]
            else:
                page = self.s3.list_objects_v2(**common)
                objects = [{'Key': x['Key']} for x in page.get('Contents', [])]
            if not objects:
                return
            if any(not x['Key'].startswith(prefix) for x in objects):
                raise RuntimeError('S3 returned a key outside the reserved prefix')
            reply = self.s3.delete_objects(Bucket=self.bucket, ExpectedBucketOwner=self.account,
                                           Delete={'Objects': objects, 'Quiet': True})
            if reply.get('Errors'):
                raise RuntimeError(f'S3 deletion failed: {reply["Errors"]}')

    def query(self, label, sql):
        LOG.info('Athena: %s', label)
        qid = self.athena.start_query_execution(
            QueryString=sql,
            QueryExecutionContext={'Catalog': 'AwsDataCatalog'},
            ResultConfiguration={'OutputLocation': self.athena_output, 'ExpectedBucketOwner': self.account},
            WorkGroup=self.a.workgroup,
        )['QueryExecutionId']
        self.active_queries.add(qid)
        deadline = time.monotonic() + self.a.query_timeout
        try:
            while True:
                info = self.athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']
                state = info['Status']['State']
                if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
                    self.active_queries.discard(qid)
                    stats=athena_terminal_stats(label,qid,info)
                    self.query_stats.append(stats)
                    LOG.info('%s: %s %s (%s GiB scanned)',label,qid,state,
                             f"{stats['bytes_scanned']/GIB:.3f}" if stats['scan_bytes_available'] else 'unknown')
                    if state=='SUCCEEDED':return info
                    raise RuntimeError(f'Athena {state}: {qid}: {info["Status"].get("StateChangeReason", "unknown")}')
                if time.monotonic() >= deadline:
                    raise TimeoutError(f'Athena timeout: {qid}')
                time.sleep(2)
        except (Exception, KeyboardInterrupt):
            if qid in self.active_queries:
                try:
                    self.athena.stop_query_execution(QueryExecutionId=qid)
                except Exception as exc:
                    LOG.error('Could not stop query %s: %s', qid, exc)
            raise

    @contextmanager
    def rows(self, query):
        # Read Athena's CSV output from S3; no API pagination or full CSV in memory.
        location = query.get('ResultConfiguration', {}).get('OutputLocation')
        if not location or not location.startswith('s3://'):
            raise RuntimeError('Workgroup must use S3 query results, not Athena managed results')
        bucket, key = s3_uri(location)
        if bucket != self.bucket or not key.startswith(self.run_prefix + '/athena/'):
            raise RuntimeError('Athena output outside this run’s private results prefix')
        body = self.s3.get_object(Bucket=bucket, Key=key, ExpectedBucketOwner=self.account)['Body']
        text = io.TextIOWrapper(io.BufferedReader(StreamingReader(body)), encoding='utf-8-sig', newline='')
        try:
            yield csv.DictReader(text)
        finally:
            text.close()

    def upload(self, p):
        key = f'{self.run_prefix}/hunt/{p.name}'
        self.s3.upload_file(str(p), self.bucket, key)
        LOG.info('Uploaded s3://%s/%s', self.bucket, key)


def extract_hit(data, term, case_sensitive=False):
    from warcio.archiveiterator import ArchiveIterator
    needle = term.encode('utf-8')
    if not case_sensitive:
        needle = needle.lower()
    for record in ArchiveIterator(io.BytesIO(data), arc2warc=True):
        if record.rec_type != 'response':
            continue
        html = record.content_stream().read()
        offset = (html if case_sensitive else html.lower()).find(needle)
        if offset >= 0:
            return {'html_byte_offset': offset, 'warc_target_uri': record.rec_headers.get_header('WARC-Target-URI'),
                    'warc_date': record.rec_headers.get_header('WARC-Date'), 'decoded_body_bytes': len(html)}
        return None
    raise ValueError('WARC range has no response record')


def scan_one(s3, row, term, case_sensitive):
    key = row['warc_filename']
    if not key.startswith('crawl-data/') or not key.endswith('.warc.gz'):
        raise ValueError(f'Unexpected WARC object key: {key}')
    offset, length = int(row['warc_record_offset']), int(row['warc_record_length'])
    if offset < 0 or length <= 0:
        raise ValueError('Invalid WARC offset or length')
    end = offset + length - 1
    response = s3.get_object(Bucket=CC_BUCKET, Key=key, Range=f'bytes={offset}-{end}')
    body = response['Body']
    try:
        if (response.get('ResponseMetadata', {}).get('HTTPStatusCode') != 206 or
                not response.get('ContentRange', '').startswith(f'bytes {offset}-{end}/') or
                response.get('ContentLength') != length):
            raise IOError('S3 did not return the requested exact byte range')
        compressed = body.read()
        if len(compressed) != length:
            raise IOError('Truncated WARC range')
    finally:
        body.close()
    hit = extract_hit(compressed, term, case_sensitive)
    if hit is not None:
        return {**row, **hit, 'term': term}
    return None


def jsonline(f, item):
    f.write(json.dumps(item, ensure_ascii=False) + '\n')
    f.flush()


def scan_candidates(s3, rows, a, hits, errors, scanner=scan_one):
    limit = int(a.max_archive_gib * GIB) if a.max_archive_gib else None
    stats = {'scheduled': 0, 'completed': 0, 'matches': 0, 'errors': 0,
             'planned_compressed_bytes': 0, 'byte_budget_reached': False, 'interrupted': False}
    pending = {}
    def collect(done):
        for future in done:
            row = pending.pop(future)
            stats['completed'] += 1
            try:
                hit = future.result()
            except Exception as exc:
                stats['errors'] += 1
                jsonline(errors, {'candidate': row, 'error': str(exc), 'error_type': type(exc).__name__})
            else:
                if hit is not None:
                    stats['matches'] += 1
                    jsonline(hits, hit)
                    LOG.info('MATCH %s', hit['url'])
            if stats['completed'] % 1000 == 0:
                LOG.info('completed=%d hits=%d errors=%d planned=%.3f GiB', stats['completed'],
                         stats['matches'], stats['errors'], stats['planned_compressed_bytes'] / GIB)
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        try:
            for row in rows:
                length = int(row['warc_record_length'])
                if limit is not None and stats['planned_compressed_bytes'] + length > limit:
                    stats['byte_budget_reached'] = True
                    LOG.warning('WARC byte budget reached; remaining candidates not scanned')
                    break
                future = pool.submit(scanner, s3, row, a.term, a.case_sensitive)
                pending[future] = row
                stats['scheduled'] += 1
                stats['planned_compressed_bytes'] += length
                if len(pending) >= 2 * a.workers:
                    collect(wait(pending, return_when=FIRST_COMPLETED).done)
        except KeyboardInterrupt:
            stats['interrupted'] = True
            LOG.warning('Interrupted; finishing already submitted requests')
        finally:
            while pending:
                collect(wait(pending, return_when=FIRST_COMPLETED).done)
    return stats


def check_dependencies():
    try:
        import boto3  # noqa: F401
        import warcio  # noqa: F401
    except ImportError as e:
        raise RuntimeError('Install dependencies: python -m pip install boto3 warcio') from e


MATCH_COLUMNS = ('domain', 'host', 'url', 'fetch_time', 'crawl', 'term',
                 'html_byte_offset', 'warc_date', 'warc_target_uri', 'content_digest',
                 'warc_filename', 'warc_record_offset', 'warc_record_length', 'decoded_body_bytes')
ERROR_COLUMNS = ('domain', 'host', 'url', 'fetch_time', 'crawl', 'error_type', 'error',
                 'warc_filename', 'warc_record_offset', 'warc_record_length')


def csv_safe(value):
    """Prevent spreadsheet formula injection from untrusted archived metadata."""
    value = '' if value is None else str(value)
    if value.lstrip().startswith(('=', '+', '-', '@')) or value.startswith(('\t', '\r', '\n')):
        return "'" + value
    return value


def jsonl_rows(path):
    if path.exists():
        with path.open(encoding='utf-8') as f:
            for line in f:
                if line.strip():
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        LOG.warning('Skipped an incomplete JSONL line in %s', path)


def readable_reports(out, summary):
    """Stream complete CSVs; keep HTML a bounded, inert preview of evidence."""
    preview_limit = 5000
    previews = {}
    for name, columns in [('matches', MATCH_COLUMNS), ('errors', ERROR_COLUMNS)]:
        preview = []
        count = 0
        with (out / f'{name}.csv').open('w', encoding='utf-8-sig', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=columns)
            writer.writeheader()
            for row in jsonl_rows(out / f'{name}.jsonl'):
                if name == 'errors':
                    row = {**row.get('candidate', {}), 'error_type': row.get('error_type'), 'error': row.get('error')}
                writer.writerow({k: csv_safe(row.get(k)) for k in columns})
                count += 1
                if count <= preview_limit:
                    preview.append(row)
        previews[name] = (preview, count)
    summary['local_match_records'] = previews['matches'][1]
    summary['local_error_records'] = previews['errors'][1]
    cleanup = summary.get('cleanup', {})
    general = [
        ('Run status', summary.get('status', 'unknown')),
        ('Search term', summary['term']), ('TLD', '.' + summary['tld']),
        ('Crawl(s)', ', '.join(summary['crawl'])),
        ('Candidate pages (plan)', summary.get('candidate_pages', 'n/a')),
        ('Records scheduled', summary.get('scheduled', 'n/a')),
        ('Records completed', summary.get('completed', 'n/a')),
        ('Successfully scanned', summary.get('successfully_scanned','n/a')),
        ('Successful coverage (%)', summary.get('coverage_percent','n/a')),
        ('Records remaining / failed', summary.get('missing_records','n/a')),
        ('Full candidate count verified', summary.get('candidate_count_verified','n/a')),
        ('Matches', previews['matches'][1]), ('Record errors', previews['errors'][1]),
        ('Compressed GiB (plan / scheduled)', summary.get('compressed_gib', summary.get('planned_compressed_gib', 'n/a'))),
        ('Complete within selected index scope', summary.get('complete_for_selected_index_scope', 'n/a')),
        ('AWS cleanup', cleanup.get('status', 'not attempted')),
        ('Execution mode', summary.get('mode','local')),
        ('Cloud instances started', summary.get('instances_started','n/a')),
        ('Cloud elapsed minutes', summary.get('cloud_elapsed_minutes','n/a')),
        ('Budget-derived safety deadline (minutes)', summary.get('cloud_deadline_minutes','n/a')),
        ('Conservative cloud cost envelope (USD incl. VAT allowance)', summary.get('conservative_cost_envelope_usd','n/a')),
        ('Operational budget (USD)', summary.get('budget_usd','n/a')),
        ('Elapsed conservative cost estimate (USD)', summary.get('conservative_elapsed_cost_bound_usd','n/a')),
        ('Stop reason', summary.get('stop_reason','n/a')),
        ('Known Athena bytes scanned', f"{sum(q.get('bytes_scanned', 0) for q in summary.get('query_stats', [])):,}"),
        ('Athena queries with unavailable byte counts', sum(q.get('scan_bytes_available') is False for q in summary.get('query_stats', []))),
        ('Cancelled Athena queries', sum(q.get('state') == 'CANCELLED' for q in summary.get('query_stats', []))),
        ('Approximate Athena scan cost (USD)', f"${sum(q.get('approx_athena_usd_at_5_per_tb', 0) for q in summary.get('query_stats', [])):.5f}"),
        ('Temporary database', cleanup.get('database', summary.get('database', 'n/a'))),
        ('Results bucket', cleanup.get('bucket', 'n/a')),
        ('Results prefix', cleanup.get('run_prefix', 'n/a')),
    ]
    if summary.get('failure'):
        general.append(('Run error', summary['failure']))
    if summary.get('upload_error'):
        general.append(('Upload error', summary['upload_error']))
    if summary.get('byte_budget_reached'):
        general.append(('Coverage warning', 'WARC byte budget reached; remaining records were not scanned.'))
    notes = ['Only archived HTTP responses from selected Common Crawl indexes were searched; not a rendered DOM or a live site scan.',
             'The HTML report shows up to 5,000 rows per section; CSV and JSONL contain all locally recorded matches/errors.',
             'Potentially malicious URLs are displayed as inert text; no external content is loaded.',
             'AWS query/termination history may remain without running resources. Cancelled queries may incur scan charges; unknown statistics, billing minimums and in-flight query costs may not be included. Cost estimates are not invoice guarantees. Cloud mode includes a reserve for transient S3, Athena, IP/disk, and UK VAT.']
    text = ['WARCSIFT — ARCHIVED WEB SEARCH', '=' * 55] + [f'{k}: {v}' for k, v in general]
    text += ['\nAWS CLEANUP'] + [f'  OK: {x}' for x in cleanup.get('actions', [])] + [f'  ERROR: {x}' for x in cleanup.get('errors', [])]
    text += ['\nNOTES'] + notes
    (out / 'summary.txt').write_text('\n'.join(text) + '\n', encoding='utf-8')
    esc = lambda value: html.escape('' if value is None else str(value), quote=True)
    with (out / 'report.html').open('w', encoding='utf-8') as f:
        f.write("""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>WarcSift report</title><style>
:root{font-family:system-ui,-apple-system,sans-serif;color:#172433;background:#f5f7fa}body{max-width:1250px;margin:0 auto;padding:28px}h1{font-size:2rem;margin:0 0 8px}h2{margin:28px 0 12px}p{line-height:1.5}.summary{display:grid;grid-template-columns:repeat(auto-fit,minmax(220px,1fr));gap:10px}.metric{background:white;border:1px solid #dce3eb;padding:14px;border-radius:8px;overflow-wrap:anywhere}.metric span{display:block;color:#526477;font-size:.8rem;margin-bottom:6px}.panel{background:white;border:1px solid #dce3eb;border-radius:8px;padding:14px}.scroll{overflow:auto}table{width:100%;border-collapse:collapse;font-size:.9rem}th,td{border-bottom:1px solid #e5e9ee;text-align:left;padding:10px;vertical-align:top;overflow-wrap:anywhere}th{background:#e9eef5;white-space:nowrap}td{max-width:500px}code{overflow-wrap:anywhere}a{color:#1254a0}li{line-height:1.5}.bad{color:#a32626}.ok{color:#12613c}</style></head><body>""")
        f.write('<h1>WarcSift · Archived web search</h1><p>Archived web evidence, local results and AWS cleanup status.</p><div class="summary" aria-label="Run summary">')
        for k, v in general:
            f.write(f'<div class="metric"><span>{esc(k)}</span><strong>{esc(v)}</strong></div>')
        f.write('</div><h2>AWS cleanup</h2><div class="panel">')
        f.write(f'<p><strong>{esc(cleanup.get("status", "not attempted"))}</strong></p><ul>')
        for x in cleanup.get('actions', []):
            f.write(f'<li class="ok">{esc(x)}</li>')
        for x in cleanup.get('errors', []):
            f.write(f'<li class="bad">{esc(x)}</li>')
        f.write('</ul></div>')
        for name, cols in [('matches', ('domain', 'url', 'fetch_time', 'crawl', 'html_byte_offset')),
                           ('errors', ('url', 'crawl', 'error_type', 'error'))]:
            preview, count = previews[name]
            f.write(f'<h2>{esc(name.title())} ({count:,})</h2><p>Showing {len(preview):,} records. <a href="{name}.csv">Full CSV</a></p>')
            if not preview:
                f.write('<div class="panel">No locally recorded entries.</div>')
                continue
            f.write('<div class="panel scroll"><table><thead><tr>')
            for col in cols:
                f.write(f'<th>{esc(col.replace("_", " ").title())}</th>')
            f.write('</tr></thead><tbody>')
            for row in preview:
                f.write('<tr>' + ''.join(f'<td>{esc(row.get(k))}</td>' for k in cols) + '</tr>')
            f.write('</tbody></table></div>')
        f.write('<h2>Notes</h2><ul>' + ''.join(f'<li>{esc(n)}</li>' for n in notes) + '</ul></body></html>')
    (out / 'summary.json').write_text(json.dumps(summary, indent=2, ensure_ascii=False) + '\n', encoding='utf-8')


# The worker source is embedded below so this CLI remains a single distributable file.
CLOUD_WORKER_SOURCE = '"""Transient worker; embedded into the controller. No public inbound services."""\nimport os,sys,json,gzip,io,time,threading\nfrom concurrent.futures import ThreadPoolExecutor,wait,FIRST_COMPLETED\nimport boto3\nfrom botocore.config import Config\nfrom warcio.archiveiterator import ArchiveIterator\n\ncfg=json.loads(sys.argv[1]); shard=cfg[\'shard\']; prefix=cfg[\'prefix\']; bucket=cfg[\'bucket\']; deadline=cfg[\'deadline\']\nthreads=cfg[\'threads\']; term=cfg[\'term\'].encode(\'utf8\'); sensitive=cfg[\'case_sensitive\']; needle=term if sensitive else term.lower()\ns3=boto3.client(\'s3\',region_name=\'us-east-1\',config=Config(max_pool_connections=threads+8,connect_timeout=5,read_timeout=25,retries={\'mode\':\'standard\',\'total_max_attempts\':3}))\ncounts={\'scheduled\':0,\'completed\':0,\'matches\':0,\'errors\':0,\'compressed_bytes\':0,\'range_requests\':0}; events=[]; seq=0; last=time.monotonic(); stopped=\'\'; consecutive=0\n\ndef publish(done=False):\n    global seq,last,events\n    body=gzip.compress(json.dumps({\'shard\':shard,\'seq\':seq,\'stats\':counts,\'events\':events,\'done\':done,\'stopped\':stopped},ensure_ascii=False,separators=(\',\',\':\')).encode(),compresslevel=1)\n    s3.put_object(Bucket=bucket,Key=f\'{prefix}/progress/{shard:02d}/{seq:05d}.json.gz\',Body=body)\n    seq+=1;events=[];last=time.monotonic()\n\ndef groups(rows):\n    # Merge only nearby compressed records, never unrelated distant spans.\n    rows.sort(key=lambda r:(r[\'warc_filename\'],int(r[\'warc_record_offset\'])))\n    group=[];key=None;start=end=0\n    for row in rows:\n        k=row[\'warc_filename\'];o=int(row[\'warc_record_offset\']);l=int(row[\'warc_record_length\'])\n        if not k.startswith(\'crawl-data/\') or not k.endswith(\'.warc.gz\') or o<0 or l<=0:\n            raise ValueError(\'Invalid WARC metadata\')\n        if group and (k!=key or o>end+8192 or max(end,o+l)-start>4*1024*1024):\n            yield group;group=[]\n        if not group:key=k;start=o;end=o+l\n        else:end=max(end,o+l)\n        group.append(row)\n    if group:yield group\n\ndef scan(group):\n    key=group[0][\'warc_filename\']; start=min(int(r[\'warc_record_offset\']) for r in group); end=max(int(r[\'warc_record_offset\'])+int(r[\'warc_record_length\']) for r in group)\n    results=[]\n    try:\n        resp=s3.get_object(Bucket=\'commoncrawl\',Key=key,Range=f\'bytes={start}-{end-1}\')\n        with resp[\'Body\'] as f:\n            if resp[\'ResponseMetadata\'][\'HTTPStatusCode\']!=206 or resp.get(\'ContentLength\')!=end-start or not resp.get(\'ContentRange\',\'\').startswith(f\'bytes {start}-{end-1}/\'):\n                raise IOError(\'Unexpected S3 byte range\')\n            data=f.read()\n        if len(data)!=end-start:raise IOError(\'Truncated S3 range\')\n    except Exception as e:\n        return end-start,[(r,None,str(e)) for r in group]\n    for row in group:\n        try:\n            o=int(row[\'warc_record_offset\'])-start; l=int(row[\'warc_record_length\']); found=None; seen=False\n            for record in ArchiveIterator(io.BytesIO(data[o:o+l]),arc2warc=True):\n                if record.rec_type!=\'response\':continue\n                seen=True; content=record.content_stream().read(); pos=(content if sensitive else content.lower()).find(needle)\n                if pos>=0:found={**row,\'html_byte_offset\':pos,\'warc_date\':record.rec_headers.get_header(\'WARC-Date\'),\'warc_target_uri\':record.rec_headers.get_header(\'WARC-Target-URI\'),\'decoded_body_bytes\':len(content),\'term\':cfg[\'term\']}\n                break\n            if not seen:raise ValueError(\'No response record\')\n            results.append((row,found,None))\n        except Exception as e:results.append((row,None,str(e)))\n    return end-start,results\n\ndef collect(done):\n    global consecutive,stopped\n    for future in done:\n        size, results=future.result();counts[\'compressed_bytes\']+=size;counts[\'range_requests\']+=1\n        for row,hit,error in results:\n            counts[\'completed\']+=1\n            if error:\n                counts[\'errors\']+=1;consecutive+=1\n                # Bound persistent error output and stop pathological runs.\n                if counts[\'errors\']<=10000:events.append({\'type\':\'error\',\'data\':{\'candidate\':row,\'error\':error,\'error_type\':\'RangeOrWarcError\'}})\n            else:\n                consecutive=0\n                if hit:counts[\'matches\']+=1;events.append({\'type\':\'match\',\'data\':hit})\n        if consecutive>=100 or counts[\'errors\']>=10000 or (counts[\'completed\']>=1000 and counts[\'errors\']/counts[\'completed\']>.2):stopped=\'error circuit breaker\'\n    if len(events)>=1000 or time.monotonic()-last>=15:publish()\n\ndef get_rows():\n    path=f\'{prefix}/manifest/shard={shard}/\'; found=False\n    for page in s3.get_paginator(\'list_objects_v2\').paginate(Bucket=bucket,Prefix=path):\n        for obj in page.get(\'Contents\',[]):\n            if not obj[\'Size\']:continue\n            found=True\n            response=s3.get_object(Bucket=bucket,Key=obj[\'Key\'])\n            with response[\'Body\'] as raw, gzip.GzipFile(fileobj=raw) as stream:\n                for line in stream:\n                    if line.strip():yield json.loads(line)\n    if not found:return\n\ndef chunks(rows,n=4096):\n    chunk=[]\n    for row in rows:\n        if time.time()>=deadline-75:break\n        chunk.append(row)\n        if len(chunk)>=n:yield chunk;chunk=[]\n    if chunk:yield chunk\n\npending=set()\ntry:\n    publish()\n    with ThreadPoolExecutor(max_workers=threads) as pool:\n        try:\n            for chunk in chunks(get_rows()):\n                if stopped or time.time()>=deadline-75:break\n                for group in groups(chunk):\n                    if stopped or time.time()>=deadline-75:break\n                    counts[\'scheduled\']+=len(group);pending.add(pool.submit(scan,group))\n                    if len(pending)>=threads*2:\n                        done,pending=wait(pending,return_when=FIRST_COMPLETED);collect(done)\n            if time.time()>=deadline-75 and not stopped:stopped=\'worker deadline\'\n        finally:\n            while pending:\n                done,pending=wait(pending,return_when=FIRST_COMPLETED);collect(done)\nexcept Exception as e:\n    stopped=f\'worker failure: {type(e).__name__}: {e}\'\n    events.append({\'type\':\'error\',\'data\':{\'candidate\':{},\'error\':stopped,\'error_type\':\'WorkerError\'}})\nfinally:\n    publish(done=not bool(stopped))\n'
CLOUD_INSTANCES = 4
CLOUD_SPOT_MAX = 0.16
CLOUD_ATHENA_CUTOFF = 10 * GIB
CLOUD_RESERVE_USD = 0.85  # Athena, transient S3, checkpoints, bootstrap and uncertainty
CLOUD_TAX_FACTOR = 1.20  # conservative UK VAT allowance
CLOUD_ROOT_GIB = 16


def cloud_cost_upper(minutes, instances=CLOUD_INSTANCES):
    """Conservative operational estimate, NOT an AWS billing cap."""
    per_hour = instances * (CLOUD_SPOT_MAX + 0.005 + CLOUD_ROOT_GIB * 0.08 / 720)
    return (per_hour * max(0, minutes) / 60 + CLOUD_RESERVE_USD) * CLOUD_TAX_FACTOR


def cloud_safe_minutes(requested, instances, budget):
    """Resolve the maximum affordable runtime including a five-minute teardown margin."""
    import math
    baseline=cloud_cost_upper(0,instances)
    hourly=cloud_cost_upper(60,instances)-baseline
    max_minutes=math.floor((budget*0.8-baseline)*60/hourly)-5
    if max_minutes<3:
        raise ValueError('Budget is too small for three minutes of cloud work plus safe teardown')
    if requested is not None and requested>max_minutes:
        raise ValueError(f'Requested {requested} minutes exceeds budget-derived safety window of {max_minutes} minutes for {instances} workers; omit --cloud-minutes for automatic sizing')
    return min(max_minutes,1440) if requested is None else requested


def coverage_metrics(summary):
    """Compute successful coverage from the independent Athena count, not from submitted work."""
    if 'candidate_pages' not in summary:return {'candidate_count_verified':False}
    total=int(summary['candidate_pages'])
    successful=max(0,int(summary.get('completed',0))-int(summary.get('errors',0)))
    return {'successfully_scanned':successful,
            'coverage_percent':round(100*successful/total,6) if total else (100.0 if successful==0 else None),
            'missing_records':max(0,total-successful),
            'candidate_count_verified':(summary.get('scheduled')==summary.get('completed')==total and summary.get('errors',0)==0)}


def cloud_unload_sql(candidates, bucket, prefix, instances=CLOUD_INSTANCES):
    # Athena JSON output is gzip-compressed. Partition field MUST be last.
    return (f"UNLOAD (SELECT q.*, CAST(mod(crc32(to_utf8(warc_filename)), {instances}) AS INTEGER) AS shard "
            f"FROM ({candidates.rstrip(';')}) q) TO 's3://{bucket}/{prefix}/manifest/' "
            "WITH (format = 'JSON', partitioned_by = ARRAY['shard'])")


class CloudController:
    TAG = 'cc-hunt-run'
    def __init__(self, aws, out, a, save_initial=True):
        from botocore.config import Config
        self.aws=aws; self.a=a; self.out=out; self.s3=aws.s3; self.run_id=aws.run_id
        cfg=Config(region_name=REGION,connect_timeout=8,read_timeout=30,retries={'mode':'standard','total_max_attempts':3})
        self.ec2=aws.session.client('ec2',config=cfg)
        self.iam=aws.session.client('iam',config=cfg)
        self.ssm=aws.session.client('ssm',config=cfg)
        self.quotas=aws.session.client('service-quotas',config=cfg)
        self.scheduler=aws.session.client('scheduler',config=cfg)
        self.scheduler_role='cc-hunt-watchdog-'+uuid.uuid4().hex[:16]; self.scheduler_policy='terminate-only-run'; self.scheduler_role_created=False; self.scheduler_policy_created=False; self.schedules=[]
        self.workgroup='cc-hunt-'+uuid.uuid4().hex[:18]
        self.role='cc-hunt-'+uuid.uuid4().hex[:18]
        self.policy='cc-hunt-worker'
        self.profile=self.role
        self.sg=None; self.created_role=False; self.created_profile=False; self.attached_role=False; self.created_policy=False; self.created_workgroup=False
        self.instance_ids=[]; self.request_ids=[]; self.launch_at=None; self.launch_deadline=None; self.latest={}; self.seen=set()
        self.cloud_errors=[]; self.stop_reason=''; self.active_shards=set(); self.terminated=False; self.expected_records=None
        self.state_path=out/'aws-cleanup-state.json'
        if save_initial:self.save()

    def save(self):
        # Atomic local journal, intentionally excludes credentials and presigned URLs.
        state={'run_id':self.run_id,'account':self.aws.account,'region':REGION,'bucket':self.aws.bucket,'prefix':self.aws.run_prefix,
               'database':self.a.database,'table':self.a.table,'workgroup':self.workgroup,'role':self.role,'profile':self.profile,'policy':self.policy,
               'sg':self.sg,'instance_ids':self.instance_ids,'request_ids':self.request_ids,'created_bucket':self.aws.created_bucket,
               'created_database':self.aws.created_database,'prefix_reserved':self.aws.prefix_reserved,'created_role':self.created_role,
               'created_profile':self.created_profile,'attached_role':self.attached_role,'created_policy':self.created_policy,
               'created_workgroup':self.created_workgroup,'active_queries':sorted(self.aws.active_queries),'terminated':self.terminated,
               'scheduler_role':self.scheduler_role,'scheduler_policy':self.scheduler_policy,'scheduler_role_created':self.scheduler_role_created,
               'scheduler_policy_created':self.scheduler_policy_created,'schedules':self.schedules}
        tmp=self.state_path.with_suffix('.tmp'); tmp.write_text(json.dumps(state,indent=2)+'\n',encoding='utf-8'); tmp.replace(self.state_path)

    def fit_spot_quota(self):
        # Account's Standard Spot quota is a regional vCPU limit, not a machine count.
        quota=int(self.quotas.get_service_quota(ServiceCode='ec2',QuotaCode='L-34B43A08')['Quota']['Value'])
        # Existing standard-family Spot instances and open requests consume that quota.
        instances=[]
        for page in self.ec2.get_paginator('describe_instances').paginate(Filters=[{'Name':'instance-lifecycle','Values':['spot']},
              {'Name':'instance-state-name','Values':['pending','running','stopping','shutting-down','stopped']}]):
            instances.extend(i for r in page.get('Reservations',[]) for i in r.get('Instances',[]))
        standard=lambda name: bool(re.match(r'^[acdhimrtz]\d',name or ''))
        types=[i['InstanceType'] for i in instances if standard(i.get('InstanceType'))]
        known_ids={i['InstanceId'] for i in instances}
        for page in self.ec2.get_paginator('describe_spot_instance_requests').paginate(Filters=[{'Name':'state','Values':['open','active']} ]):
            for req in page.get('SpotInstanceRequests',[]):
                if req.get('InstanceId') in known_ids:continue
                # An open request without a corresponding active instance can occupy quota.
                typ=req.get('LaunchSpecification',{}).get('InstanceType')
                if req.get('State')=='open' and not typ:
                    raise RuntimeError('Unknown pending Spot request consumes quota; refusing to guess available capacity')
                if standard(typ):types.append(typ)
        unique=sorted(set(types));vcpu={}
        for offset in range(0,len(unique),100):
            res=self.ec2.describe_instance_types(InstanceTypes=unique[offset:offset+100])
            vcpu.update({t['InstanceType']:int(t['VCpuInfo']['DefaultVCpus']) for t in res['InstanceTypes']})
        if set(unique)-set(vcpu):raise RuntimeError('Could not determine vCPU use for existing Spot instances')
        used=sum(vcpu[t] for t in types);free=max(0,quota-used)
        requested=self.a.cloud_instances;allowed=min(requested,free//8)
        LOG.info('Spot quota: %d vCPUs, estimated used: %d, available: %d; requested %d workers, allowed %d',quota,used,free,requested,allowed)
        if allowed<1:raise RuntimeError('Not enough Standard Spot vCPU quota for even one c7g.2xlarge; clean up prior runs or request a quota increase')
        if allowed<requested and self.a.require_cloud_instances:raise RuntimeError(f'Spot quota can fit only {allowed} of {requested} requested workers')
        self.a.cloud_instances=allowed
        self.spot_quota={'quota_vcpus':quota,'estimated_used_vcpus':used,'available_vcpus':free,'requested_workers':requested,'selected_workers':allowed}
        if allowed<requested:LOG.warning('Adjusted to %d workers; Athena will repartition all candidate records into %d shards',allowed,allowed)
        return self.spot_quota

    def preflight_network(self):
        # Reuse an existing subnet with direct IGW route; never create a NAT, VPC or EIP.
        if self.a.subnet_id:
            subnets=self.ec2.describe_subnets(SubnetIds=[self.a.subnet_id])['Subnets']
        else:
            default=self.ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['true']}])['Vpcs']
            if not default:raise RuntimeError('No default VPC. Supply --subnet-id for an existing public subnet.')
            subnets=self.ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[default[0]['VpcId']]},{'Name':'state','Values':['available']}])['Subnets']
        eligible=[]
        for subnet in subnets:
            routes=self.ec2.describe_route_tables(Filters=[{'Name':'association.subnet-id','Values':[subnet['SubnetId']]}])['RouteTables']
            if not routes:
                routes=self.ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[subnet['VpcId']]},{'Name':'association.main','Values':['true']}])['RouteTables']
            internet=any(r.get('DestinationCidrBlock')=='0.0.0.0/0' and r.get('GatewayId','').startswith('igw-') and r.get('State')=='active' for t in routes for r in t['Routes'])
            if internet and subnet.get('AvailableIpAddressCount',0)>=self.a.cloud_instances:eligible.append(subnet)
        if not eligible:raise RuntimeError('No eligible public subnet with IGW and sufficient available IP addresses; no NAT will be created')
        # Select offered instance-type and prefer lower Spot rate; no cross-region launch.
        azs=[s['AvailabilityZone'] for s in eligible]
        offerings=self.ec2.describe_instance_type_offerings(LocationType='availability-zone',Filters=[{'Name':'instance-type','Values':['c7g.2xlarge']},{'Name':'location','Values':azs}])['InstanceTypeOfferings']
        offered={o['Location'] for o in offerings}; eligible=[s for s in eligible if s['AvailabilityZone'] in offered]
        if not eligible:raise RuntimeError('c7g.2xlarge not offered in eligible subnet(s)')
        prices={}
        try:
            history=self.ec2.describe_spot_price_history(InstanceTypes=['c7g.2xlarge'],ProductDescriptions=['Linux/UNIX'],StartTime=datetime.now(timezone.utc),MaxResults=100)['SpotPriceHistory']
            for entry in history:prices.setdefault(entry['AvailabilityZone'],float(entry['SpotPrice']))
        except Exception as e:LOG.warning('Spot quote not available; EC2 max bid still enforced: %s',type(e).__name__)
        eligible=[s for s in eligible if prices.get(s['AvailabilityZone'],CLOUD_SPOT_MAX)<=CLOUD_SPOT_MAX]
        if not eligible:raise RuntimeError('Current quoted Spot price exceeds $0.16/h in eligible zones')
        self.subnet=min(eligible,key=lambda s:prices.get(s['AvailabilityZone'],CLOUD_SPOT_MAX))
        self.ami=self.ssm.get_parameter(Name='/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64')['Parameter']['Value']
        images=self.ec2.describe_images(ImageIds=[self.ami],Owners=['amazon'])['Images']
        if len(images)!=1 or images[0]['Architecture']!='arm64':raise RuntimeError('Unexpected AMI owner or architecture')
        root=images[0]['RootDeviceName']; root_size=next((m.get('Ebs',{}).get('VolumeSize',0) for m in images[0]['BlockDeviceMappings'] if m['DeviceName']==root),0)
        if root_size>CLOUD_ROOT_GIB:raise RuntimeError('AMI root snapshot larger than budgeted 16 GiB root disk')
        self.root=root
        LOG.info('Cloud region=%s AZ=%s instance=c7g.2xlarge AMI=%s',REGION,self.subnet['AvailabilityZone'],self.ami)

    def prepare_workgroup(self):
        # Hard Athena bytes-scanned cutoff per query, unlike an alert-only budget.
        self.aws.athena.create_work_group(Name=self.workgroup,Description=f'Temporary crawl {self.run_id}',Configuration={
            'ResultConfiguration':{'OutputLocation':self.aws.athena_output,'ExpectedBucketOwner':self.aws.account},
            'EnforceWorkGroupConfiguration':True,'PublishCloudWatchMetricsEnabled':False,
            'BytesScannedCutoffPerQuery':CLOUD_ATHENA_CUTOFF})
        self.created_workgroup=True; self.a.workgroup=self.workgroup;self.save()

    def prepare_workers(self):
        # Narrow temporary worker identity; no admin keys, no resource creation/deletion permissions.
        tag=[{'Key':self.TAG,'Value':self.run_id}]
        trust={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'ec2.amazonaws.com'},'Action':'sts:AssumeRole'}]}
        self.iam.create_role(RoleName=self.role,AssumeRolePolicyDocument=json.dumps(trust),Tags=tag);self.created_role=True;self.save()
        base=f'arn:aws:s3:::{self.aws.bucket}/{self.aws.run_prefix}'
        policy={'Version':'2012-10-17','Statement':[
            {'Effect':'Allow','Action':'s3:GetObject','Resource':['arn:aws:s3:::commoncrawl/crawl-data/*',base+'/manifest/*']},
            {'Effect':'Allow','Action':'s3:ListBucket','Resource':f'arn:aws:s3:::{self.aws.bucket}','Condition':{'StringLike':{'s3:prefix':self.aws.run_prefix+'/manifest/*'}}},
            {'Effect':'Allow','Action':'s3:PutObject','Resource':base+'/progress/*'}]}
        self.iam.put_role_policy(RoleName=self.role,PolicyName=self.policy,PolicyDocument=json.dumps(policy));self.created_policy=True;self.save()
        self.iam.create_instance_profile(InstanceProfileName=self.profile,Tags=tag);self.created_profile=True;self.save()
        self.iam.add_role_to_instance_profile(InstanceProfileName=self.profile,RoleName=self.role);self.attached_role=True;self.save()
        self.sg=self.ec2.create_security_group(GroupName='cc-hunt-'+uuid.uuid4().hex[:12],Description=f'Temporary outbound-only crawl {self.run_id}',VpcId=self.subnet['VpcId'],TagSpecifications=[{'ResourceType':'security-group','Tags':tag}])['GroupId'];self.save()
        self.prepare_watchdog()
        # No ingress authorised. Default egress uses the existing internet gateway.
        # No CloudWatch agent, NAT, load balancer, EIP or extra EBS IOPS are requested.

    def prepare_watchdog(self):
        account=self.aws.account; group_arn=f'arn:aws:scheduler:{REGION}:{account}:schedule-group/default'
        trust={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'scheduler.amazonaws.com'},'Action':'sts:AssumeRole',
          'Condition':{'StringEquals':{'aws:SourceAccount':account},'ArnEquals':{'aws:SourceArn':group_arn}}}]}
        self.iam.create_role(RoleName=self.scheduler_role,AssumeRolePolicyDocument=json.dumps(trust),Tags=[{'Key':self.TAG,'Value':self.run_id}]);self.scheduler_role_created=True;self.save()
        policy={'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':'ec2:TerminateInstances',
          'Resource':f'arn:aws:ec2:{REGION}:{account}:instance/*','Condition':{'StringEquals':{f'ec2:ResourceTag/{self.TAG}':self.run_id}}}]}
        self.iam.put_role_policy(RoleName=self.scheduler_role,PolicyName=self.scheduler_policy,PolicyDocument=json.dumps(policy));self.scheduler_policy_created=True;self.save()

    def schedule_termination(self, instance_id, shard):
        # Independent from the local controller and the worker's own OS timer.
        name=f'cc-{self.run_id.lower()}-{shard}';self.schedules.append(name);self.save()
        when=datetime.fromtimestamp(self.launch_deadline+60,tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
        params=dict(Name=name,GroupName='default',ScheduleExpression=f'at({when})',ScheduleExpressionTimezone='UTC',FlexibleTimeWindow={'Mode':'OFF'},
            ActionAfterCompletion='DELETE',ClientToken=name,Target={'Arn':'arn:aws:scheduler:::aws-sdk:ec2:terminateInstances',
            'RoleArn':f'arn:aws:iam::{self.aws.account}:role/{self.scheduler_role}', 'Input':json.dumps({'InstanceIds':[instance_id]}),
            'RetryPolicy':{'MaximumEventAgeInSeconds':300,'MaximumRetryAttempts':3}})
        expires=min(time.time()+45,self.launch_deadline-120)
        while True:
            try:self.scheduler.create_schedule(**params);return
            except self.aws.ClientError as e:
                if time.time()>=expires or ('role' not in str(e).lower() and 'assume' not in str(e).lower()):raise
                time.sleep(3)

    def delete_schedule(self,name):
        try:self.scheduler.delete_schedule(Name=name,GroupName='default')
        except self.aws.ClientError as e:
            if e.response.get('Error',{}).get('Code')!='ResourceNotFoundException':raise

    def user_data(self, shard):
        import base64,shlex
        cfg={'bucket':self.aws.bucket,'prefix':self.aws.run_prefix,'shard':shard,'deadline':int(self.launch_deadline),
             'threads':self.a.cloud_threads,'term':self.a.term,'case_sensitive':self.a.case_sensitive}
        program=base64.b64encode(CLOUD_WORKER_SOURCE.encode()).decode()
        arg=shlex.quote(json.dumps(cfg,ensure_ascii=False,separators=(',',':')))
        minutes=self.a.cloud_minutes
        script=f'''#!/bin/bash
set -eu
# Set a fail-safe shutdown timer before installing dependencies.
shutdown -P +{minutes} "Common Crawl worker lifetime limit" || poweroff
trap 'shutdown -P now || poweroff' EXIT
umask 077
mkdir -p /opt/cc-hunt
cd /opt/cc-hunt
printf %s {shlex.quote(program)} | base64 -d > worker.py
python3 -m venv env || {{ dnf install -y python3-pip; python3 -m venv env; }}
env/bin/python -m pip install --disable-pip-version-check --no-cache-dir --timeout 15 --retries 2 boto3 warcio
remaining=$(( {int(self.launch_deadline)} - $(date +%s) - 30 ))
if [ "$remaining" -le 0 ]; then exit 2; fi
timeout --signal=TERM "$remaining" env/bin/python worker.py {arg}
'''
        if len(script.encode())>16000:raise RuntimeError('Cloud worker user data exceeds EC2 limit; use a shorter literal term')
        return script

    def launch(self, shards):
        shards=list(shards)
        if len(shards)>self.a.cloud_instances or len(set(shards))!=len(shards) or any(not 0<=int(i)<self.a.cloud_instances for i in shards):raise ValueError("Invalid shard list; maximum eight unique workers")
        self.active_shards=set(shards)
        self.launch_at=time.time();self.launch_deadline=self.launch_at+self.a.cloud_minutes*60;self.save()
        for shard in shards:
            if time.time()>=self.launch_deadline-120:raise TimeoutError('Deadline reached before all workers launched')
            token=f'cc-{self.run_id.lower()}-{shard}'
            tags=[{'Key':self.TAG,'Value':self.run_id},{'Key':'Name','Value':f'cc-hunt-{shard}'},{'Key':'cc-hunt-shard','Value':str(shard)}]
            params=dict(ImageId=self.ami,InstanceType='c7g.2xlarge',MinCount=1,MaxCount=1,ClientToken=token,
                        NetworkInterfaces=[{'DeviceIndex':0,'SubnetId':self.subnet['SubnetId'],'Groups':[self.sg],'AssociatePublicIpAddress':True,'DeleteOnTermination':True}],
                        IamInstanceProfile={'Name':self.profile},
                        InstanceMarketOptions={'MarketType':'spot','SpotOptions':{'SpotInstanceType':'one-time','InstanceInterruptionBehavior':'terminate','MaxPrice':str(CLOUD_SPOT_MAX)}},
                        InstanceInitiatedShutdownBehavior='terminate',DisableApiTermination=False,
                        MetadataOptions={'HttpTokens':'required','HttpEndpoint':'enabled','HttpPutResponseHopLimit':1},
                        BlockDeviceMappings=[{'DeviceName':self.root,'Ebs':{'VolumeSize':CLOUD_ROOT_GIB,'VolumeType':'gp3','DeleteOnTermination':True,'Encrypted':True}}],
                        TagSpecifications=[{'ResourceType':'instance','Tags':tags},{'ResourceType':'volume','Tags':tags}],UserData=self.user_data(shard))
            # IAM eventual consistency may temporarily reject the profile. Same idempotency token on retry.
            expire=min(self.launch_deadline-120,time.time()+75)
            while True:
                try:response=self.ec2.run_instances(**params);break
                except self.aws.ClientError as e:
                    msg=str(e).lower()
                    if 'instance profile' not in msg or 'invalid' not in msg or time.time()>=expire:raise
                    time.sleep(5)
            item=response['Instances'][0];self.instance_ids.append(item['InstanceId'])
            if item.get('SpotInstanceRequestId'):self.request_ids.append(item['SpotInstanceRequestId'])
            self.save()
            try:self.schedule_termination(item['InstanceId'],shard)
            except Exception:
                # If independent watchdog cannot be armed, do not continue launching workers.
                self.ec2.terminate_instances(InstanceIds=[item['InstanceId']]);raise
            LOG.info('Started Spot shard %d: %s; independent deadline armed',shard,item['InstanceId'])

    def instances(self):
        # Discover tagged instances as well as IDs returned by successful calls; covers uncertain launch responses.
        found=[]
        for page in self.ec2.get_paginator('describe_instances').paginate(Filters=[{'Name':f'tag:{self.TAG}','Values':[self.run_id]}]):
            found.extend(i for r in page.get('Reservations',[]) for i in r.get('Instances',[]))
        return found

    def harvest(self, hits, errors):
        # Local event files are streamed; snapshots are uniquely keyed, no raw HTML is returned.
        for page in self.s3.get_paginator('list_objects_v2').paginate(Bucket=self.aws.bucket,Prefix=self.aws.run_prefix+'/progress/',ExpectedBucketOwner=self.aws.account):
            for obj in page.get('Contents',[]):
                key=obj['Key']
                if key in self.seen:continue
                if obj['Size']>64*1024*1024:raise RuntimeError('Worker checkpoint exceeds defensive size limit')
                body=self.s3.get_object(Bucket=self.aws.bucket,Key=key,ExpectedBucketOwner=self.aws.account)['Body']
                try:snap=json.loads(gzip.decompress(body.read()))
                finally:body.close()
                shard=int(snap['shard']);seq=int(snap['seq']);old=self.latest.get(shard)
                if not old or seq>int(old['seq']):self.latest[shard]={k:v for k,v in snap.items() if k!='events'}
                for event in snap.get('events',[]):
                    if event['type']=='match':jsonline(hits,event['data'])
                    elif event['type']=='error':jsonline(errors,event['data'])
                self.seen.add(key)

    def totals(self):
        sums={k:sum(int(s.get('stats',{}).get(k,0)) for s in self.latest.values()) for k in ('scheduled','completed','matches','errors','compressed_bytes','range_requests')}
        sums['planned_compressed_bytes']=sums.pop('compressed_bytes');sums['planned_compressed_gib']=round(sums['planned_compressed_bytes']/GIB,4)
        sums['workers_finished']=sum(bool(s.get('done')) for s in self.latest.values());sums['worker_status']={str(k):{'done':v.get('done'),'stopped':v.get('stopped'),'stats':v.get('stats')} for k,v in self.latest.items()}
        return sums

    def monitor(self,hits,errors):
        last=0
        while True:
            self.harvest(hits,errors);stats=self.totals();now=time.time()
            spent=cloud_cost_upper((now-self.launch_at)/60,self.a.cloud_instances)
            if now-last>=20:
                coverage=(f"{100*(stats['completed']-stats['errors'])/self.expected_records:.2f}%" if self.expected_records else 'n/a')
                LOG.info('Cloud: %d/%s pages completed (%s successful coverage), %d matches, %d errors, workers %d/%d, conservative cost envelope $%.3f',stats['completed'],self.expected_records if self.expected_records is not None else '?',coverage,stats['matches'],stats['errors'],stats['workers_finished'],len(self.active_shards),spent);last=now
            if self.active_shards.issubset({k for k,v in self.latest.items() if v.get('done')}):return
            if now>=self.launch_deadline or spent>=self.a.budget_usd*0.8:
                self.stop_reason='deadline or conservative operational budget threshold';return
            current=self.instances();alive={i['InstanceId'] for i in current if i['State']['Name'] not in ('shutting-down','terminated','stopped','stopping')}
            if not alive and now-self.launch_at>45:
                self.stop_reason='workers ended before all shards reported completion';return
            time.sleep(5)

    def stop_instances(self):
        # Stop known running instances immediately, then discover additional run-tagged instances.
        if self.instance_ids:
            self.ec2.terminate_instances(InstanceIds=sorted(set(self.instance_ids)))
        instances=self.instances();ids=set(self.instance_ids)|{x['InstanceId'] for x in instances};requests=set(self.request_ids)|{x['SpotInstanceRequestId'] for x in instances if x.get('SpotInstanceRequestId')}
        extra=ids-set(self.instance_ids)
        if extra:self.ec2.terminate_instances(InstanceIds=sorted(extra))
        for req in list(requests):
            try:
                state=self.ec2.describe_spot_instance_requests(SpotInstanceRequestIds=[req])['SpotInstanceRequests'][0]['State']
                if state in ('open','active'):self.ec2.cancel_spot_instance_requests(SpotInstanceRequestIds=[req])
            except self.aws.ClientError as e:
                if 'NotFound' not in str(e):LOG.warning('Spot request cancellation status uncertain: %s',e)
        if ids:
            self.ec2.get_waiter('instance_terminated').wait(InstanceIds=sorted(ids),WaiterConfig={'Delay':5,'MaxAttempts':36})
        # Tag discovery again for a response lost during launch.
        remaining=[i['InstanceId'] for i in self.instances() if i['State']['Name'] not in ('terminated',)]
        if remaining:
            self.ec2.terminate_instances(InstanceIds=remaining)
            self.ec2.get_waiter('instance_terminated').wait(InstanceIds=remaining,WaiterConfig={'Delay':5,'MaxAttempts':36})
        self.terminated=True;self.save()

    def cleanup(self):
        result={'status':'ok','actions':[],'errors':[]}
        def attempt(label,fn):
            try:fn();result['actions'].append(label);LOG.info('Cleanup: %s',label);return True
            except Exception as e:result['errors'].append(f'{label}: {type(e).__name__}: {e}');LOG.error('Cleanup failed: %s: %s',label,e);return False
        if not self.terminated and not attempt('Terminated and verified all run-tagged Spot instances',self.stop_instances):
            result['status']='incomplete';return result
        for name in list(self.schedules):
            if attempt(f'Deleted independent termination schedule {name}',lambda n=name:self.delete_schedule(n)):
                self.schedules.remove(name);self.save()
        if not self.schedules:
            if self.scheduler_policy_created and attempt('Deleted watchdog IAM policy',lambda:self.iam.delete_role_policy(RoleName=self.scheduler_role,PolicyName=self.scheduler_policy)):
                self.scheduler_policy_created=False;self.save()
            if self.scheduler_role_created and attempt('Deleted watchdog IAM role',lambda:self.iam.delete_role(RoleName=self.scheduler_role)):
                self.scheduler_role_created=False;self.save()
        if self.created_workgroup:
            if self.aws.active_queries and not attempt('Cancelled outstanding Athena queries',self.aws.stop_active):result['status']='incomplete';return result
            if attempt('Deleted temporary Athena workgroup',lambda:self.aws.athena.delete_work_group(WorkGroup=self.workgroup,RecursiveDeleteOption=True)):self.created_workgroup=False;self.save()
        if self.sg:
            def delete_sg():
                for n in range(12):
                    try:self.ec2.delete_security_group(GroupId=self.sg);return
                    except self.aws.ClientError as e:
                        code=e.response.get('Error',{}).get('Code')
                        if code=='InvalidGroup.NotFound':return
                        if code!='DependencyViolation' or n==11:raise
                        time.sleep(5)
            if attempt(f'Deleted temporary security group {self.sg}',delete_sg):self.sg=None;self.save()
        if self.attached_role:
            if attempt('Detached worker role from profile',lambda:self.iam.remove_role_from_instance_profile(InstanceProfileName=self.profile,RoleName=self.role)):self.attached_role=False;self.save()
        if self.created_profile:
            if attempt('Deleted temporary instance profile',lambda:self.iam.delete_instance_profile(InstanceProfileName=self.profile)):self.created_profile=False;self.save()
        if self.created_policy:
            if attempt('Deleted temporary worker IAM policy',lambda:self.iam.delete_role_policy(RoleName=self.role,PolicyName=self.policy)):self.created_policy=False;self.save()
        if self.created_role:
            if attempt('Deleted temporary worker IAM role',lambda:self.iam.delete_role(RoleName=self.role)):self.created_role=False;self.save()
        # Delete orphaned, run-tagged unattached volumes only. Normally DeleteOnTermination removes all roots.
        def clear_volumes():
            for page in self.ec2.get_paginator('describe_volumes').paginate(Filters=[{'Name':f'tag:{self.TAG}','Values':[self.run_id]}]):
                for v in page.get('Volumes',[]):
                    if v['State']=='available' and not v.get('Attachments'):
                        self.ec2.delete_volume(VolumeId=v['VolumeId'])
                        self.ec2.get_waiter('volume_deleted').wait(VolumeIds=[v['VolumeId']],WaiterConfig={'Delay':5,'MaxAttempts':24})
                    elif v['State']=='deleting':
                        self.ec2.get_waiter('volume_deleted').wait(VolumeIds=[v['VolumeId']],WaiterConfig={'Delay':5,'MaxAttempts':24})
                    elif v['State']!='deleted':raise RuntimeError(f'Volume still attached/in transition: {v["VolumeId"]}')
        attempt('Checked/deleted orphaned run-tagged EBS volumes',clear_volumes)
        if result['errors']:result['status']='incomplete'
        self.save();return result


@contextmanager
def cleanup_guard():
    """The first interrupt cancels work; subsequent signals during cleanup do not abandon AWS resources."""
    import threading
    if threading.current_thread() is not threading.main_thread():
        yield;return
    old={};warned=False
    def ignore(_signum,_frame):
        nonlocal warned
        if not warned:
            LOG.warning('Cleanup is running; interrupt ignored until termination and deletion checks finish')
            warned=True
    try:
        for sig in (signal.SIGINT,signal.SIGTERM):
            old[sig]=signal.getsignal(sig);signal.signal(sig,ignore)
        yield
    finally:
        for sig,handler in old.items():signal.signal(sig,handler)


def recover_cloud_state(path,profile=None):
    with cleanup_guard():
        return _recover_cloud_state(path,profile)


def _recover_cloud_state(path,profile=None):
    """Explicit cleanup-only operation; never launches or creates resources."""
    path=Path(path);state=json.loads(path.read_text(encoding='utf8'));rid=state['run_id']
    if not re.fullmatch(r'\d{8}T\d{6}Z-[0-9a-f]{16}',rid) or state['region']!=REGION or state['prefix']!='results/'+rid:
        raise ValueError('Invalid cleanup journal scope')
    account=state['account'];bucket=state['bucket']
    if not re.fullmatch(r'\d{12}',account) or not re.fullmatch(r'cc-hunt-'+account+r'-[0-9a-f]{16}',bucket):raise ValueError('Unexpected temporary bucket name')
    a=args_from(['--cloud','--dry-run']+(['--profile',profile] if profile else []));a.dry_run=False;a.database=state['database'];a.table=state['table'];a.workgroup=state['workgroup']
    if not re.fullmatch(r'[a-z][a-z0-9_]*_[0-9a-f]{16}',a.database) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}',a.table):raise ValueError('Invalid temporary Glue names')
    aws=Aws(a,rid)
    if aws.account!=account:raise RuntimeError('Cleanup journal belongs to a different AWS account')
    aws.bucket=bucket;aws.run_prefix=state['prefix'];aws.athena_output=f's3://{bucket}/{aws.run_prefix}/athena/'
    aws.created_bucket=bool(state.get('created_bucket'));aws.created_database=bool(state.get('created_database'));aws.prefix_reserved=bool(state.get('prefix_reserved'))
    # Verify metadata identity before using deletion routines, and skip already absent resources.
    if aws.created_bucket or aws.prefix_reserved:
        try:aws.s3.head_bucket(Bucket=bucket,ExpectedBucketOwner=account)
        except aws.ClientError as e:
            if e.response.get('ResponseMetadata',{}).get('HTTPStatusCode')!=404:raise
            aws.created_bucket=aws.prefix_reserved=False
    if aws.created_database:
        try:db=aws.glue.get_database(Name=a.database)['Database']
        except aws.ClientError as e:
            if e.response.get('Error',{}).get('Code')!='EntityNotFoundException':raise
            aws.created_database=False
        else:
            if db.get('Description')!=f'Temporary Common Crawl hunt {rid}':raise RuntimeError('Glue database ownership does not match journal')
    cloud=CloudController(aws,path.parent,a,save_initial=False);cloud.state_path=path
    for field in ('workgroup','role','profile','policy','sg','created_role','created_profile','attached_role','created_policy','created_workgroup','scheduler_role','scheduler_policy','scheduler_role_created','scheduler_policy_created','schedules'):
        if field in state:setattr(cloud,field,state[field])
    for name in (cloud.role,cloud.profile,cloud.workgroup):
        if not re.fullmatch(r'cc-hunt-[0-9a-f]{18}',name):raise ValueError('Invalid temporary resource name')
    if not re.fullmatch(r'cc-hunt-watchdog-[0-9a-f]{16}',cloud.scheduler_role):raise ValueError('Invalid temporary watchdog role')
    for name in cloud.schedules:
        if not re.fullmatch(r'cc-'+re.escape(rid.lower())+r'-[0-7]',name):raise ValueError('Unexpected schedule name')
    def owned_tags(tags):return any(t.get('Key')==cloud.TAG and t.get('Value')==rid for t in tags)
    if cloud.sg:
        try:sg=cloud.ec2.describe_security_groups(GroupIds=[cloud.sg])['SecurityGroups'][0]
        except aws.ClientError as e:
            if e.response.get('Error',{}).get('Code')!='InvalidGroup.NotFound':raise
            cloud.sg=None
        else:
            if not owned_tags(sg.get('Tags',[])):raise RuntimeError('Security group ownership mismatch')
    for name,flag,policyflag in [(cloud.role,'created_role','created_policy'),(cloud.scheduler_role,'scheduler_role_created','scheduler_policy_created')]:
        if getattr(cloud,flag) or getattr(cloud,policyflag):
            try:role=cloud.iam.get_role(RoleName=name)['Role']
            except aws.ClientError as e:
                if e.response.get('Error',{}).get('Code')!='NoSuchEntity':raise
                setattr(cloud,flag,False);setattr(cloud,policyflag,False)
            else:
                if not owned_tags(role.get('Tags',[])):raise RuntimeError('IAM role ownership mismatch')
                policy_name=cloud.policy if name==cloud.role else cloud.scheduler_policy
                if getattr(cloud,policyflag):
                    try:cloud.iam.get_role_policy(RoleName=name,PolicyName=policy_name)
                    except aws.ClientError as e:
                        if e.response.get('Error',{}).get('Code')!='NoSuchEntity':raise
                        setattr(cloud,policyflag,False)
    if cloud.created_profile or cloud.attached_role:
        try:prof=cloud.iam.get_instance_profile(InstanceProfileName=cloud.profile)['InstanceProfile']
        except aws.ClientError as e:
            if e.response.get('Error',{}).get('Code')!='NoSuchEntity':raise
            cloud.created_profile=cloud.attached_role=False
        else:
            if not owned_tags(prof.get('Tags',[])):raise RuntimeError('Instance profile ownership mismatch')
            cloud.attached_role=any(r['RoleName']==cloud.role for r in prof.get('Roles',[]))
    if cloud.created_workgroup:
        try:wg=aws.athena.get_work_group(WorkGroup=cloud.workgroup)['WorkGroup']
        except aws.ClientError as e:
            if 'not found' not in str(e).lower() and 'does not exist' not in str(e).lower():raise
            cloud.created_workgroup=False
        else:
            if wg.get('Description')!=f'Temporary crawl {rid}' or wg['Configuration']['ResultConfiguration']['OutputLocation']!=aws.athena_output:raise RuntimeError('Athena workgroup ownership mismatch')
            for page in aws.athena.get_paginator('list_query_executions').paginate(WorkGroup=cloud.workgroup):
                for qid in page.get('QueryExecutionIds',[]):
                    if aws.athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']['State'] not in ('SUCCEEDED','FAILED','CANCELLED'):aws.active_queries.add(qid)
    # Do not trust arbitrary instance IDs from a file; discovery is by unique run tag only.
    cloud.instance_ids=[];cloud.request_ids=[];cloud.terminated=False
    result=cloud.cleanup()
    if cloud.terminated:
        result2=aws.cleanup();result['actions']+=result2.get('actions',[]);result['errors']+=result2.get('errors',[])
        if result2.get('status')=='ok':aws.created_database=aws.created_bucket=aws.prefix_reserved=False
    else:result['errors'].append('Catalog/S3 retained until EC2 termination is verified')
    result['status']='incomplete' if result['errors'] else 'ok';cloud.save()
    (path.parent/'recovery-cleanup.json').write_text(json.dumps(result,indent=2)+'\n',encoding='utf8');print(json.dumps(result,indent=2))
    return 3 if result['errors'] else 0



def run_cloud(a):
    run_id=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')+'-'+uuid.uuid4().hex[:16]
    a.database+='_'+uuid.uuid4().hex[:16]
    setup,plan,candidates=build_sql(a)
    requested_minutes=a.cloud_minutes
    a.cloud_minutes=cloud_safe_minutes(requested_minutes,a.cloud_instances,a.budget_usd)
    upper=cloud_cost_upper(a.cloud_minutes,a.cloud_instances)
    if upper>=a.budget_usd*0.8:raise ValueError(f'Refusing to launch: conservative planned cost ${upper:.2f} exceeds 80% of requested budget ${a.budget_usd:.2f}')
    if a.dry_run:
        print(f'Cloud plan: up to {a.cloud_instances} c7g.2xlarge Spot (quota adjusted live); max ${CLOUD_SPOT_MAX}/h/instance; {a.cloud_minutes} min; conservative expense envelope ${upper:.2f}; no AWS calls.')
        print(cloud_unload_sql(candidates,'EXAMPLE-TEMPORARY-BUCKET','results/EXAMPLE',a.cloud_instances));return 0
    check_dependencies();out=a.output_dir or Path(f'cc-cloud-{run_id}');out.mkdir(parents=True,exist_ok=True)
    if any(out.iterdir()):raise ValueError(f'Output directory must be empty: {out}')
    aws=cloud=None;exit_code=0;summary={'term':a.term,'tld':a.tld,'crawl':a.crawl,'database':a.database,'run_id':run_id,'status':'started','mode':f'EC2 Spot (up to {a.cloud_instances} workers)',
        'budget_usd':a.budget_usd,'cloud_deadline_minutes':a.cloud_minutes,'conservative_cost_envelope_usd':round(upper,4),'sql_limit':None if a.all_pages else a.max_pages,'case_sensitive':a.case_sensitive}
    with (out/'matches.jsonl').open('w',encoding='utf8') as hits,(out/'errors.jsonl').open('w',encoding='utf8') as errors:
        try:
            aws=Aws(a,run_id);cloud=CloudController(aws,out,a);summary['spot_quota']=cloud.fit_spot_quota();summary['mode']=f'EC2 Spot ({a.cloud_instances} workers)'
            a.cloud_minutes=cloud_safe_minutes(requested_minutes,a.cloud_instances,a.budget_usd)
            summary['cloud_deadline_minutes']=a.cloud_minutes
            summary['conservative_cost_envelope_usd']=round(cloud_cost_upper(a.cloud_minutes,a.cloud_instances),4)
            LOG.info('Budget-derived worker safety window: %d min; automatic termination armed at launch',a.cloud_minutes)
            cloud.preflight_network();aws.prepare();cloud.save();cloud.prepare_workgroup()
            # Lifecycle safety net for abandoned S3 storage; the normal path deletes the bucket immediately.
            aws.s3.put_bucket_lifecycle_configuration(Bucket=aws.bucket,ExpectedBucketOwner=aws.account,LifecycleConfiguration={'Rules':[{'ID':'cc-hunt-failsafe','Status':'Enabled','Filter':{'Prefix':aws.run_prefix+'/'},'Expiration':{'Days':1},'AbortIncompleteMultipartUpload':{'DaysAfterInitiation':1}}]})
            for label,sql in setup:aws.query(label,sql)
            execution=aws.query('Count all matching index records and compressed bytes',plan)
            with aws.rows(execution) as rows:row=next(rows)
            summary['candidate_pages']=int(row['candidate_pages'])
            summary['compressed_bytes']=int(row['compressed_bytes'])
            summary['compressed_gib']=round(summary['compressed_bytes']/GIB,3)
            cloud.expected_records=summary['candidate_pages']
            summary['target_records']=cloud.expected_records if a.all_pages else min(a.max_pages,cloud.expected_records)
            LOG.info('Coverage target: %d/%d candidate pages, %.3f GiB compressed',summary['target_records'],cloud.expected_records,summary['compressed_gib'])
            if not summary['target_records']:
                LOG.info('No matching candidate records')
            aws.query(f'Export candidate records directly to {a.cloud_instances} gzip JSON shards',cloud_unload_sql(candidates,aws.bucket,aws.run_prefix,a.cloud_instances))
            shards=set()
            for page in aws.s3.get_paginator('list_objects_v2').paginate(Bucket=aws.bucket,Prefix=aws.run_prefix+'/manifest/',ExpectedBucketOwner=aws.account):
                for obj in page.get('Contents',[]):
                    found=re.search(r'/manifest/shard=([0-7])/',obj['Key'])
                    if found and obj['Size']:
                        shard=int(found.group(1))
                        if shard>=a.cloud_instances:raise RuntimeError('Unexpected shard outside selected worker count')
                        shards.add(shard)
            if shards:
                cloud.prepare_workers();cloud.launch(sorted(shards));cloud.monitor(hits,errors)
            elif summary['target_records']:
                raise RuntimeError('Candidate count is nonzero but no manifest shards were produced')
            else:LOG.info('No candidate manifest records; no EC2 instances launched')
        except KeyboardInterrupt:summary.update(status='interrupted',failure='Interrupted by user');exit_code=130
        except Exception as e:summary.update(status='failed',failure=f'{type(e).__name__}: {e}');LOG.error('Cloud run failed: %s',summary['failure']);exit_code=1
        finally:
            with cleanup_guard():
                cleanup={'status':'ok','actions':[],'errors':[]}
                if cloud is not None:
                    try:
                        cloud.stop_instances();cleanup['actions'].append('Terminated and verified run-tagged EC2 Spot instances')
                    except (Exception,KeyboardInterrupt) as e:cleanup['errors'].append(f'Instance termination incomplete: {type(e).__name__}: {e}')
                    try:
                        if aws.prefix_reserved:cloud.harvest(hits,errors)
                    except Exception as e:summary['harvest_error']=str(e);cleanup['errors'].append(f'Final checkpoint harvest failed: {e}')
                    summary.update(cloud.totals());summary['stop_reason']=cloud.stop_reason;summary['instances_started']=len(cloud.instance_ids)
                    summary.update(coverage_metrics(summary))
                    if cloud.launch_at:
                        summary['cloud_elapsed_minutes']=round((time.time()-cloud.launch_at)/60,2)
                        summary['conservative_elapsed_cost_bound_usd']=round(cloud_cost_upper(summary['cloud_elapsed_minutes'],a.cloud_instances),4)
                    try:
                        c=cloud.cleanup();cleanup['actions']+=c['actions'];cleanup['errors']+=c['errors']
                    except (Exception,KeyboardInterrupt) as e:cleanup['errors'].append(f'Cloud cleanup interrupted: {e}')
                if aws is not None and (cloud is None or cloud.terminated):
                    try:
                        c=aws.cleanup();cleanup['actions']+=c.get('actions',[]);cleanup['errors']+=c.get('errors',[])
                        cleanup.update(database=c.get('database'),bucket=c.get('bucket'),run_prefix=c.get('run_prefix'))
                        if c.get('status')=='ok':aws.created_database=False;aws.created_bucket=False;aws.prefix_reserved=False
                    except (Exception,KeyboardInterrupt) as e:cleanup['errors'].append(f'Catalog/S3 cleanup interrupted: {e}')
                elif cloud is not None:cleanup['errors'].append('Catalog and bucket retained until instance termination can be verified')
                if aws is not None:summary['query_stats']=aws.query_stats
                if cloud is not None:
                    try:cloud.save()
                    except Exception as e:cleanup['errors'].append(f'Could not persist cleanup journal: {e}')
                cleanup['status']='incomplete' if cleanup['errors'] else 'ok';summary['cleanup']=cleanup
                summary['complete_for_selected_index_scope']=False
                if summary['status']=='started':
                    done=cloud is not None and cloud.active_shards.issubset({k for k,v in cloud.latest.items() if v.get('done')}) and not cloud.stop_reason
                    complete=done and summary.get('candidate_count_verified',False) and a.all_pages and cleanup['status']=='ok'
                    summary['complete_for_selected_index_scope']=complete;summary['status']='completed' if complete else 'partial'
                    if not complete:
                        exit_code=2
                        if not summary.get('stop_reason') and not summary.get('candidate_count_verified',False):
                            summary['stop_reason']='Full candidate count not verified or record errors remain'
                    else:LOG.info('100%% coverage verified: %d/%d records, zero scan errors',summary['completed'],summary['candidate_pages'])
                if cleanup['status']!='ok' and exit_code==0:exit_code=3
    readable_reports(out,summary)
    print((out/'summary.txt').read_text());print('Local report:',(out/'report.html').resolve())
    if summary['cleanup']['status']!='ok':LOG.error('Some cleanup failed; inspect %s and use --cleanup-state',out/'aws-cleanup-state.json')
    return exit_code



def run(a):
    if a.cloud:return run_cloud(a)
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:16]
    if not a.skip_setup:
        a.database += '_' + uuid.uuid4().hex[:16]
    setup, plan, candidates = build_sql(a)
    if a.dry_run:
        if not a.skip_setup:
            print(f'-- Glue creates unique database {a.database}; default cleanup deletes it')
        for label, sql in ([] if a.skip_setup else setup) + [('Plan' if a.plan_only else 'Candidates', plan if a.plan_only else candidates)]:
            print(f'-- {label}\n{sql};\n')
        return 0
    check_dependencies()
    out = a.output_dir or Path(f'cc-hunt-{run_id}')
    out.mkdir(parents=True, exist_ok=True)
    if any(out.iterdir()):
        raise ValueError(f'Output directory must be empty: {out}')
    aws = None
    summary = {'term': a.term, 'tld': a.tld, 'crawl': a.crawl, 'run_id': run_id,
               'database': a.database, 'sql_limit': None if (a.all_pages or a.plan_only) else a.max_pages,
               'case_sensitive': a.case_sensitive, 'plan_only': a.plan_only, 'status': 'started'}
    exit_code = 0
    try:
        aws = Aws(a, run_id)
        aws.prepare()
        if not a.skip_setup:
            for label, sql in setup:
                aws.query(label, sql)
        if a.plan_only:
            execution = aws.query('Count candidate pages and compressed WARC bytes', plan)
            with aws.rows(execution) as rows:
                row = next(rows)
            result = {'candidate_pages': int(row['candidate_pages']), 'compressed_bytes': int(row['compressed_bytes'])}
            result['compressed_gib'] = round(result['compressed_bytes'] / GIB, 3)
            summary.update(result)
            (out / 'plan.json').write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
            summary['status'] = 'plan_completed'
        else:
            execution = aws.query('Select archived HTML candidate records', candidates)
            hit_file, err_file = out / 'matches.jsonl', out / 'errors.jsonl'
            with aws.rows(execution) as rows, hit_file.open('w', encoding='utf-8') as hits, err_file.open('w', encoding='utf-8') as errors:
                stats = scan_candidates(aws.s3, rows, a, hits, errors)
            summary.update(stats)
            summary['complete_for_selected_index_scope'] = (not stats['byte_budget_reached'] and not stats['interrupted'] and
                stats['errors'] == 0 and (a.all_pages or stats['scheduled'] < a.max_pages))
            summary['planned_compressed_gib'] = round(stats['planned_compressed_bytes'] / GIB, 6)
            summary['status'] = 'completed' if summary['complete_for_selected_index_scope'] else 'partial'
            exit_code = 130 if stats['interrupted'] else (2 if stats['errors'] or stats['byte_budget_reached'] else 0)
    except KeyboardInterrupt:
        summary.update(status='interrupted', failure='Interrupted by user')
        exit_code = 130
    except Exception as exc:
        summary.update(status='failed', failure=f'{type(exc).__name__}: {exc}')
        LOG.error('Run failed: %s', summary['failure'])
        exit_code = 1
    finally:
        with cleanup_guard():
            if aws is not None:
                summary['query_stats'] = aws.query_stats
                try:
                    summary['cleanup'] = aws.cleanup()
                except (Exception, KeyboardInterrupt) as exc:
                    summary['cleanup'] = {'status': 'incomplete', 'errors': [str(exc)], 'database': a.database,
                                          'bucket': aws.bucket, 'run_prefix': aws.run_prefix + '/'}
                if summary['cleanup']['status'] == 'incomplete' and exit_code == 0:
                    exit_code = 3
            else:
                summary['cleanup'] = {'status': 'no_resources_created', 'actions': [], 'errors': []}
            readable_reports(out, summary)
    if aws is not None and a.upload_results:
        try:
            for p in out.iterdir():
                if p.is_file():
                    aws.upload(p)
        except Exception as exc:
            summary['upload_error'] = str(exc)
            readable_reports(out, summary)
            if exit_code == 0:
                exit_code = 4
    print((out / 'summary.txt').read_text(encoding='utf-8'))
    LOG.info('Local report: %s', (out / 'report.html').resolve())
    LOG.info('Local results preserved: %s', out.resolve())
    return exit_code


def cleanup_self_test():
    from types import SimpleNamespace
    from tempfile import TemporaryDirectory

    class FakeS3:
        def __init__(self, versioned=False):
            self.versioned = versioned
            self.keys = {'runs/unique/a.csv': '1', 'runs/unique/a.csv.metadata': '2', 'other/keep.csv': '3'}
            self.deleted = []
            self.bucket_deleted = False
        def get_bucket_versioning(self, **kw):
            assert kw['ExpectedBucketOwner'] == '123456789012'
            return {'Status': 'Enabled'} if self.versioned else {}
        def list_objects_v2(self, **kw):
            return {'Contents': [{'Key': k} for k in self.keys if k.startswith(kw['Prefix'])]}
        def list_object_versions(self, **kw):
            return {'Versions': [{'Key': k, 'VersionId': v} for k,v in self.keys.items() if k.startswith(kw['Prefix'])]}
        def delete_objects(self, **kw):
            for item in kw['Delete']['Objects']:
                assert item['Key'].startswith('runs/unique/')
                if self.versioned:
                    assert item['VersionId'] == self.keys[item['Key']]
                self.deleted.append(item['Key'])
                del self.keys[item['Key']]
            return {}
        def delete_bucket(self, **kw):
            assert not self.keys
            self.bucket_deleted = True
    class FakeGlue:
        def __init__(self): self.deleted = []
        def get_paginator(self, op):
            assert op == 'get_tables'
            return self
        def paginate(self, **kw):
            assert kw['DatabaseName'] == 'owned_unique'
            return [{'TableList': [{'Name': 'cc_url_index'}]}]
        def delete_table(self, **kw): self.deleted.append(('table', kw['Name']))
        def delete_database(self, **kw): self.deleted.append(('db', kw['Name']))
    for versioned in (False, True):
        aws = object.__new__(Aws)
        aws.a = SimpleNamespace(database='owned_unique', table='cc_url_index', keep_aws=False)
        aws.account = '123456789012'
        aws.bucket = 'existing-user-bucket'
        aws.run_prefix = 'runs/unique'
        aws.prefix_reserved = True
        aws.created_database = False
        aws.created_bucket = False
        aws.active_queries = set()
        aws.s3, aws.glue = FakeS3(versioned), FakeGlue()
        result = aws.cleanup()
        assert result['status'] == 'ok' and aws.s3.keys == {'other/keep.csv': '3'}
        assert not aws.s3.bucket_deleted and not aws.glue.deleted
        aws.s3 = FakeS3(versioned)
        del aws.s3.keys['other/keep.csv']
        aws.created_bucket = aws.created_database = True
        assert aws.cleanup()['status'] == 'ok' and aws.s3.bucket_deleted
        assert aws.glue.deleted == [('table', 'cc_url_index'), ('db', 'owned_unique')]
        aws.a.keep_aws = True
        assert aws.cleanup()['status'] == 'kept_by_request'
    # No cleanup if a query could not be cancelled safely.
    aws.a.keep_aws = False
    aws.active_queries = {'qid'}
    def cannot_stop(): raise TimeoutError('test timeout')
    aws.stop_active = cannot_stop
    assert aws.cleanup()['status'] == 'incomplete'
    with TemporaryDirectory() as tmp:
        out = Path(tmp)
        (out/'matches.jsonl').write_text(json.dumps({'domain': '=FORMULA()', 'url':'<script>alert(1)</script>', 'term':'x'})+'\n', encoding='utf-8')
        summary = {'term':'x', 'tld':'tr', 'crawl':['TEST'], 'status':'completed', 'cleanup':{'status':'ok'}}
        readable_reports(out, summary)
        report = (out/'report.html').read_text()
        assert '<script>alert(1)</script>' not in report and '&lt;script&gt;' in report
        assert "'=FORMULA()" in (out/'matches.csv').read_text(encoding='utf-8-sig')
        assert (out/'summary.txt').exists() and summary['local_match_records'] == 1
    print('PASS: mocked cleanup (existing/new/versioned buckets, Glue ownership and query timeout); escaped HTML and CSV reports')


def cloud_self_test():
    import ast, types, base64
    from tempfile import TemporaryDirectory
    assert cloud_cost_upper(60)<3 and cloud_cost_upper(90)>cloud_cost_upper(60)
    a=args_from(['--cloud','--dry-run']);assert a.all_pages and a.budget_usd==5 and a.cloud_minutes is None and a.cloud_instances==4
    assert 180<cloud_safe_minutes(None,4,5)<240
    assert cloud_safe_minutes(180,4,5)==180
    assert cloud_cost_upper(cloud_safe_minutes(None,4,5)+5,4)<=4
    assert coverage_metrics({'candidate_pages':100,'scheduled':100,'completed':100,'errors':0})['candidate_count_verified']
    partial=coverage_metrics({'candidate_pages':100,'scheduled':50,'completed':50,'errors':0})
    assert partial['coverage_percent']==50 and partial['missing_records']==50 and not partial['candidate_count_verified']
    errored=coverage_metrics({'candidate_pages':100,'scheduled':100,'completed':100,'errors':1})
    assert errored['coverage_percent']==99 and not errored['candidate_count_verified']
    assert not coverage_metrics({'candidate_pages':100,'scheduled':101,'completed':101,'errors':0})['candidate_count_verified']
    assert coverage_metrics({'candidate_pages':0,'scheduled':0,'completed':0,'errors':0})['candidate_count_verified']

    try:cloud_safe_minutes(240,4,5)
    except ValueError:pass
    else:raise AssertionError('Unsafe runtime accepted')
    _,_,sql=build_sql(a);unload=cloud_unload_sql(sql,'temp-bucket','results/run')
    assert 'UNLOAD' in unload and 'partitioned_by' in unload and 'shard' in unload and 'LIMIT' not in sql
    a=args_from(['--cloud','--max-pages','100','--dry-run']);assert not a.all_pages and 'LIMIT 100' in build_sql(a)[2]
    ast.parse(CLOUD_WORKER_SOURCE)
    # Execute only pure grouping helper, not the AWS worker itself.
    node=next(x for x in ast.parse(CLOUD_WORKER_SOURCE).body if isinstance(x,ast.FunctionDef) and x.name=='groups')
    scope={};exec(compile(ast.Module(body=[node],type_ignores=[]),'<group-test>','exec'),scope)
    groups=list(scope['groups']([{'warc_filename':'crawl-data/a.warc.gz','warc_record_offset':100,'warc_record_length':20},{'warc_filename':'crawl-data/a.warc.gz','warc_record_offset':200,'warc_record_length':25},{'warc_filename':'crawl-data/a.warc.gz','warc_record_offset':99999,'warc_record_length':20}]))
    assert len(groups)==2 and len(groups[0])==2
    class FakeEC2:
        def __init__(self):self.calls=[]
        def run_instances(self,**kw):self.calls.append(kw);return {'Instances':[{'InstanceId':f'i-{len(self.calls):017d}'}]}
    with TemporaryDirectory() as tmp:
        c=object.__new__(CloudController);c.aws=types.SimpleNamespace(bucket='test',run_prefix='run',account='123456789012');c.a=args_from(['--cloud','--dry-run','--cloud-instances','8','--cloud-minutes','60']);c.run_id='20261220T000000Z-0123456789abcdef';c.out=Path(tmp);c.ec2=FakeEC2();c.instance_ids=[];c.request_ids=[];c.ami='ami-abc';c.subnet={'SubnetId':'subnet-abc'};c.sg='sg-abc';c.profile='temporary';c.root='/dev/xvda';c.save=lambda:None;c.schedule_termination=lambda i,s:None
        c.launch(range(8));assert len(c.ec2.calls)==8
        assert all(k['InstanceMarketOptions']['MarketType']=='spot' and k['InstanceMarketOptions']['SpotOptions']['MaxPrice']=='0.16' and k['InstanceInitiatedShutdownBehavior']=='terminate' and k['BlockDeviceMappings'][0]['Ebs']['DeleteOnTermination'] for k in c.ec2.calls)
        assert all(len(k['UserData'].encode())<16384 and 'shutdown -P +' in k['UserData'] for k in c.ec2.calls)
        assert len({k['ClientToken'] for k in c.ec2.calls})==8
    print('PASS: cloud SQL, budget-derived deadline and coverage verification, 8 mocked Spot launches, price cap, shutdown and EBS flags, WARC grouping')

    # Regression: account has 32 vCPUs of Standard Spot capacity, then existing usage.
    c=object.__new__(CloudController)
    c.quotas=types.SimpleNamespace(get_service_quota=lambda **kw:{'Quota':{'Value':32}})
    class QuotaEC2:
        used=[]
        def get_paginator(self,operation):
            if operation=='describe_instances':
                return types.SimpleNamespace(paginate=lambda **kw:[{'Reservations':[{'Instances':self.used}]}])
            assert operation=='describe_spot_instance_requests'
            return types.SimpleNamespace(paginate=lambda **kw:[{'SpotInstanceRequests':[]}])
        def describe_instance_types(self,**kw):
            return {'InstanceTypes':[{'InstanceType':t,'VCpuInfo':{'DefaultVCpus':8}} for t in kw['InstanceTypes']]}
    c.ec2=QuotaEC2();c.a=args_from(['--cloud','--dry-run','--cloud-instances','8'])
    assert c.fit_spot_quota()['selected_workers']==4
    assert ', 4) AS INTEGER) AS shard' in cloud_unload_sql(sql,'test','run',4)
    assert cloud_cost_upper(60,4)<cloud_cost_upper(60,8)
    c.ec2.used=[{'InstanceId':'i-existing','InstanceType':'c7g.2xlarge'}]
    c.a=args_from(['--cloud','--dry-run'])
    assert c.fit_spot_quota()['selected_workers']==3
    c.a=args_from(['--cloud','--dry-run','--require-cloud-instances'])
    try:c.fit_spot_quota()
    except RuntimeError:pass
    else:raise AssertionError('Strict quota check failed to reject')
    # Regression: checkpoint collection uses gzip in the LOCAL controller process.
    c.aws=types.SimpleNamespace(bucket='test',run_prefix='run',account='123456789012')
    checkpoint={'shard':0,'seq':1,'done':True,'stats':{'scheduled':2,'completed':2,'matches':1,'errors':1},
                'events':[{'type':'match','data':{'url':'https://example.invalid/'}},{'type':'error','data':{'error':'example'}}]}
    data=gzip.compress(json.dumps(checkpoint).encode())
    c.s3=types.SimpleNamespace(
        get_paginator=lambda op:types.SimpleNamespace(paginate=lambda **kw:[{'Contents':[{'Key':'run/progress/test.gz','Size':len(data)}]}]),
        get_object=lambda **kw:{'Body':io.BytesIO(data)})
    c.seen=set();c.latest={};h,e=io.StringIO(),io.StringIO()
    c.harvest(h,e);c.harvest(h,e)
    assert len(h.getvalue().splitlines())==len(e.getvalue().splitlines())==1
    assert c.totals()['completed']==2 and c.totals()['workers_finished']==1
    # Regression: repeated Ctrl-C during cleanup does not interrupt it; old handler restored.
    handler=signal.getsignal(signal.SIGINT)
    with cleanup_guard():
        signal.raise_signal(signal.SIGINT);signal.raise_signal(signal.SIGINT)
    assert signal.getsignal(signal.SIGINT)==handler
    print('PASS: quota-aware shard count, existing Spot usage, strict quota refusal, gzip checkpoint deduplication, repeated Ctrl-C shielding')


def self_test():
    a = args_from(['--dry-run', '--crawl', 'CC-MAIN-2026-51', '--crawl', 'CC-MAIN-2026-47'])
    setup, plan, candidates = build_sql(a)
    assert "url_host_tld = 'tr'" in candidates and 'LIMIT 1000' in candidates
    a2=args_from(['--tld','de','--term','example.invalid','--dry-run'])
    assert "url_host_tld = 'de'" in build_sql(a2)[2]
    sample=athena_terminal_stats('test','mock-query',{'Status':{'State':'CANCELLED'},'Statistics':{'DataScannedInBytes':10*GIB}})
    assert sample['scan_bytes_available'] and sample['bytes_scanned']==10*GIB and sample['approx_athena_usd_at_5_per_tb']>0
    assert not athena_terminal_stats('test','mock-query',{'Status':{'State':'CANCELLED'}})['scan_bytes_available']
    assert 'crawl=CC-MAIN-2026-47/subset=warc/' in setup[-1][1]
    assert 'COUNT(*)' in plan
    a = args_from(['--dry-run', '--all-pages', '--max-archive-gib', '0', '--workers', '2'])
    assert 'LIMIT' not in build_sql(a)[2]
    rows = [{'url': 'https://example.invalid/' + str(i), 'warc_record_length': '10'} for i in range(4)]
    def fake_scan(_s3, row, _term, _case):
        if row['url'].endswith('/2'):
            raise IOError('synthetic failure')
        return row if row['url'].endswith('/1') else None
    h, e = io.StringIO(), io.StringIO()
    stats = scan_candidates(None, rows, a, h, e, scanner=fake_scan)
    assert stats['completed'] == 4 and stats['matches'] == 1 and stats['errors'] == 1
    assert len(h.getvalue().splitlines()) == len(e.getvalue().splitlines()) == 1
    a.max_archive_gib = 15 / GIB
    stats = scan_candidates(None, rows, a, io.StringIO(), io.StringIO(), scanner=fake_scan)
    assert stats['scheduled'] == 1 and stats['byte_budget_reached']
    raw = io.BytesIO(b'url,warc_record_length\nhttps://example.invalid/,10\n')
    with io.TextIOWrapper(io.BufferedReader(StreamingReader(raw)), encoding='utf-8') as stream:
        assert next(csv.DictReader(stream))['warc_record_length'] == '10'
    print('PASS: SQL generation, CSV streaming, bounded scan, hit/error logging, archive byte budget')
    cleanup_self_test()
    cloud_self_test()
    try:
        from warcio.warcwriter import WARCWriter
        from warcio.statusandheaders import StatusAndHeaders
    except ImportError:
        print('SKIP: warcio is not installed, synthetic WARC parsing test unavailable')
        return 0
    payload = b'<html><script src="https://EXAMPLE.INVALID/x.js"></script></html>'
    buf = io.BytesIO()
    writer = WARCWriter(buf, gzip=True)
    headers = StatusAndHeaders('200 OK', [('Content-Type', 'text/html')], protocol='HTTP/1.1')
    record = writer.create_warc_record('https://example.invalid/', 'response', payload=io.BytesIO(payload), http_headers=headers)
    writer.write_record(record)
    assert extract_hit(buf.getvalue(), 'example.invalid')['html_byte_offset'] == payload.lower().index(b'example.invalid')
    assert extract_hit(buf.getvalue(), 'example.invalid', True) is None
    assert extract_hit(buf.getvalue(), 'not-found.invalid') is None
    class FakeS3:
        def get_object(self, **kw):
            data = buf.getvalue()
            assert kw['Range'] == f'bytes=0-{len(data)-1}'
            return {'Body': io.BytesIO(data), 'ContentRange': f'bytes 0-{len(data)-1}/99999',
                    'ContentLength': len(data), 'ResponseMetadata': {'HTTPStatusCode': 206}}
    row = {'url': 'https://example.invalid/', 'warc_filename': 'crawl-data/fake.warc.gz',
           'warc_record_offset': '0', 'warc_record_length': str(len(buf.getvalue()))}
    assert scan_one(FakeS3(), row, 'example.invalid', False)['url'] == row['url']
    print('PASS: gzipped synthetic WARC response, literal case matching, mocked S3 range')
    return 0


def main():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    try:
        if '--cleanup-state' in sys.argv[1:]:
            parser=argparse.ArgumentParser(description='Cleanup an earlier cloud-run journal without launching anything')
            parser.add_argument('--cleanup-state',required=True,type=Path);parser.add_argument('--profile');r=parser.parse_args()
            return recover_cloud_state(r.cleanup_state,r.profile)
        a = args_from()
        def terminate(_signum, _frame):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM, terminate)
        return self_test() if a.self_test else run(a)
    except KeyboardInterrupt:
        LOG.error('Interrupted')
        return 130
    except Exception as exc:
        LOG.error('%s: %s', type(exc).__name__, exc)
        return 1


if __name__ == '__main__':
    sys.exit(main())
