"""Audited model refresh. Full inference audit; explicit apply suppresses old pushes."""
import argparse
from collections import Counter
from datetime import datetime,timezone,timedelta
import hashlib
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'src'))


def load_rows(values,ids=None):
    import psycopg
    from psycopg.rows import dict_row
    with psycopg.connect(values['DATABASE_URL'],connect_timeout=8,row_factory=dict_row) as conn:
        conn.execute('SET TRANSACTION READ ONLY')
        now=conn.execute('SELECT transaction_timestamp() AS now').fetchone()['now']
        query='''SELECT s.id AS snapshot_id,s.raw_content_id,s.capture_hash,s.raw_text,
            s.text_kind,s.text_completeness,s.published_at,s.published_at_basis,
            s.captured_at,c.platform,c.canonical_url
            FROM collection.raw_snapshots s JOIN collection.raw_contents c ON c.id=s.raw_content_id'''
        params=()
        if ids is not None:
            query+=' WHERE s.id=ANY(%s::uuid[])';params=(list(ids),)
        rows=conn.execute(query+' ORDER BY s.captured_at,s.id',params).fetchall()
    return rows,now


def audit(values,output,adapter):
    from mooby.worker.source_identity import canonical_post_url
    path=output/'predictions.jsonl'
    if path.exists():
        records=[json.loads(line) for line in path.read_text().splitlines()]
        manifest=json.loads((output/'inference_summary.json').read_text())
        assert hashlib.sha256(path.read_bytes()).hexdigest()==manifest['predictions_sha256']
        return records,manifest
    rows,now=load_rows(values)
    cache={};records=[];counts=Counter()
    staged=output/'predictions.partial.jsonl'
    with staged.open('x') as f:
        for i,row in enumerate(rows,1):
            raw=row['raw_text'];key=raw
            if key not in cache:
                try:cache[key]=adapter.reference.predict(raw)
                except (TypeError,ValueError) as exc:cache[key]={'error':type(exc).__name__}
            result=cache[key]
            try:url=canonical_post_url(row['canonical_url'])
            except ValueError:url=row['canonical_url']
            record={'snapshot_id':str(row['snapshot_id']),'raw_content_id':str(row['raw_content_id']),
                    'source_url':row['canonical_url'],'canonical_source_url':url,
                    'source_text_sha256':hashlib.sha256((raw or '').encode()).hexdigest(),
                    'captured_at':row['captured_at'].isoformat(),
                    'published_at':row['published_at'].isoformat() if row['published_at'] else None,
                    **result}
            f.write(json.dumps(record,ensure_ascii=False)+'\n');records.append(record)
            label='invalid_input' if 'error' in result else result['severity'] or 'not_disruption'
            counts[label]+=1
            if i%1000==0:print(json.dumps({'audited':i,'total':len(rows)}),flush=True)
    os.replace(staged,path)
    summary={'model':adapter.version,'cutoff':now.isoformat(),'snapshots':len(records),
        'unique_source_posts':len({r['canonical_source_url'] for r in records}),
        'distinct_input_texts':len(cache),'labels':dict(counts),
        'predictions_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),
        'artifacts':adapter.artifact_manifest,'training_executed':False,'push_sent_by_refresh':False}
    (output/'inference_summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    print(json.dumps(summary),flush=True)
    return records,summary


def apply(values,output,adapter,records,summary):
    import psycopg
    from psycopg.rows import dict_row
    from psycopg.types.json import Jsonb
    from mooby.db.source_reader import SourceSnapshot,load_station_catalog,load_confirmed_ordered_paths
    from mooby.worker.source_identity import canonical_post_url
    from mooby.worker.processor import process_snapshot,normalize_text,WorkerSettings
    from mooby.worker.embedding import embed_event
    from mooby.worker.queue import claim_batch,finish_attempt
    from mooby.api.publication_policy import SEVERITY_TTL_MINUTES

    assert values.get('MOOBY_APNS_ENABLED')=='0','pause sender before refresh'
    assert not (output/'apply_summary.json').exists(),'refresh already applied'
    by_id={r['snapshot_id']:r for r in records}
    assert len(by_id)==len(records)==summary['snapshots']
    rows,now=load_rows(values,by_id)
    assert len(rows)==len(records)
    latest={}
    for row in rows:
        assert hashlib.sha256((row['raw_text'] or '').encode()).hexdigest()==by_id[str(row['snapshot_id'])]['source_text_sha256']
        try:key=canonical_post_url(row['canonical_url'])
        except ValueError:key=row['canonical_url']
        latest[key]=row
    audit_pipeline='model-audit-'+output.name
    replay_pipeline='model-refresh-'+output.name
    with psycopg.connect(values['DATABASE_URL'],connect_timeout=8,row_factory=dict_row) as conn:
        events=conn.execute('''SELECT DISTINCT ON(v.event_id) v.event_id,v.event_version,
            v.publication_status,v.published_at,e.created_at,s.canonical_url
            FROM nlp.event_versions v JOIN nlp.events e USING(event_id)
            JOIN nlp.event_sources s ON s.event_id=v.event_id AND s.event_version=v.event_version
              AND s.source_snapshot_id=v.source_snapshot_id
            ORDER BY v.event_id,v.event_version DESC''').fetchall()
    (output/'events_before.json').write_text(json.dumps(events,default=str,indent=2)+'\n')
    groups={}
    for event in sorted(events,key=lambda e:(e['created_at'],str(e['event_id']))):
        key=canonical_post_url(event['canonical_url']);groups.setdefault(key,[]).append(event)
    outcomes=Counter();changes=[]
    with psycopg.connect(values['DATABASE_URL'],connect_timeout=8,row_factory=dict_row) as conn:
        with conn.transaction():
            conn.execute('SET LOCAL ROLE mooby_nlp_owner_dev')
            conn.execute("SELECT set_config('mooby.suppress_push','on',true)")
            definition=conn.execute("SELECT pg_get_functiondef('notifications.enqueue_published_event()'::regprocedure) AS body").fetchone()['body']
            assert 'mooby.suppress_push' in definition,'apply migration 021 first'
            # Persist model-only audit for every original snapshot; no event publication here.
            with conn.cursor() as cursor:
                cursor.executemany('''INSERT INTO nlp.processing_queue
                    (source_snapshot_id,pipeline_version,status,attempt_count)
                    VALUES(%s,%s,'succeeded',1)''',[(r['snapshot_id'],audit_pipeline) for r in records])
                cursor.executemany('''INSERT INTO nlp.processing_runs
                    (run_id,source_snapshot_id,pipeline_version,attempt_no,result_status,
                    code_version,rules_version,classifier_model_version,source_digest,
                    started_at,finished_at,result_metadata)
                    VALUES(%s,%s,%s,1,'succeeded','model-refresh-v1','model-only-no-publication',
                           %s,%s,transaction_timestamp(),transaction_timestamp(),%s)''',
                    [(uuid4(),r['snapshot_id'],audit_pipeline,adapter.version,r['source_text_sha256'],
                      Jsonb({'stage':'model_inference_only','historical_replay':True,
                             'prediction':r,'model_artifacts':adapter.artifact_manifest})) for r in records])
            # Withdraw duplicate IDs and old-model positives rejected by the new model.
            for key,group in groups.items():
                row=latest.get(key)
                if row is None:continue
                result=by_id[str(row['snapshot_id'])]
                for i,event in enumerate(group):
                    reason='duplicate_source_url' if i else ('new_model_not_disruption' if result.get('prediction')==0 else None)
                    if reason and event['publication_status']=='published':
                        conn.execute('''UPDATE nlp.event_versions SET publication_status='withdrawn',published_at=NULL
                            WHERE event_id=%s AND event_version=%s''',(event['event_id'],event['event_version']))
                        changes.append({'event_id':str(event['event_id']),'action':'withdrawn','reason':reason})
            # Quarantine all old pending deliveries/outbox. Never replay historical alerts.
            cancelled=conn.execute("UPDATE notifications.deliveries SET status='cancelled',lease_until=NULL,claim_token=NULL WHERE status IN ('pending','sending')").rowcount
            suppressed=conn.execute('UPDATE notifications.outbox SET fanned_out_at=transaction_timestamp() WHERE fanned_out_at IS NULL').rowcount
    with psycopg.connect(values['WORKER_DATABASE_URL'],connect_timeout=8,row_factory=dict_row) as conn:
        catalog=load_station_catalog(conn);conn.commit()
        path_cache={}
        def paths(as_of):
            if as_of not in path_cache:path_cache[as_of]=load_confirmed_ordered_paths(conn,as_of=as_of)
            return path_cache[as_of]
        settings=WorkerSettings.from_env(values)
        candidates=[]
        for key,row in latest.items():
            prediction=by_id[str(row['snapshot_id'])]
            if prediction.get('prediction')!=1:continue
            severity={'heavy':'severe'}.get(prediction['severity'],prediction['severity'])
            recent=(row['published_at'] is not None
                    and now-timedelta(minutes=SEVERITY_TTL_MINUTES[severity])<=row['published_at']<=now)
            if key in groups or recent:candidates.append(row)
        for i,row in enumerate(candidates,1):
            snapshot=SourceSnapshot(**row)
            with conn.transaction():
                conn.execute("SELECT set_config('mooby.suppress_push','on',true)")
                conn.execute('INSERT INTO nlp.processing_queue(source_snapshot_id,pipeline_version) VALUES(%s,%s)',(snapshot.snapshot_id,replay_pipeline))
                item=claim_batch(conn,pipeline_version=replay_pipeline,worker_id='model-refresh',batch_size=1,lease_seconds=900)[0]
                outcome=process_snapshot(snapshot,pipeline_version=replay_pipeline,database_now=now,
                    classifier=adapter,settings=settings,station_catalog=catalog,
                    path_catalog_loader=paths,historical_replay=True)
                embedding=embed_event(normalize_text(snapshot.raw_text)) if outcome.draft_event else None
                finish_attempt(conn,item,worker_id='model-refresh',result_status=outcome.result_status,
                    code_version='model-refresh-v1',rules_version='source-url-v1',
                    source_digest=hashlib.sha256(snapshot.raw_text.encode()).hexdigest(),max_attempts=1,
                    reason_code=outcome.reason_code,result_metadata=outcome.result_metadata,
                    classifier_model_version=adapter.version,draft_event=outcome.draft_event,
                    event_embedding=embedding,embedding_model_version=embedding.model_version if embedding else None,
                    embedding_model_digest=embedding.model_digest if embedding else None)
                outcomes['published_or_updated' if outcome.draft_event else outcome.reason_code or 'no_valid_draft']+=1
            print(json.dumps({'reconciled':i,'total':len(candidates)}),flush=True)
    result={'audited_snapshots':len(records),'audit_pipeline':audit_pipeline,'replay_pipeline':replay_pipeline,
            'withdrawals':changes,'reconciliation':dict(outcomes),'old_deliveries_cancelled':cancelled,
            'old_outbox_suppressed':suppressed,'push_sent_by_refresh':False,'completed_at':datetime.now(timezone.utc).isoformat()}
    (output/'apply_summary.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result),flush=True)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir',type=Path,required=True)
    parser.add_argument('--apply',action='store_true')
    args=parser.parse_args()
    from dotenv import dotenv_values
    from mooby.worker.classifier import ClassifierAdapter
    values=dotenv_values(ROOT/'.env',interpolate=False)
    # Forward local embedding configuration only; never echo credentials.
    if values.get('MOOBY_EMBEDDING_MODEL_DIR'):os.environ['MOOBY_EMBEDDING_MODEL_DIR']=values['MOOBY_EMBEDDING_MODEL_DIR']
    args.output_dir.mkdir(parents=True,exist_ok=True)
    adapter=ClassifierAdapter.load(ROOT/'src/mooby/worker/artifacts/krl_binary_severity_v1')
    assert all(m['status']=='loaded' for m in adapter.artifact_manifest.values())
    records,summary=audit(values,args.output_dir,adapter)
    if args.apply:apply(values,args.output_dir,adapter,records,summary)


if __name__=='__main__':main()
