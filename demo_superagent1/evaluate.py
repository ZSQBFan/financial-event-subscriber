"""Read-only evidence snapshot; run after a live phase, never provide expectations to models."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from .db import Database


def snapshot(path: str) -> dict:
    db=Database(path)
    try:
        tables=('messages','tags','tag_proposals','tickets','ticket_evidence','message_tags','worker_decisions','model_runs','query_audit','handoffs','handoff_receipts')
        data={'db':str(Path(path).resolve()),'counts':{t:db.one(f'SELECT count(*) FROM {t}')[0] for t in tables}}
        data['messages']=[{**dict(r),'tags':[dict(t) for t in db.all('SELECT tag_name,source,quote,decision_id FROM message_tags WHERE message_id=?',(r['id'],))]} for r in db.all('SELECT id,status FROM messages ORDER BY id')]
        data['tags']=[dict(r) for r in db.all('SELECT name,kind,aliases_json,one_liner,scope_hint FROM tags ORDER BY name')]
        data['tickets']=[{**dict(r),'evidence':[dict(e) for e in db.all('SELECT message_id,proposal_id,quote FROM ticket_evidence WHERE ticket_id=?',(r['id'],))]} for r in db.all('SELECT id,proposed_name,kind,status,research_body,decision_json FROM tickets ORDER BY created_at')]
        data['plans']=[{**dict(r),'input':json.loads(r['input_json']),'output':json.loads(r['output_json'])} for r in db.all("SELECT id,message_id,input_json,output_json FROM query_audit WHERE operation='proposal_plan' ORDER BY created_at")]
        for p in data['plans']: p.pop('input_json');p.pop('output_json')
        data['model_runs']=[];totals={'input_tokens':0,'output_tokens':0,'total_tokens':0,'cached_tokens':0,'elapsed_ms':0}
        for r in db.all('SELECT * FROM model_runs ORDER BY created_at'):
            usage=json.loads(r['usage_json'] or '{}'); context=json.loads(r['prompt_text']) if r['mode']=='live' else {}
            item={k:r[k] for k in ('id','role','mode','model','params_json','elapsed_ms','error')}
            response=json.loads(r['response_json'] or '{}')
            item.update(usage=usage,index_size=len(context.get('context',{}).get('full_tag_index',[])),returned_model=(response.get('raw') or {}).get('model'))
            data['model_runs'].append(item)
            for k in ('input_tokens','output_tokens','total_tokens'): totals[k]+=usage.get(k,0)
            totals['cached_tokens']+=usage.get('input_tokens_details',{}).get('cached_tokens',0);totals['elapsed_ms']+=r['elapsed_ms']
        data['usage']=totals
        data['query_counts']={r['operation']:r['n'] for r in db.all('SELECT operation,count(*) n FROM query_audit GROUP BY operation')}
        expected=json.loads(Path(__file__).with_name('testdata').joinpath('examples', 'terra-expected.json').read_text())['expected']
        tag_lookup={r['name']:[r['name'],*json.loads(r['aliases_json'])] for r in db.all('SELECT name,aliases_json FROM tags')}
        coverage=[];bad_quotes=[]
        for message in data['messages']:
            raw=json.loads(db.one('SELECT raw_json FROM messages WHERE id=?',(message['id'],))[0])
            anchors=[anchor for t in message['tags'] for anchor in tag_lookup[t['tag_name']]]
            for term in expected[message['id']]: coverage.append({'message_id':message['id'],'expected':term,'hit':any(term == a for a in anchors)})
            for tag in message['tags']:
                if not any(tag['quote'] in raw.get(f,'') for f in ('title','body')) or not any(a in tag['quote'] for a in tag_lookup[tag['tag_name']]): bad_quotes.append({'message_id':message['id'],**tag})
        data['literal_dimension_coverage']=coverage;data['bad_quotes']=bad_quotes
        data['handoffs']=[dict(r) for r in db.all('SELECT message_id,event_id,revision,status FROM handoffs ORDER BY message_id,revision')]
        return data
    finally: db.close()


def main():
    parser=argparse.ArgumentParser();parser.add_argument('db');parser.add_argument('output');args=parser.parse_args()
    data=snapshot(args.db);Path(args.output).write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({'output':args.output,'counts':data['counts'],'usage':data['usage'],'coverage_hits':sum(x['hit'] for x in data['literal_dimension_coverage']),'coverage_total':len(data['literal_dimension_coverage']),'bad_quotes':len(data['bad_quotes'])},ensure_ascii=False))

if __name__=='__main__': main()
