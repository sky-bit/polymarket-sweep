import subprocess, json, datetime, time, os, sys
ADDR='0x13f0bcec1e2e60ec9acc3bee4d2da2fe9694a50f'
START=datetime.datetime(2026,3,24,tzinfo=datetime.UTC)
END=datetime.datetime(2026,8,4,tzinfo=datetime.UTC)
def fetch(url, retries=3):
    for i in range(retries):
        try:
            r=subprocess.run(['curl','-s','--max-time','60',url],capture_output=True,text=True,timeout=70)
            return json.loads(r.stdout)
        except Exception as e:
            print('  retry',i,e,file=sys.stderr); time.sleep(2)
    return None
done=0; errs=[]
for day in range((END-START).days):
    d0=START+datetime.timedelta(days=day); d1=d0+datetime.timedelta(days=1)
    s=int(d0.timestamp()); e=int(d1.timestamp())-1
    key=d0.strftime('%Y-%m-%d')
    fp=f'act_full/{key}.json'
    if os.path.exists(fp) and os.path.getsize(fp)>2: continue
    rows=[]; off=0
    while True:
        url=f'https://data-api.polymarket.com/activity?user={ADDR}&start={s}&end={e}&limit=500&offset={off}&sortBy=timestamp&sortDirection=asc'
        d=fetch(url)
        if not isinstance(d,list) or len(d)==0: break
        rows+=d
        if len(d)<500: break
        off+=500; time.sleep(0.25)
    json.dump(rows, open(fp,'w'))
    trades=sum(1 for r in rows if r.get('type')=='TRADE')
    print(f'{key}: rows={len(rows)} trades={trades}', flush=True)
    done+=1
    if not rows: errs.append(key)
    time.sleep(0.3)
print(f'DONE days={done} errors={len(errs)}', flush=True)
