import os, re, time, threading, tempfile, shutil, secrets
from pathlib import Path
from urllib.parse import urlparse, parse_qs, urljoin
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests, img2pdf
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from PIL import Image
from flask import Flask, request, jsonify, send_file, render_template_string, abort

app = Flask(__name__)
app.config['MAX_CONTENT_LENGTH'] = 4096
jobs = {}; lock = threading.Lock(); local = threading.local()
BASE = 'https://www.epaveldas.lt/'
PASSWORD = os.environ.get('APP_PASSWORD', '')

@app.before_request
def auth():
    a = request.authorization
    if not PASSWORD or not a or not secrets.compare_digest(a.password or '', PASSWORD):
        return 'Password required (set APP_PASSWORD on Render).', 401, {'WWW-Authenticate':'Basic realm="Downloader"'}

def session():
    if not hasattr(local,'s'):
        s=requests.Session(); s.headers.update({'User-Agent':'ePaveldas personal archive downloader','Referer':BASE})
        s.mount('https://', HTTPAdapter(max_retries=Retry(total=3,backoff_factor=2,status_forcelist=[429,500,502,503,504],respect_retry_after_header=True)))
        local.s=s
    return local.s

def safe_url(value):
    u=urljoin(BASE,value); p=urlparse(u)
    if p.scheme!='https' or p.hostname not in ('www.epaveldas.lt','epaveldas.lt') or p.username or p.password or p.port not in (None,443):
        raise ValueError('Unexpected image host: '+str(p.hostname))
    return u

def get(url, **kw):
    for _ in range(5):
        r=session().get(safe_url(url),timeout=(15,90),allow_redirects=False,**kw)
        if r.is_redirect:
            url=urljoin(url,r.headers['Location']); r.close(); continue
        r.raise_for_status(); return r
    raise ValueError('Too many redirects')

def run(j, book, workers):
    folder=Path(j['folder']); budget=[0]; size_lock=threading.Lock()
    try:
        with get(BASE+'vepis-api/internal/findById',params={'id':book}) as r:
            urls=list(r.json()['resourcesFull'].keys())
        if not 0<len(urls)<=1000: raise ValueError('Book must contain 1–1000 pages')
        for u in urls: safe_url(u)
        j.update(total=len(urls),state='downloading')
        def page(i,u):
            p=folder/f'{i:05}.img'
            with get(urljoin(BASE,u),stream=True) as r, p.open('wb') as f:
                for chunk in r.iter_content(262144):
                    with size_lock:
                        budget[0]+=len(chunk)
                        if budget[0]>500*1024**2: raise ValueError('Book exceeds 500 MB image limit')
                    f.write(chunk)
            with Image.open(p) as im: im.verify()
            return p
        with ThreadPoolExecutor(max_workers=workers) as pool:
            fs=[pool.submit(page,i,u) for i,u in enumerate(urls)]
            for f in as_completed(fs):
                f.result(); j['done']+=1
        j['state']='creating PDF'
        paths=[str(folder/f'{i:05}.img') for i in range(len(urls))]
        with (folder/'book.pdf').open('wb') as f: img2pdf.convert(paths,outputstream=f)
        for p in paths: Path(p).unlink()
        j.update(state='ready',finished=time.time())
    except Exception as e:
        j.update(state='error',error=str(e),finished=time.time()); shutil.rmtree(folder,ignore_errors=True)

HTML='''<!doctype html><html><meta name="viewport" content="width=device-width, initial-scale=1"><title>ePaveldas PDF</title><style>body{font:17px system-ui;background:#f4f6f8;color:#17212b;margin:0}main{max-width:560px;margin:40px auto;padding:24px;background:white;border-radius:16px}input,select,button{box-sizing:border-box;width:100%;padding:14px;font:inherit;margin:8px 0 18px;border:1px solid #aab4be;border-radius:8px}button{background:#215e54;color:white;border:0}progress{width:100%}a{color:#215e54}#status{overflow-wrap:anywhere}</style><main><h1>ePaveldas PDF</h1><p>Download an archive book in its original page order.</p><form id="form"><label>Book URL<input id="url" type="url" required placeholder="https://www.epaveldas.lt/preview?id=..."></label><label>Parallel downloads<select id="workers"><option>2</option><option selected>4</option><option>8</option></select></label><button id="go">Generate PDF</button></form><progress id="bar" value="0" max="1"></progress><p id="status" role="status"></p><a id="download" hidden>Download PDF</a></main><script>const $=id=>document.getElementById(id);let timer;async function poll(id){try{let r=await fetch('/jobs/'+id);let j=await r.json();if(!r.ok)throw Error(j.error);$('bar').max=j.total||1;$('bar').value=j.done;$('status').textContent=j.state+' — '+j.done+'/'+j.total+(j.error?' — '+j.error:'');if(j.state==='ready'){ $('download').href='/jobs/'+id+'/pdf';$('download').hidden=false;$('go').disabled=false;sessionStorage.removeItem('job');return}if(j.state==='error'){ $('go').disabled=false;sessionStorage.removeItem('job');return}timer=setTimeout(()=>poll(id),2000)}catch(e){$('status').textContent=String(e);$('go').disabled=false;}}$('form').onsubmit=async e=>{e.preventDefault();clearTimeout(timer);$('go').disabled=true;$('download').hidden=true;$('status').textContent='Starting...';try{let r=await fetch('/jobs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url:$('url').value,workers:+$('workers').value})});let j=await r.json();if(!r.ok)throw Error(j.error);sessionStorage.setItem('job',j.id);poll(j.id)}catch(e){$('status').textContent=String(e);$('go').disabled=false}};let old=sessionStorage.getItem('job');if(old){$('go').disabled=true;poll(old)}</script></html>'''

@app.get('/')
def index(): return render_template_string(HTML)

@app.post('/jobs')
def start():
    data=request.get_json(silent=True) or {}; u=urlparse(str(data.get('url','')))
    book=parse_qs(u.query).get('id',[''])[0]
    if u.scheme!='https' or u.hostname not in ('epaveldas.lt','www.epaveldas.lt') or not re.fullmatch(r'\d+/\d+/\d+',book): return jsonify(error='Invalid ePaveldas book URL'),400
    workers=data.get('workers',4)
    if workers not in (2,4,8): return jsonify(error='Invalid worker count'),400
    with lock:
        for k,j in list(jobs.items()):
            if j.get('finished',float('inf'))<time.time()-3600:
                shutil.rmtree(j['folder'],ignore_errors=True); del jobs[k]
        if any(j['state'] not in ('ready','error') for j in jobs.values()): return jsonify(error='Another book is being processed'),409
        if len(jobs)>=3: return jsonify(error='Storage limit reached; retry after an hour'),429
        k=secrets.token_urlsafe(18); j=dict(folder=tempfile.mkdtemp(prefix='epaveldas-'),state='starting',done=0,total=0,book=book); jobs[k]=j
        threading.Thread(target=run,args=(j,book,workers),daemon=True).start()
    return jsonify(id=k),202

@app.get('/jobs/<k>')
def status(k):
    j=jobs.get(k)
    if not j: return jsonify(error='Job expired or server restarted'),404
    return jsonify({key:j[key] for key in ('state','done','total','error') if key in j})

@app.get('/jobs/<k>/pdf')
def pdf(k):
    j=jobs.get(k)
    if not j or j['state']!='ready': abort(404)
    return send_file(Path(j['folder'])/'book.pdf',as_attachment=True,download_name='epaveldas_'+j['book'].replace('/','_')+'.pdf')
