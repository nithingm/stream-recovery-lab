"""Check the public replay, including independent digest and negative controls."""
import argparse
from functools import partial
import hashlib
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
import json
from pathlib import Path
from threading import Thread
from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
PUBLIC = "https://nithingm.github.io/stream-recovery-lab/"


class Handler(SimpleHTTPRequestHandler):
    def log_message(self,*args):
        pass


def check(browser,base,preview):
    page=browser.new_page(viewport={"width":1376,"height":1000})
    errors=[]
    page.on("pageerror",lambda e:errors.append(str(e)))
    page.on("response",lambda r:errors.append(r.url) if r.status>=400 else None)
    page.goto(base)
    page.set_default_timeout(7500)
    page.wait_for_selector("#replay")
    page.evaluate("document.fonts.ready")
    recorded=json.loads((ROOT/"docs/events.json").read_bytes())
    assert page.request.get(base+"events.json").json()==recorded
    rows=[[i,100+(i*7919)%49901] for i in range(1,3001)]
    assert hashlib.sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest()==recorded["digest"]
    assert sum(row[1] for row in rows)==recorded["cents"]
    receipts=recorded["receipts"]
    assert [[r[1],r[2]] for r in receipts if r[5]]==rows
    assert len(receipts)==recorded["deliveries"]==recorded["unique"]+recorded["suppressed"]
    assert len([m for m in recorded["acknowledged"] if m[1]==1501])==1
    assert [r[4:] for r in receipts if r[1]==1501]==[[False,True],[False,False]]
    assert page.get_attribute("#run","href").endswith(recorded["run"])
    assert "Replay blocked" in page.inner_text("#title")
    assert "$100.81" in page.inner_text("#diff")
    if preview:
        page.screenshot(path=str(ROOT/"docs/preview.png"),full_page=True)
    page.click("#simulate")
    assert "$201.62" in page.inner_text("#diff")
    page.click("#simulate")
    page.click("#kafka")
    assert "1500" in page.inner_text("#caption")
    page.click("#db")
    assert "1 insert" in page.inner_text("#caption")
    page.click("#play")
    page.locator("#title").filter(has_text="Payment posted").wait_for()
    page.locator("#title").filter(has_text="Worker killed").wait_for()
    page.click("#play")
    page.locator("#scrub").press("End")
    assert page.inner_text("#title")=="Ledger verified"
    page.click("#prev")
    assert page.inner_text("#title")=="Queue drained"
    page.click("#next")
    page.click("#browse")
    page.select_option("#filter","replay")
    assert page.locator("#list button").count()==1
    page.select_option("#filter","repeat")
    page.click("#more")
    assert "11–20" in page.inner_text("#page")
    page.fill("#find","3000")
    page.click("#list button")
    assert page.input_value("#payment")=="3000"
    page.fill("#payment","1")
    page.press("#payment","Enter")
    assert "State hit" in page.inner_text("#trail")
    page.click("a[href='#verify']")
    for key,failures in [("swap",1),("missing",3),("duplicate",3),("clean",0),("unguarded",3)]:
        page.click(f"[data-change={key}]")
        page.wait_for_function("n=>document.querySelectorAll('#checks .gold').length===n",arg=failures)
        if key=="swap":
            assert page.locator("#mismatches button").count()==2
    with page.expect_download() as dl:
        page.click("#download")
    issues=json.loads(dl.value.path().read_bytes())
    assert len(issues)==122
    assert sum(i["actual_cents"]-i["expected_cents"] for i in issues)==sum(r[2] for r in receipts if not r[5])
    page.click("#mismatches [data-id='1501']")
    page.wait_for_selector("#replay")
    assert page.input_value("#payment")=="1501"
    page.click("nav a[href='#method']")
    page.click("#corrupt")
    page.locator("#feedback").filter(has_text="Receipt 1502 · payment #1501").wait_for()
    assert "expected $100.81, found $100.82" in page.inner_text("#feedback")
    assert not page.is_visible("#comparison")
    page.click("#fourth")
    page.wait_for_selector("#comparison")
    assert "+1.105s" in page.inner_text("#delta")
    page.click("#activate")
    page.wait_for_selector("#replay")
    assert "7.72 s" in page.inner_text("#summary")
    assert page.get_attribute("#run","href").endswith("48935015432")
    assert "recording=4" in page.url
    page.reload()
    page.wait_for_selector("#replay")
    assert "Run 4" in page.inner_text("#source")
    page.click("nav a[href='#method']")
    def upload(payload):
        page.set_input_files("#file",{"name":"local.json","mimeType":"application/json","buffer":payload})
    def reject(data, reason):
        upload(json.dumps(data).encode())
        page.locator("#feedback.gold").filter(has_text=reason).wait_for()
        assert not page.is_visible("#comparison")
    upload(b"bad data")
    page.locator("#feedback").filter(has_text="Invalid JSON").wait_for()
    reject({**recorded,"version":1},"v2")
    for table,index,column,value,reason in [
        ("acknowledged",11,0,10,"Offset 11"),
        ("receipts",1501,5,True,"duplicate must be blocked"),
        ("receipts",1501,4,True,"Flink state"),
        ("receipts",13,3,-1,"invalid delivery time"),
        ("points",3,"name","changed","Checkpoint"),
    ]:
        copy=json.loads(json.dumps(recorded))
        copy[table][index][column]=value
        reject(copy,reason)
    reject({**recorded,"suppressed":9},"suppressed")
    reject({**recorded,"digest":"fake"},"fingerprint")
    reject({**recorded,"worker_resume_s":0},"Recovery time")
    assert "Run 4" in page.inner_text("#active-run")
    requests=[]
    page.on("request",lambda r:requests.append((r.method,r.url)))
    upload(json.dumps({**recorded,"run":"local"}).encode())
    page.wait_for_selector("#comparison")
    page.click("#activate")
    page.wait_for_selector("#replay")
    assert "Local file" in page.inner_text("#source")
    assert "6.62 s" in page.inner_text("#summary")
    assert not page.get_attribute("#run","href")
    assert page.get_attribute(".raw","href").startswith("blob:")
    page.click("nav a[href='#verify']")
    page.click("[data-change=swap]")
    page.wait_for_selector("#checks .gold")
    assert all(method=="GET" and url==base+"mark.svg" for method,url in requests), requests
    page.click("#reset-source")
    page.wait_for_selector("#active-run",state="hidden")
    assert page.get_attribute("#run","href").endswith(recorded["run"])
    for section in ["method","verify","replay"]:
        page.click(f"nav a[href='#{section}']")
        page.wait_for_selector("#"+section)
        for width in [320,375,390,650,760,980,1024,1440]:
            page.set_viewport_size(dict(width=width,height=850))
            assert page.evaluate("document.documentElement.scrollWidth")<=width,(section,width)
    page.set_viewport_size(dict(width=390,height=844))
    page.goto(base+"?stage=broker#replay")
    page.wait_for_selector("#replay")
    assert page.input_value("#payment")=="2201"
    page.click("#trail button:first-child")
    assert "Offline" in page.inner_text("#kafka")
    assert not errors,errors
    print("Verified raw receipts, interactive replay, node evidence, search, audit, exports and mobile.")


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("--public",action="store_true")
    parser.add_argument("--preview",action="store_true")
    parser.add_argument("--channel")
    args=parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1",0),partial(Handler,directory=str(ROOT/"docs"))) as server, sync_playwright() as pw:
        Thread(target=server.serve_forever,daemon=True).start()
        browser=pw.chromium.launch(channel=args.channel)
        try:
            check(browser,PUBLIC if args.public else f"http://127.0.0.1:{server.server_port}/",args.preview)
        finally:
            browser.close()
            server.shutdown()
