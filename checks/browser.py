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
    page.locator("#content").wait_for(state="visible",timeout=15000)
    page.evaluate("document.fonts.ready")
    recorded=json.loads((ROOT/"docs/result.json").read_bytes())
    assert page.request.get(base+"result.json").json()==recorded
    rows=[[i,100+(i*7919)%49901] for i in range(1,3001)]
    assert hashlib.sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest()==recorded["digest"]
    assert sum(row[1] for row in rows)==recorded["cents"]
    assert recorded["deliveries"]==recorded["unique"]+recorded["suppressed"]
    assert recorded["replays"]>=1
    assert page.get_attribute("#run","href").endswith(recorded["run"])
    assert page.inner_text("#stage")=="Worker killed"
    if preview:
        page.screenshot(path=str(ROOT/"docs/preview.png"))
    page.click("#play")
    page.locator("#stage").filter(has_text="Warm").wait_for(timeout=7000)
    page.click("#toggle")
    assert "Play" in page.inner_text("#play")
    page.click("[data-target=broker]")
    assert "Broker offline" in page.inner_text("#stage")
    page.click("#next")
    assert "Broker restart" in page.inner_text("#stage")
    page.locator("#scrub").press("End")
    assert page.inner_text("#stage")=="Verified"
    assert page.is_disabled("#next")
    for key,failures in [("swap",1),("missing",3),("duplicate",3),("clean",0)]:
        page.select_option("#tamper",key)
        page.wait_for_function("n=>document.querySelectorAll('#checks .bad').length===n",arg=failures,timeout=3000)
        if key=="swap":
            assert "fingerprint caught" in page.inner_text("#verdict")
    for width in [320,375,390,650,760,980,1024,1440]:
        page.set_viewport_size(dict(width=width,height=850))
        assert page.evaluate("document.documentElement.scrollWidth")<=width,width
    page.set_viewport_size(dict(width=390,height=844))
    page.goto(base+"?stage=broker#replay")
    page.locator("#stage").filter(has_text="Broker offline").wait_for(timeout=9000)
    page.click("[data-target=final]")
    assert "3,000 of 3,000" in page.inner_text("#progress")
    page.click("#alternate")
    page.wait_for_url("**/?run=2")
    page.locator("#content").wait_for(state="visible")
    repeat=json.loads((ROOT/"docs/repeat.json").read_bytes())
    assert page.request.get(base+"repeat.json").json()==repeat
    assert page.get_attribute("#run","href").endswith(repeat["run"])
    assert repeat["conflict_rejected"] and repeat["digest"]==recorded["digest"]
    assert repeat["unique"]==recorded["unique"] and repeat["run"]!=recorded["run"]
    assert repeat["suppressed"]==repeat["deliveries"]-repeat["unique"]
    assert repeat["replays"]>=1 and repeat["restored"]>0
    assert not errors,errors
    print("Verified replay, evidence, controls, three negative controls, desktop and mobile")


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
