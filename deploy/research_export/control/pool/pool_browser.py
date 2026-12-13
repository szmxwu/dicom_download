from playwright.sync_api import sync_playwright
from test_independent_scope import web_case
def click(page,name):
    button=page.get_by_role('button',name=name,exact=True)
    button.wait_for(state='visible',timeout=4000)
    assert button.is_enabled()
    x,y=button.evaluate('''btn => {btn.scrollIntoView({block:"center",behavior:"instant"});
        const b=btn.getBoundingClientRect(),x=b.left+b.width/2,y=b.top+b.height/2;
        if(document.elementFromPoint(x,y)!==btn)throw Error("obstructed");
        return [x,y]}''')
    page.mouse.click(x,y)
import json,runpy,time
from test_independent_scope import webfixture
from test_direct_runtime import config
from dicom_adapter import DicomRegisterAdapter
app=webfixture.WebTests('test_no_auth_and_health_never_set_login_cookie')
app.setUp()
cli=runpy.run_path('target217/research-pool')
doc=json.loads(cli['build']('breast_cancer',cli['SITES'],[dict(case_id=format(i,'032x'),accession=f'SYNTHETIC-{i}') for i in (1,2,3)],int(time.time())))
cfg=config(app.root);cfg.update(case_count_budgeting=True,direct_sources=cli['SITES'],target_initial_cohorts=[])
app.store.adapters['dicom_register']=DicomRegisterAdapter(cfg,transport=object())
row=app.store.intake('a'*32,'dicom_register',doc['payload'])
try:
    app.login()
    with sync_playwright() as p:
        browser=p.chromium.launch(executable_path=p.chromium.executable_path,headless=True,args=['--disable-gpu','--disable-background-timer-throttling','--disable-renderer-backgrounding','--disable-backgrounding-occluded-windows','--no-sandbox','--disable-dev-shm-usage'])
        page=browser.new_page(locale='zh-CN')
        page.set_default_timeout(5500)
        errors=[]
        page.on('pageerror',lambda e:errors.append(str(e)[:100]))
        origin='http://127.0.0.1:'+str(app.port)
        k,v=app.cookie.split('=',1)
        page.context.add_cookies([dict(name=k,value=v,url=origin)])
        def runtime(route):
            route.fulfill(json={'status':'READY','projection':{'models':{'state':'PRIMARY_READY','active':'A800'},'manual':{'state':'READY'},'cohorts':[],'incidents':[],'pools':[{'state':'RUNNING','project_id':'breast_cancer','totals':dict(confirmed=1,total=3,failed=0,in_transit=1,retryable=0,unassigned=1)}]}})
        page.route('**/api/runtime',runtime)
        page.goto(origin+'/')
        page.get_by_text('已签收 1 / 3 项',exact=False).first.wait_for()
        page.get_by_text('仅在确认源端读图失败',exact=False).first.wait_for()
        page.locator('article[data-request]').first.wait_for(state='attached')
        click(page,'核对检查号')
        page.get_by_role('dialog').get_by_text('SYNTHETIC-1',exact=True).wait_for()
        assert page.locator('dialog pre').count()==3
        click(page,'关闭')
        page.locator('dialog').wait_for(state='detached')
        assert app.store.show(row['id'])['state']=='PENDING'
        click(page,'批准并自动下载')
        page.get_by_role("button", name="批准并自动下载").wait_for(state="detached")
        assert app.store.show(row['id'])['actor']=='human_web'
        assert not errors,errors
        print('POOL_8789_VIEW_AND_DECIDE=PASS')
        browser.close()
finally:
    app.tearDown()
