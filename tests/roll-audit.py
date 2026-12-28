"""Check saved browser evidence and render per-step counts, never message data."""
import json
from pathlib import Path
import sys

path=Path(sys.argv[1] if len(sys.argv)>1 else "reports/evidence/rolling/steps.jsonl")
cases={"up":"升级","down":"回退","mixed":"混跑","combined":"通知限流","raise":"提高 F",
       "lower":"降低 F","window":"窗口拦截","legacy":"旧版误入",
       "incompatible":"最低版本不符","unready":"未就绪","partial":"部分连通"}
actions={"install":"替换","undo":"反向","replace":"误换"}
print("""# 浏览器逐步对账

每行统计本步新增的确认，首步包含开场两条。停写估计取协议端第一次被拒或未答到下一次新尝试获确认，各段去重后求和。最长间隔为该步相邻协议确认的最大时间差，含发信间隔。未答为单次超时或断开，同号重试后可能已确认。单位为毫秒。混跑第二个群单列在正文。失败样本另列，不用缺失的时间推断恢复。

| 情形 | 操作 | 耗时 | 新确认 | 拒绝 | 未答 | 停写估计 | 最长间隔 | 最终未知 | 未恢复 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |""")
last={}
for r in sorted(map(json.loads,path.read_text().splitlines()),key=lambda r:r["started"]):
    key=(r["scenario"],r["round"])
    label=cases[key[0]]+" "+key[1]
    if not r.get("ok"):
        fields=(label,"中止",r["ms"],"未核定",r["rejected"],len(r["unanswered"]),r["unwritableMs"],
                r["maxGap"],"未核定",r["unrecovered"])
        print("| "+" | ".join(map(str,fields))+" |")
        continue
    sql=r["sql"]
    n=sql["accepted"]
    assert n==sql["rows"]==r["historical"] and not any(
        sql[k] for k in ("missing","duplicates","mismatch","unknown"))
    assert r["baseline"]==r["snapshot"] and not r["unrecovered"]
    assert len(r["dom"])==2 and all(d["shown"]==n and not (d["bad"] or d["missing"] or d["duplicates"]) for d in r["dom"])
    prev=last.get(key)
    if prev and prev[0]==r["baseline"]:
        old=prev[1]
    else:
        old=0
    newly=n-old
    assert newly==len(r["acks"])+sum(len(p["acks"]) for p in r["web"])+(0 if old else 2)
    last[key]=(r["baseline"],n)
    change=next((e for e in r["events"] if e.get("event") in actions),None)
    action="停留" if not change else actions[change["event"]]+" "+str(change.get("step",change.get("slot")))
    if r["step"]=="hold":
        second=r["second"]
        assert r["held"]>=300000 and len(second["pages"])==len(second["dom"])==2
        assert second["accepted"]==second["rows"]==len(second["acks"])
        assert not any(second[k] for k in ("missing","duplicates","mismatch","unknown"))
        assert all(d["shown"]==second["rows"] and not (d["bad"] or d["missing"] or d["duplicates"]) for d in second["dom"])
        assert sorted(s for t,a,s in second["acks"] if a)==list(range(1,second["rows"]+1))
        assert len(r["faults"])==4
        for f,(i,op) in zip(r["faults"],[(0,"delete"),(2,"delete"),(0,"kill"),(2,"kill")]):
            assert f[0]["mode"]==op and f[0]["target"]==f"tinode-{i}-0"
            assert f[-1]["event"]=="done" and (f[-1]["uidChanged"] if op=="delete" else f[-1]["exit"]==137)
        for j in range(10):
            assert r["owners"][j]==["tinode-"+str((j%2)*2)]*3
    if r["scenario"]=="combined":
        opt=r["optional"]
        assert opt["outbox"]==[1,1,1] and opt["deliveries"]==opt["acceptedTasks"]==1
        quota=opt["quota"]
        assert quota["edges"]==[0,1,2] and quota["rows"]==quota["ok"]<=30+quota["elapsed"]//100
        assert quota["ok"]+quota["reject"]==90 and quota["reject"]>0
    if r["scenario"]=="partial":
        action="跨窗口"
        samples=[e for e in r["events"] if e.get("event")=="partial"]
        assert len(samples)==22 and max(e["claims"] for e in samples)<=1
        for e in samples:
            assert e["wires"]==[1,0,1,2,0,2]
            assert e["claims"]==sum(w and o==f"tinode-{i}" for i,(w,o) in
                                     enumerate(zip(e["writable"],e["owners"],strict=True)))
        last_sample=samples[-1]
        if "outcome" in last_sample:
            result=[e["outcome"] for e in r["events"] if e["event"]=="partial-result"]
            assert result==[last_sample["outcome"]] and any(e["event"]=="regrouped" for e in r["events"])
            assert all(n["Members"]==3 and n["Writable"] and n["Release"]["Floor"]==1 for n in r["nodes"])
            action+=" "+result[0]
    assert all(b is not None for a,b in r["refusedWindows"])
    assert sum(b-a for a,b in r["refusedWindows"])==r["unwritableMs"]
    fields=(label,action,r["ms"],newly,r["rejected"],len(r["unanswered"]),r["unwritableMs"],r["maxGap"],sql["unknown"],r["unrecovered"])
    print("| "+" | ".join(map(str,fields))+" |")
