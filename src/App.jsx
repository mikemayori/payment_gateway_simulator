import { useState, useEffect, useCallback, useRef, useMemo } from "react";

// ============================================================================
// RFC-001: AI-Augmented Multi-Rail Payment Gateway Simulator
// ============================================================================
// Full simulation: batches, reprocessing, reconciliation, deposit sweeps,
// chaos engineering, feature flags, KEDA autoscaling, message-driven arch.
// ============================================================================

// --- FLAGSMITH ---
const createFlagsmith = () => {
    const defaults = {
        "rail.solana.enabled": true, "rail.evm.enabled": true,
        "rail.bitcoin.enabled": true, "rail.ach.enabled": true,
        "ai.risk_scoring.enabled": false, "ai.anomaly_detection.enabled": false,
        "payout.new_flow.enabled": false, "deposit.auto_sweep.enabled": true,
        "reprocessing.auto.enabled": true, "notification.webhook.enabled": true,
        "killswitch.all_payments": false, "killswitch.all_payouts": false,
        "rollout.solana_priority_fees": false, "batch.parallel.enabled": true,
        "reconciliation.auto_fix.enabled": false,
    };
    let flags = { ...defaults }; let listeners = [];
    return {
        get: (k) => flags[k] ?? false, set: (k, v) => { flags[k] = v; listeners.forEach(fn => fn()); },
        getAll: () => ({ ...flags }),
        reset: () => { flags = { ...defaults }; listeners.forEach(fn => fn()); },
        onChange: (fn) => { listeners.push(fn); return () => { listeners = listeners.filter(l => l !== fn); }; },
        defaults,
    };
};

// --- RABBITMQ ---
const createRabbitMQ = () => {
    let queues = { "tx.build":[],"tx.simulate":[],"tx.submit":[],"tx.status":[], "deposit.watch":[],"payout.execute":[],"quote.refresh":[], "notify.webhook":[],"reprocess.run":[],"reconcile.run":[], "batch.process":[],"deposit.sweep":[] };
    let exchanges = { "payments.commands":[],"payments.events":[],"rail.commands":[],"rail.events":[],"payments.retries":[],"payments.dlq":[] };
    let bindings = {}; let messageLog = []; let messageId = 0;
    return {
        publish: (ex, rk, msg) => {
            const env = { id: ++messageId, exchange: ex, routingKey: rk,
                correlation_id: msg.correlation_id || `c-${Date.now()}-${Math.random().toString(36).slice(2,6)}`,
                causation_id: msg.causation_id||null, attempt: msg.attempt||1, payload: msg, timestamp: Date.now() };
            if (exchanges[ex]) exchanges[ex].push(env);
            (bindings[`${ex}:${rk}`]||bindings[`${ex}:*`]||[]).forEach(q => { if (queues[q]) queues[q].push(env); });
            messageLog.push({ ...env, direction: "published" }); return env;
        },
        processQueue: (q) => {
            if (!queues[q]?.length) return null;
            const m = queues[q].shift(); messageLog.push({ ...m, direction: "consumed", queue: q }); return m;
        },
        bind: (ex, rk, q) => { const k = `${ex}:${rk}`; if (!bindings[k]) bindings[k] = []; bindings[k].push(q); },
        getQueueDepths: () => Object.fromEntries(Object.entries(queues).map(([k,v]) => [k, v.length])),
        getMessageLog: () => [...messageLog].slice(-250),
        toDLQ: (msg) => {
            const d = { ...msg, dlq_reason: msg.payload?.error||"max_retries", dlq_at: Date.now() };
            queues["payments.dlq"]=queues["payments.dlq"]||[]; queues["payments.dlq"].push(d);
            messageLog.push({ ...d, direction: "dlq" });
        },
        retry: (msg) => {
            const r = { ...msg, attempt: (msg.attempt||1)+1 };
            exchanges["payments.retries"].push(r);
            (bindings[`payments.retries:${msg.routingKey}`]||bindings[`payments.retries:*`]||[]).forEach(q => { if (queues[q]) queues[q].push(r); });
            messageLog.push({ ...r, direction: "retry" });
        },
        getDLQ: () => [...(queues["payments.dlq"]||[])],
        clearDLQ: () => { const c = (queues["payments.dlq"]||[]).length; queues["payments.dlq"]=[]; return c; },
        // Re-route DLQ messages back to origin queue for reprocessing
        reprocessDLQ: (count) => {
            const dlq = queues["payments.dlq"]||[];
            const toReprocess = dlq.splice(0, Math.min(count, dlq.length));
            let routed = 0;
            toReprocess.forEach(m => {
                const origRk = m.routingKey || "payment.create";
                const target = origRk.includes("payment") ? "tx.build" : origRk.includes("payout") ? "payout.execute" : "tx.build";
                const reMsg = { ...m, attempt: 1, payload: { ...m.payload, _reprocessed: true, error: undefined } };
                if (queues[target]) { queues[target].push(reMsg); routed++; }
                messageLog.push({ ...reMsg, direction: "reprocessed", queue: target });
            });
            return { total: toReprocess.length, routed };
        },
        injectPoison: (q, n) => { for (let i = 0; i < n; i++) { const p = { id: ++messageId, exchange:"chaos",routingKey:"poison",correlation_id:`poison-${Date.now()}`,attempt:1,timestamp:Date.now(),payload:{_poison:true,error:"poison"},_poison:true}; if(queues[q])queues[q].push(p); messageLog.push({...p,direction:"poison",queue:q}); }},
        duplicateMessages: (q, n) => { const qu=queues[q]; if(!qu?.length)return 0; let d=0; for(let i=0;i<n&&qu.length>0;i++){const o=qu[Math.floor(Math.random()*qu.length)];qu.push({...o,id:++messageId,_duplicate:true});d++;} return d; },
        drainQueue: (q, pct) => { const qu=queues[q]; if(!qu)return 0; const n=Math.ceil(qu.length*pct); return qu.splice(0,n).length; },
        queues, exchanges,
    };
};

// --- KEDA ---
const createKEDA = (rmq) => {
    const wc = {
        "tx.build":{min:1,max:10,threshold:5,current:1,label:"Tx Build"},
        "tx.submit":{min:1,max:10,threshold:3,current:1,label:"Tx Submit"},
        "tx.status":{min:1,max:20,threshold:10,current:1,label:"Tx Status"},
        "deposit.watch":{min:1,max:5,threshold:5,current:1,label:"Deposit"},
        "payout.execute":{min:1,max:8,threshold:3,current:1,label:"Payout"},
        "reconcile.run":{min:1,max:3,threshold:5,current:1,label:"Reconcile"},
        "notify.webhook":{min:1,max:5,threshold:5,current:1,label:"Notify"},
        "reprocess.run":{min:0,max:3,threshold:2,current:0,label:"Reprocess"},
        "batch.process":{min:0,max:5,threshold:3,current:0,label:"Batch"},
        "deposit.sweep":{min:0,max:3,threshold:2,current:0,label:"Sweep"},
    };
    return {
        scale: () => {
            const d = rmq.getQueueDepths(); const ev = [];
            Object.entries(wc).forEach(([q, c]) => {
                const depth = d[q]||0; const want = Math.min(c.max, Math.max(c.min, Math.ceil(depth/c.threshold)));
                if (want !== c.current) { ev.push({queue:q,from:c.current,to:want,depth}); c.current=want; }
            }); return ev;
        },
        getWorkers: () => Object.fromEntries(Object.entries(wc).map(([k,v]) => [k,{...v}])),
        killWorkers: (q,n) => { const c=wc[q]; if(!c)return 0; const k=Math.min(n,c.current); c.current=Math.max(0,c.current-k); return k; },
        workerClasses: wc,
    };
};

// --- REDIS / POSTGRES / OBSERVABILITY ---
const createRedis = () => {
    let s={}; let ok=true;
    return { set:(k,v,t)=>{if(!ok)return;s[k]={v,exp:t?Date.now()+t*1000:null};}, get:(k)=>{if(!ok)return null;const e=s[k];if(!e)return null;if(e.exp&&Date.now()>e.exp){delete s[k];return null;}return e.v;}, flush:()=>{s={};}, setAvailable:v=>{ok=v;}, isAvailable:()=>ok };
};
const createPostgres = () => {
    let t = { payments:{}, payouts:{}, deposits:{}, ledger_entries:[], batches:{}, reprocess_runs:[], reconcile_runs:[] }; let ok=true;
    return {
        insert:(tb,id,d)=>{if(!ok)return;if(t[tb]){if(Array.isArray(t[tb]))t[tb].push({id,...d});else t[tb][id]={id,...d,created_at:Date.now(),updated_at:Date.now()};}},
        update:(tb,id,d)=>{if(!ok||!t[tb]?.[id])return;t[tb][id]={...t[tb][id],...d,updated_at:Date.now()};},
        get:(tb,id)=>ok?t[tb]?.[id]||null:null,
        getAll:(tb)=>ok?(Array.isArray(t[tb])?[...t[tb]]:Object.values(t[tb]||{})):[],
        setAvailable:v=>{ok=v;}, isAvailable:()=>ok, setLatency:()=>{}, tables:t,
    };
};
const createObservability = () => {
    let m=[]; return { metric:(n,v,t={})=>{m.push({name:n,value:v,tags:t,ts:Date.now()});}, error:(c,e)=>{m.push({name:"error",value:1,tags:{corr:c,err:e},ts:Date.now()});}, getMetrics:()=>[...m].slice(-100) };
};

// --- CHAOS ENGINE ---
const EXPERIMENTS = [
    {id:"redis_outage",name:"Redis Outage",cat:"infra",icon:"\u{1F534}",desc:"Cache unavailable",sev:"high"},
    {id:"postgres_outage",name:"Postgres Down",cat:"infra",icon:"\u{1F5C4}\uFE0F",desc:"DB unreachable",sev:"critical"},
    {id:"rmq_partition",name:"RMQ Partition",cat:"network",icon:"\u{1F50C}",desc:"Consumers blocked",sev:"high"},
    {id:"message_corruption",name:"Poison Pills",cat:"network",icon:"\u{1F4E6}",desc:"Malformed messages",sev:"medium"},
    {id:"message_duplication",name:"Msg Duplication",cat:"network",icon:"\u{1F46F}",desc:"Test idempotency",sev:"medium"},
    {id:"message_loss",name:"Msg Loss",cat:"network",icon:"\u{1F573}\uFE0F",desc:"30% dropped",sev:"high"},
    {id:"rail_timeout",name:"Rail Timeout",cat:"rail",icon:"\u23F1\uFE0F",desc:"85% fail rate",sev:"high"},
    {id:"rail_byzantine",name:"Byzantine Rail",cat:"rail",icon:"\u{1F3AD}",desc:"Confirm then revert",sev:"critical"},
    {id:"single_rail_down",name:"Rail Outage",cat:"rail",icon:"\u{1F6A7}",desc:"One rail offline",sev:"medium"},
    {id:"worker_crash",name:"Pod Crash",cat:"compute",icon:"\u{1F4A5}",desc:"Workers killed",sev:"medium"},
    {id:"traffic_spike",name:"10x Spike",cat:"load",icon:"\u{1F4C8}",desc:"Flood all queues",sev:"high"},
    {id:"cascading_failure",name:"Cascade",cat:"load",icon:"\u{1F30A}",desc:"Redis+traffic+fails",sev:"critical"},
    {id:"ledger_corruption",name:"Ledger Dup",cat:"data",icon:"\u{1F4D2}",desc:"Double posting",sev:"high"},
];
const PRESETS = [
    {id:"basic",name:"Game Day: Basic",exps:["redis_outage","single_rail_down","worker_crash"]},
    {id:"advanced",name:"Game Day: Full",exps:["cascading_failure","rail_byzantine","message_duplication"]},
    {id:"network",name:"Network Chaos",exps:["rmq_partition","message_corruption","message_loss"]},
];
const createChaosEngine = () => {
    let active={}; let history=[];
    return {
        start:(id,dur=30000,cfg={})=>{const e=EXPERIMENTS.find(x=>x.id===id);if(!e)return;active[id]={experiment:e,startedAt:Date.now(),duration:dur,config:cfg};},
        stop:(id)=>{if(active[id]){history.push({...active[id],stoppedAt:Date.now()});delete active[id];}},
        getActive:()=>({...active}), getHistory:()=>[...history],
        stopAll:()=>{Object.keys(active).forEach(id=>{history.push({...active[id],stoppedAt:Date.now()});});active={};},
        tick:()=>{const now=Date.now();const exp=[];Object.entries(active).forEach(([id,e])=>{if(e.duration>0&&now-e.startedAt>e.duration)exp.push(id);});exp.forEach(id=>{history.push({...active[id],stoppedAt:now,auto:true});delete active[id];});return exp;},
    };
};

// --- BATCH SERVICE (RFC-001: Batch processing for payments, deposits, payouts) ---
const createBatchService = (pg, obs) => {
    let batchId = 0;
    return {
        create: (type, items, metadata = {}) => {
            const id = `batch_${++batchId}_${Date.now().toString(36)}`;
            const batch = { id, type, status: "Created", total: items.length, processed: 0, succeeded: 0, failed: 0, items, metadata, created_at: Date.now(), started_at: null, completed_at: null, history: [{ status: "Created", at: Date.now() }] };
            pg.insert("batches", id, batch);
            obs.metric("batch.created", 1, { type, size: items.length });
            return batch;
        },
        start: (id) => {
            const b = pg.get("batches", id); if (!b) return null;
            const u = { ...b, status: "Processing", started_at: Date.now(), history: [...b.history, { status: "Processing", at: Date.now() }] };
            pg.update("batches", id, u); return u;
        },
        recordResult: (id, success) => {
            const b = pg.get("batches", id); if (!b) return null;
            const u = { ...b, processed: b.processed + 1, succeeded: b.succeeded + (success ? 1 : 0), failed: b.failed + (success ? 0 : 1) };
            if (u.processed >= u.total) {
                u.status = u.failed === 0 ? "Completed" : u.succeeded === 0 ? "Failed" : "PartialSuccess";
                u.completed_at = Date.now();
                u.history = [...u.history, { status: u.status, at: Date.now() }];
            }
            pg.update("batches", id, u); return u;
        },
        get: (id) => pg.get("batches", id),
        list: () => pg.getAll("batches"),
    };
};

// --- REPROCESSING ORCHESTRATOR (RFC-001 §3: Reprocessing Orchestrator) ---
const createReprocessingService = (pg) => {
    let runId = 0;
    return {
        createRun: (source, count, results) => {
            const run = { id: `repr_${++runId}`, source, count, results, created_at: Date.now() };
            pg.insert("reprocess_runs", run.id, run);
            return run;
        },
        list: () => pg.getAll("reprocess_runs"),
    };
};

// --- RECONCILIATION ENGINE (RFC-001 §4: Reconciliation worker) ---
const createReconciliationService = (pg, obs) => {
    let runId = 0;
    return {
        run: (payments, ledgerEntries) => {
            const id = `recon_${++runId}`;
            const settled = payments.filter(p => p.status === "Succeeded");
            const ledgerByPayment = {};
            ledgerEntries.filter(e => e.type === "payment_settled").forEach(e => { ledgerByPayment[e.payment_id] = (ledgerByPayment[e.payment_id] || 0) + 1; });

            const missingLedger = []; // payment succeeded but no ledger entry
            const doublePosts = []; // multiple ledger entries for same payment
            const orphanLedger = []; // ledger entry but payment not succeeded
            const amountMismatches = [];

            settled.forEach(p => {
                const count = ledgerByPayment[p.id] || 0;
                if (count === 0) missingLedger.push(p.id);
                else if (count > 1) doublePosts.push({ payment_id: p.id, count });
            });

            // Check for orphan ledger entries
            const settledIds = new Set(settled.map(p => p.id));
            ledgerEntries.filter(e => e.type === "payment_settled" && !settledIds.has(e.payment_id)).forEach(e => orphanLedger.push(e.payment_id));

            // Check for amount mismatches
            settled.forEach(p => {
                const ledgerEntry = ledgerEntries.find(e => e.type === "payment_settled" && e.payment_id === p.id);
                if (ledgerEntry && Math.abs(ledgerEntry.amount - p.amount) > 0.01) {
                    amountMismatches.push({ payment_id: p.id, expected: p.amount, actual: ledgerEntry.amount });
                }
            });

            const result = {
                id, status: (missingLedger.length + doublePosts.length + orphanLedger.length + amountMismatches.length) === 0 ? "Clean" : "Discrepancies",
                total_payments: payments.length, settled_count: settled.length,
                issues: { missing_ledger: missingLedger, double_posts: doublePosts, orphan_ledger: orphanLedger, amount_mismatches: amountMismatches },
                issue_count: missingLedger.length + doublePosts.length + orphanLedger.length + amountMismatches.length,
                created_at: Date.now(),
            };
            pg.insert("reconcile_runs", id, result);
            obs.metric("reconciliation.run", 1, { status: result.status, issues: result.issue_count });
            return result;
        },
        list: () => pg.getAll("reconcile_runs"),
    };
};

// --- DOMAIN SERVICES ---
const createPaymentService = (pg, redis, obs) => ({
    create: (d) => {
        const id = `pay_${Date.now()}_${Math.random().toString(36).slice(2,7)}`;
        const p = { id, status: "Created", merchant_id: d.merchant_id, amount: d.amount, currency: d.currency, rail: d.rail, batch_id: d.batch_id||null, metadata: d.metadata||{}, attempts: 0, history: [{ status: "Created", at: Date.now() }] };
        pg.insert("payments", id, p); redis.set(`p:${id}`, p, 3600); obs.metric("payment.created", 1, { rail: d.rail }); return p;
    },
    transition: (id, s, x={}) => {
        const p = pg.get("payments", id); if (!p) return null;
        const u = { ...p, status: s, ...x, history: [...p.history, { status: s, at: Date.now(), ...x }] };
        pg.update("payments", id, u); redis.set(`p:${id}`, u, 3600); obs.metric("payment.transition", 1, { to: s }); return u;
    },
    get: (id) => redis.get(`p:${id}`) || pg.get("payments", id),
    list: () => pg.getAll("payments"),
});
const createLedgerService = (pg, obs) => ({
    post: (e) => { const id = `le_${Date.now()}_${Math.random().toString(36).slice(2,7)}`; pg.insert("ledger_entries", id, { ...e, id, posted_at: Date.now() }); obs.metric("ledger.posted", 1, { type: e.type }); return id; },
    getEntries: () => pg.getAll("ledger_entries"),
});
const createRiskService = (fs, obs) => ({
    evaluate: (p) => { const ai=fs.get("ai.risk_scoring.enabled"); const s=ai?Math.random()*100:Math.random()*50+10; const d=s>80?"REJECT":s>60?"REVIEW":"APPROVE"; return { score: Math.round(s), decision: d, ai_powered: ai }; },
});
const createAdapters = (fs) => ({
    solana:{name:"Solana",enabled:()=>fs.get("rail.solana.enabled"),buildTx:()=>({tx_hash:`sol_${Math.random().toString(36).slice(2,10)}`,rail:"solana",fee:.000005,status:"built"}),submitTx:tx=>({...tx,status:Math.random()>.15?"submitted":"failed"}),checkStatus:tx=>({...tx,status:Math.random()>.1?"confirmed":"pending"})},
    evm:{name:"EVM",enabled:()=>fs.get("rail.evm.enabled"),buildTx:()=>({tx_hash:`0x${Math.random().toString(16).slice(2,14)}`,rail:"evm",fee:.002,status:"built"}),submitTx:tx=>({...tx,status:Math.random()>.1?"submitted":"failed"}),checkStatus:tx=>({...tx,status:Math.random()>.08?"confirmed":"pending"})},
    bitcoin:{name:"Bitcoin",enabled:()=>fs.get("rail.bitcoin.enabled"),buildTx:()=>({tx_hash:`btc_${Math.random().toString(36).slice(2,14)}`,rail:"bitcoin",fee:.00015,status:"built"}),submitTx:tx=>({...tx,status:Math.random()>.12?"submitted":"failed"}),checkStatus:tx=>({...tx,status:Math.random()>.2?"confirmed":"pending"})},
    ach:{name:"ACH",enabled:()=>fs.get("rail.ach.enabled"),buildTx:()=>({tx_hash:`ach_${Math.random().toString(36).slice(2,10)}`,rail:"ach",fee:.25,status:"built"}),submitTx:tx=>({...tx,status:Math.random()>.05?"submitted":"failed"}),checkStatus:tx=>({...tx,status:Math.random()>.3?"settled":"pending"})},
});

// ============================================================================
// MAIN COMPONENT
// ============================================================================
const SIM_TICK_MS = 600;
const SEV = { low:"#38bdf8",medium:"#fbbf24",high:"#f97316",critical:"#ef4444" };
const CAT = { infra:"#8b5cf6",network:"#06b6d4",rail:"#f59e0b",compute:"#10b981",load:"#f43f5e",data:"#a78bfa" };
const sc = s => ({Created:"#6b7280",PendingFunding:"#f59e0b",InFlight:"#3b82f6",Succeeded:"#10b981",Failed:"#ef4444",Expired:"#8b5cf6",Processing:"#3b82f6",Completed:"#10b981",PartialSuccess:"#f59e0b",Clean:"#10b981",Discrepancies:"#ef4444"}[s]||"#6b7280");
const ec = t => ({info:"#38bdf8",success:"#34d399",warn:"#fbbf24",error:"#f87171",scale:"#a78bfa",flag:"#fb923c",chaos:"#f43f5e",batch:"#06b6d4",reprocess:"#8b5cf6",recon:"#10b981"}[t]||"#94a3b8");

export default function PaymentGatewaySimulator() {
    const infra = useRef(null);
    if (!infra.current) {
        const fs = createFlagsmith(); const rmq = createRabbitMQ();
        const redis = createRedis(); const pg = createPostgres();
        const obs = createObservability(); const keda = createKEDA(rmq);
        const chaos = createChaosEngine();
        const paySvc = createPaymentService(pg,redis,obs); const ledSvc = createLedgerService(pg,obs);
        const riskSvc = createRiskService(fs,obs); const adapters = createAdapters(fs);
        const batchSvc = createBatchService(pg,obs);
        const reprSvc = createReprocessingService(pg);
        const reconSvc = createReconciliationService(pg,obs);
        rmq.bind("payments.commands","payment.create","tx.build");
        rmq.bind("payments.commands","payout.execute","payout.execute");
        rmq.bind("rail.commands","tx.submit","tx.submit"); rmq.bind("rail.commands","tx.status","tx.status");
        rmq.bind("payments.events","deposit.detected","deposit.watch");
        rmq.bind("payments.events","payment.notify","notify.webhook");
        rmq.bind("payments.retries","*","reprocess.run");
        rmq.bind("payments.commands","batch.process","batch.process");
        rmq.bind("payments.commands","deposit.sweep","deposit.sweep");
        rmq.bind("payments.commands","reconcile","reconcile.run");
        infra.current = { fs,rmq,redis,pg,obs,keda,chaos,paySvc,ledSvc,riskSvc,adapters,batchSvc,reprSvc,reconSvc };
    }
    const I = infra.current;

    const [tick,setTick] = useState(0);
    const [running,setRunning] = useState(false);
    const [tab,setTab] = useState("dashboard");
    const [flags,setFlags] = useState(I.fs.getAll());
    const [qd,setQd] = useState(I.rmq.getQueueDepths());
    const [wk,setWk] = useState(I.keda.getWorkers());
    const [payments,setPayments] = useState([]);
    const [msgLog,setMsgLog] = useState([]);
    const [dlq,setDlq] = useState([]);
    const [ledger,setLedger] = useState([]);
    const [scaleEvts,setScaleEvts] = useState([]);
    const [feed,setFeed] = useState([]);
    const [cfg,setCfg] = useState({failRate:.15,expireRate:.05});
    const [chaosActive,setChaosActive] = useState({});
    const [chaosHist,setChaosHist] = useState([]);
    const [chaosRail,setChaosRail] = useState("solana");
    const [chaosDur,setChaosDur] = useState(20);
    // Operations state
    const [batches,setBatches] = useState([]);
    const [reprRuns,setReprRuns] = useState([]);
    const [reconRuns,setReconRuns] = useState([]);
    const [batchCfg,setBatchCfg] = useState({size:10,rail:"solana",type:"payment"});

    const ev = useCallback((type,msg,detail="") => {
        setFeed(p => [{id:Date.now()+Math.random(),type,msg,detail,ts:Date.now()},...p].slice(0,120));
    }, []);

    // --- Chaos Effects ---
    const applyChaos = useCallback((t) => {
        const {chaos,rmq,redis,pg,keda,fs,paySvc,ledSvc} = I;
        const a = chaos.getActive();
        redis.setAvailable(!(a.redis_outage||a.cascading_failure));
        if (a.postgres_outage) pg.setAvailable(false);
        else { pg.setAvailable(true); }
        if (a.message_corruption && t%4===0) { const qs=["tx.build","tx.submit","tx.status"]; rmq.injectPoison(qs[Math.floor(Math.random()*3)],1); ev("chaos","\u2620 Poison pill injected","corruption"); }
        if (a.message_duplication && t%3===0) { rmq.duplicateMessages(["tx.build","tx.submit"][Math.floor(Math.random()*2)],2); ev("chaos","\u{1F46F} Messages duplicated","idempotency"); }
        if (a.message_loss && t%5===0) { const q=["tx.build","tx.submit","tx.status"][Math.floor(Math.random()*3)]; const n=rmq.drainQueue(q,.3); if(n)ev("chaos",`\u{1F573} ${n} msgs lost in ${q}`,""); }
        if (a.single_rail_down) fs.set(`rail.${a.single_rail_down.config?.rail||"solana"}.enabled`,false);
        if (a.worker_crash && t%6===0) { const qs=Object.keys(keda.workerClasses); keda.killWorkers(qs[Math.floor(Math.random()*qs.length)],1); ev("chaos","\u{1F4A5} Worker crashed",""); }
        if (a.traffic_spike) { const rails=["solana","evm","bitcoin","ach"]; for(let i=0;i<10;i++){const r=rails[Math.floor(Math.random()*4)];const p=paySvc.create({merchant_id:"spike",amount:+(Math.random()*500+10).toFixed(2),currency:"USDC",rail:r});rmq.publish("payments.commands","payment.create",{payment_id:p.id,amount:p.amount,currency:p.currency,rail:r,correlation_id:`c-${p.id}`});} }
        if (a.cascading_failure && t%2===0) { const rails=["solana","evm","bitcoin","ach"]; for(let i=0;i<5;i++){const r=rails[Math.floor(Math.random()*4)];const p=paySvc.create({merchant_id:"cascade",amount:+(Math.random()*800+50).toFixed(2),currency:"USDC",rail:r});rmq.publish("payments.commands","payment.create",{payment_id:p.id,amount:p.amount,currency:p.currency,rail:r,correlation_id:`c-${p.id}`});} }
        if (a.ledger_corruption && t%8===0) { ledSvc.post({type:"CHAOS_DUPLICATE",amount:999.99,rail:"chaos",payment_id:"dup"}); ev("chaos","\u{1F4D2} Ledger double-post",""); }
        const expired = chaos.tick();
        expired.forEach(id => { ev("chaos",`Expired: ${id}`,""); if(id==="single_rail_down")fs.set(`rail.${a[id]?.config?.rail||"solana"}.enabled`,true); });
    }, [ev, I]);

    // --- MAIN TICK ---
    const processTick = useCallback(() => {
        const {fs,rmq,keda,paySvc,ledSvc,riskSvc,adapters,obs,chaos,batchSvc,reprSvc,reconSvc} = I;
        const ch = chaos.getActive();
        const part = !!ch.rmq_partition;
        const byz = !!ch.rail_byzantine;
        const ef = ch.cascading_failure?.6:ch.rail_timeout?.85:cfg.failRate;
        applyChaos(tick);

        const sync = () => {
            setQd(rmq.getQueueDepths()); setWk(keda.getWorkers());
            setPayments(paySvc.list()); setMsgLog(rmq.getMessageLog());
            setDlq(rmq.getDLQ()); setLedger(ledSvc.getEntries());
            setChaosActive(chaos.getActive()); setChaosHist(chaos.getHistory());
            setBatches(batchSvc.list()); setReprRuns(reprSvc.list());
            setReconRuns(reconSvc.list());
            setTick(t=>t+1);
        };

        if (fs.get("killswitch.all_payments")) { sync(); return; }
        if (ch.cpu_starvation && tick%4!==0) { sync(); return; }

        if (!part) {
            // --- tx.build ---
            const bm = rmq.processQueue("tx.build");
            if (bm) {
                if (bm._poison||bm.payload?._poison) { rmq.toDLQ({...bm,payload:{...bm.payload,error:"poison"}}); ev("error","\u2620 Poison \u2192 DLQ","tx.build"); }
                else {
                    const p=bm.payload; const rail=p.rail||"solana"; const ad=adapters[rail];
                    if (!ad||!ad.enabled()) { rmq.toDLQ({...bm,payload:{...p,error:`rail_disabled:${rail}`}}); ev("warn",`Rail ${rail} off`,bm.correlation_id); }
                    else {
                        const risk = riskSvc.evaluate(p);
                        if (risk.decision==="REJECT") {
                            paySvc.transition(p.payment_id,"Failed",{reason:"risk",risk_score:risk.score});
                            if(p.batch_id) batchSvc.recordResult(p.batch_id, false);
                            ev("error",`Rejected risk:${risk.score}`,p.payment_id?.slice(0,10));
                        } else {
                            const tx = ad.buildTx(p);
                            paySvc.transition(p.payment_id,"PendingFunding",{tx_hash:tx.tx_hash,risk_score:risk.score});
                            rmq.publish("rail.commands","tx.submit",{...p,tx,correlation_id:bm.correlation_id});
                            ev("info",`Built ${rail}: ${tx.tx_hash.slice(0,10)}`,`risk:${risk.score}`);
                        }
                    }
                }
            }

            // --- tx.submit ---
            const sm = rmq.processQueue("tx.submit");
            if (sm && !sm._poison && !sm.payload?._poison) {
                const {tx,payment_id,rail,batch_id} = sm.payload; const ad = adapters[rail];
                if (ad) {
                    const result = Math.random()<ef ? {...tx,status:"failed"} : ad.submitTx(tx);
                    if (result.status==="failed") {
                        if ((sm.attempt||1)<3) { rmq.retry(sm); ev("warn",`Retry #${sm.attempt||1}`,payment_id?.slice(0,10)); }
                        else { paySvc.transition(payment_id,"Failed",{reason:"submit_failed"}); if(batch_id)batchSvc.recordResult(batch_id,false); rmq.toDLQ(sm); ev("error","Submit \u2192 DLQ",payment_id?.slice(0,10)); }
                    } else {
                        paySvc.transition(payment_id,"InFlight",{tx_result:result});
                        rmq.publish("rail.commands","tx.status",{...sm.payload,tx:result,correlation_id:sm.correlation_id});
                        ev("success",`Submitted ${rail}`,result.tx_hash?.slice(0,10));
                    }
                }
            } else if (sm) { rmq.toDLQ({...sm,payload:{...(sm.payload||{}),error:"poison"}}); }

            // --- tx.status ---
            const stm = rmq.processQueue("tx.status");
            if (stm && !stm._poison && !stm.payload?._poison) {
                const {tx,payment_id,rail,batch_id} = stm.payload; const ad = adapters[rail];
                if (ad) {
                    if (byz && Math.random()<.4) {
                        paySvc.transition(payment_id,"Succeeded",{final_tx:{...tx,status:"confirmed"}});
                        ev("chaos",`\u{1F3AD} Byzantine confirm`,payment_id?.slice(0,10));
                        setTimeout(()=>paySvc.transition(payment_id,"Failed",{reason:"byzantine_revert"}),SIM_TICK_MS*2);
                    } else {
                        const exp = Math.random()<cfg.expireRate;
                        const r = exp ? {...tx,status:"expired"} : ad.checkStatus(tx);
                        if (r.status==="confirmed"||r.status==="settled") {
                            paySvc.transition(payment_id,"Succeeded",{final_tx:r});
                            ledSvc.post({type:"payment_settled",payment_id,amount:stm.payload.amount,rail});
                            if(batch_id) batchSvc.recordResult(batch_id, true);
                            rmq.publish("payments.events","payment.notify",{payment_id,status:"Succeeded",correlation_id:stm.correlation_id});
                            ev("success",`${payment_id?.slice(0,10)} OK`,rail);
                        } else if (r.status==="pending") {
                            rmq.publish("rail.commands","tx.status",{...stm.payload,correlation_id:stm.correlation_id});
                        } else {
                            paySvc.transition(payment_id,exp?"Expired":"Failed",{final_tx:r});
                            if(batch_id) batchSvc.recordResult(batch_id, false);
                            ev("error",`${payment_id?.slice(0,10)} ${exp?"EXPIRED":"FAILED"}`,rail);
                        }
                    }
                }
            } else if (stm) { rmq.toDLQ({...stm,payload:{...(stm.payload||{}),error:"poison"}}); }

            // --- payout ---
            const po = rmq.processQueue("payout.execute");
            if (po && !po._poison) {
                if (fs.get("killswitch.all_payouts")) rmq.toDLQ({...po,payload:{...po.payload,error:"killswitch"}});
                else { ledSvc.post({type:"payout_initiated",amount:po.payload.amount,rail:po.payload.rail||"ach"}); ev("info",`Payout $${po.payload.amount}`,"ach"); }
            }

            // --- deposit.watch ---
            const dw = rmq.processQueue("deposit.watch");
            if (dw && !dw._poison) { const d=dw.payload; ledSvc.post({type:"deposit_detected",amount:d.amount,rail:d.rail,tx_hash:d.tx_hash}); ev("info",`Deposit $${d.amount}`,d.rail); }

            // --- batch.process (process one item from a batch per tick) ---
            const bp = rmq.processQueue("batch.process");
            if (bp) {
                const {batch_id, item, index} = bp.payload;
                if (item.type === "payment") {
                    const p = paySvc.create({merchant_id:item.merchant_id||"batch",amount:item.amount,currency:item.currency||"USDC",rail:item.rail,batch_id});
                    rmq.publish("payments.commands","payment.create",{payment_id:p.id,amount:p.amount,currency:p.currency,rail:item.rail,batch_id,correlation_id:`c-batch-${p.id}`});
                    if(index===0) { batchSvc.start(batch_id); ev("batch",`Batch ${batch_id.slice(0,12)} started`,`${bp.payload.total_items} items`); }
                } else if (item.type === "deposit") {
                    const txHash = `dep_${Math.random().toString(36).slice(2,12)}`;
                    rmq.publish("payments.events","deposit.detected",{amount:item.amount,rail:item.rail,tx_hash:txHash,correlation_id:`c-dep-${Date.now()}`});
                    batchSvc.recordResult(batch_id, true);
                    if(index===0) batchSvc.start(batch_id);
                } else if (item.type === "payout") {
                    rmq.publish("payments.commands","payout.execute",{amount:item.amount,currency:"USD",rail:item.rail||"ach",correlation_id:`c-po-${Date.now()}`});
                    batchSvc.recordResult(batch_id, true);
                    if(index===0) batchSvc.start(batch_id);
                }
            }

            // --- deposit.sweep (batch deposit detection across rails) ---
            const ds = rmq.processQueue("deposit.sweep");
            if (ds) {
                const {rails, batch_id} = ds.payload;
                const allRails = rails || ["solana","evm","bitcoin"];
                let found = 0;
                allRails.forEach(rail => {
                    const n = Math.floor(Math.random() * 4); // 0-3 deposits found per rail
                    for (let i = 0; i < n; i++) {
                        const amt = +(Math.random()*2000+50).toFixed(2);
                        const txHash = `sweep_${rail}_${Math.random().toString(36).slice(2,10)}`;
                        rmq.publish("payments.events","deposit.detected",{amount:amt,rail,tx_hash:txHash,correlation_id:`c-sweep-${Date.now()}`});
                        found++;
                    }
                });
                if (batch_id) { batchSvc.recordResult(batch_id, true); }
                ev("batch",`Sweep found ${found} deposits`,allRails.join(","));
            }

            // --- reconcile.run ---
            const rc = rmq.processQueue("reconcile.run");
            if (rc) {
                const result = reconSvc.run(paySvc.list(), ledSvc.getEntries());
                ev("recon",`Reconciliation: ${result.status}`,`${result.issue_count} issues, ${result.settled_count} settled`);
                // Auto-fix if flag enabled and there are missing ledger entries
                if (fs.get("reconciliation.auto_fix.enabled") && result.issues.missing_ledger.length > 0) {
                    result.issues.missing_ledger.forEach(pid => {
                        const p = paySvc.get(pid);
                        if (p) { ledSvc.post({type:"payment_settled",payment_id:pid,amount:p.amount,rail:p.rail,auto_fixed:true}); }
                    });
                    ev("recon",`Auto-fixed ${result.issues.missing_ledger.length} missing entries`,"reconciliation.auto_fix");
                }
            }

            // --- reprocess.run ---
            if (fs.get("reprocessing.auto.enabled")) { rmq.processQueue("reprocess.run"); }

            // --- notify ---
            rmq.processQueue("notify.webhook");
        } else {
            if (tick%5===0) ev("chaos","\u{1F50C} RMQ partitioned","queues filling");
        }

        const se = keda.scale();
        if (se.length) { setScaleEvts(p=>[...se.map(e=>({...e,ts:Date.now()})),...p].slice(0,30)); se.forEach(e=>ev("scale",`${e.queue}: ${e.from}\u2192${e.to}`,`depth:${e.depth}`)); }
        sync();
    }, [ev,cfg,tick,applyChaos,I]);

    useEffect(()=>{if(!running)return;const id=setInterval(processTick,SIM_TICK_MS);return()=>clearInterval(id);},[running,processTick]);
    useEffect(()=>I.fs.onChange(()=>setFlags(I.fs.getAll())),[I.fs]);

    // --- ACTIONS ---
    const pay = useCallback((rail) => {
        const a=+(Math.random()*1000+10).toFixed(2);
        const p=I.paySvc.create({merchant_id:`m_${Math.random().toString(36).slice(2,5)}`,amount:a,currency:"USDC",rail});
        I.rmq.publish("payments.commands","payment.create",{payment_id:p.id,amount:a,currency:p.currency,rail,correlation_id:`c-${p.id}`});
        ev("info",`Pay $${a} ${rail}`,p.id.slice(0,12)); setPayments(I.paySvc.list());
    },[I,ev]);
    const payout = useCallback(()=>{const a=+(Math.random()*500+50).toFixed(2);I.rmq.publish("payments.commands","payout.execute",{amount:a,currency:"USD",rail:"ach",correlation_id:`c-po-${Date.now()}`});ev("info",`Payout $${a}`,"ach");},[I,ev]);
    const deposit = useCallback(()=>{const a=+(Math.random()*2000+100).toFixed(2);I.rmq.publish("payments.events","deposit.detected",{amount:a,rail:"solana",tx_hash:`dep_${Math.random().toString(36).slice(2,12)}`,correlation_id:`c-d-${Date.now()}`});ev("info",`Deposit $${a}`,"solana");},[I,ev]);
    const toggleFlag = useCallback(k=>{I.fs.set(k,!I.fs.get(k));ev("flag",`${k} \u2192 ${!flags[k]?"ON":"OFF"}`,"");},[I,flags,ev]);

    // Batch creation
    const createBatch = useCallback(() => {
        const items = [];
        for (let i = 0; i < batchCfg.size; i++) {
            const amt = +(Math.random() * 500 + 10).toFixed(2);
            items.push({ type: batchCfg.type, amount: amt, rail: batchCfg.rail, merchant_id: `batch_m_${i}`, currency: "USDC" });
        }
        const batch = I.batchSvc.create(batchCfg.type, items, { rail: batchCfg.rail });
        // Enqueue each item
        items.forEach((item, idx) => {
            I.rmq.publish("payments.commands", "batch.process", { batch_id: batch.id, item, index: idx, total_items: items.length, correlation_id: `c-batch-${batch.id}-${idx}` });
        });
        ev("batch", `Created batch: ${batch.id.slice(0,14)}`, `${items.length} ${batchCfg.type}s via ${batchCfg.rail}`);
        setBatches(I.batchSvc.list());
    }, [I, batchCfg, ev]);

    // Deposit sweep
    const runSweep = useCallback(() => {
        const batch = I.batchSvc.create("deposit_sweep", [{ type: "sweep" }], { rails: ["solana", "evm", "bitcoin"] });
        I.rmq.publish("payments.commands", "deposit.sweep", { batch_id: batch.id, rails: ["solana", "evm", "bitcoin"], correlation_id: `c-sweep-${Date.now()}` });
        ev("batch", "Deposit sweep initiated", "solana, evm, bitcoin");
    }, [I, ev]);

    // Reprocess DLQ
    const reprocessDLQ = useCallback((count = 10) => {
        const result = I.rmq.reprocessDLQ(count);
        const run = I.reprSvc.createRun("DLQ", result.total, result);
        ev("reprocess", `Reprocessed ${result.routed}/${result.total} from DLQ`, run.id);
        setDlq(I.rmq.getDLQ()); setReprRuns(I.reprSvc.list());
    }, [I, ev]);

    // Reconciliation
    const runReconciliation = useCallback(() => {
        I.rmq.publish("payments.commands", "reconcile", { correlation_id: `c-recon-${Date.now()}` });
        ev("recon", "Reconciliation queued", "");
    }, [I, ev]);

    // Chaos
    const startExp = useCallback(id=>{I.chaos.start(id,chaosDur*1000,id==="single_rail_down"?{rail:chaosRail}:{});ev("chaos",`\u{1F9EA} ${EXPERIMENTS.find(x=>x.id===id)?.name}`,`${chaosDur}s`);setChaosActive(I.chaos.getActive());},[I,chaosDur,chaosRail,ev]);
    const stopExp = useCallback(id=>{if(id==="single_rail_down")I.fs.set(`rail.${I.chaos.getActive()[id]?.config?.rail||"solana"}.enabled`,true);if(id==="redis_outage"||id==="cascading_failure")I.redis.setAvailable(true);if(id==="postgres_outage")I.pg.setAvailable(true);I.chaos.stop(id);setChaosActive(I.chaos.getActive());ev("chaos",`Stopped ${id}`,"");},[I,ev]);
    const stopAllChaos = useCallback(()=>{I.redis.setAvailable(true);I.pg.setAvailable(true);Object.keys(I.fs.defaults).forEach(k=>{if(k.startsWith("rail."))I.fs.set(k,I.fs.defaults[k]);});I.chaos.stopAll();setCfg({failRate:.15,expireRate:.05});setChaosActive({});ev("chaos","All stopped","");},[I,ev]);

    // Derived
    const sCounts = useMemo(()=>{const c={Created:0,PendingFunding:0,InFlight:0,Succeeded:0,Failed:0,Expired:0};payments.forEach(p=>{if(c[p.status]!==undefined)c[p.status]++;});return c;},[payments]);
    const totalQ = useMemo(()=>Object.values(qd).reduce((a,b)=>a+b,0),[qd]);
    const chaosN = Object.keys(chaosActive).length;
    const activeBatches = batches.filter(b => b.status === "Processing");

    // Styles
    const card = {background:"#111827",border:"1px solid #1e2d3d",borderRadius:6,padding:12};
    const lbl = {fontSize:11,fontWeight:600,color:"#94a3b8",marginBottom:8,textTransform:"uppercase",letterSpacing:1};
    const btn = {borderRadius:5,cursor:"pointer",fontSize:11,fontFamily:"inherit",fontWeight:600};

    const TABS = [
        {id:"dashboard",label:"Dashboard"},
        {id:"ops",label:`Operations${activeBatches.length?` (${activeBatches.length})`:""}`},
        {id:"chaos",label:`Chaos${chaosN?` (${chaosN})`:""}`},
        {id:"payments",label:"Payments"},
        {id:"messages",label:"Messages"},
        {id:"flags",label:"Flags"},
        {id:"infra",label:"Infra"},
        {id:"ledger",label:"Ledger"},
    ];

    return (
        <div style={{fontFamily:"'JetBrains Mono','Fira Code','SF Mono',monospace",background:"#0a0e17",color:"#c9d1d9",minHeight:"100vh",fontSize:13}}>
            {/* HEADER */}
            <div style={{background:"linear-gradient(135deg,#0d1321,#141e30)",borderBottom:`1px solid ${chaosN?"#f43f5e44":"#1e2d3d"}`,padding:"12px 20px",display:"flex",alignItems:"center",justifyContent:"space-between"}}>
                <div style={{display:"flex",alignItems:"center",gap:12}}>
                    <div style={{width:30,height:30,borderRadius:6,background:chaosN?"linear-gradient(135deg,#f43f5e,#f97316)":"linear-gradient(135deg,#10b981,#3b82f6)",display:"flex",alignItems:"center",justifyContent:"center",fontWeight:800,fontSize:13,color:"#fff",animation:chaosN?"pulse 1s infinite":"none"}}>PG</div>
                    <div>
                        <div style={{fontWeight:700,fontSize:13,color:"#e2e8f0"}}>RFC-001 Payment Gateway Simulator</div>
                        <div style={{fontSize:10,color:"#64748b"}}>
                            Multi-Rail + Batches + Reconciliation
                            {chaosN>0&&<span style={{color:"#f43f5e",marginLeft:8,fontWeight:700}}>{"\u26A0"} {chaosN} CHAOS</span>}
                            {activeBatches.length>0&&<span style={{color:"#06b6d4",marginLeft:8,fontWeight:700}}>{"\u{1F4E6}"} {activeBatches.length} BATCH</span>}
                        </div>
                    </div>
                </div>
                <div style={{display:"flex",alignItems:"center",gap:8}}>
                    <span style={{fontSize:10,color:"#64748b"}}>T:{tick}</span>
                    {!I.redis.isAvailable()&&<span style={{fontSize:9,padding:"2px 5px",borderRadius:3,background:"rgba(239,68,68,0.2)",color:"#f87171"}}>REDIS{"\u2717"}</span>}
                    {!I.pg.isAvailable()&&<span style={{fontSize:9,padding:"2px 5px",borderRadius:3,background:"rgba(239,68,68,0.2)",color:"#f87171"}}>PG{"\u2717"}</span>}
                    <span style={{fontSize:10,padding:"2px 7px",borderRadius:4,background:running?"rgba(16,185,129,0.15)":"rgba(107,114,128,0.15)",color:running?"#10b981":"#6b7280"}}>{running?"\u25CF RUN":"\u25CB PAUSE"}</span>
                    <button onClick={()=>setRunning(r=>!r)} style={{...btn,padding:"4px 14px",border:"1px solid #2563eb",background:running?"transparent":"#2563eb",color:running?"#60a5fa":"#fff"}}>{running?"Pause":"Start"}</button>
                    <button onClick={processTick} style={{...btn,padding:"4px 10px",border:"1px solid #374151",background:"transparent",color:"#9ca3af"}}>Step</button>
                </div>
            </div>

            {/* TABS */}
            <div style={{display:"flex",borderBottom:"1px solid #1e2d3d",background:"#0d1117",paddingLeft:12,overflowX:"auto"}}>
                {TABS.map(t=>(
                    <button key={t.id} onClick={()=>setTab(t.id)}
                            style={{padding:"8px 14px",background:"transparent",border:"none",whiteSpace:"nowrap",
                                borderBottom:tab===t.id?`2px solid ${t.id==="chaos"&&chaosN?"#f43f5e":t.id==="ops"&&activeBatches.length?"#06b6d4":"#3b82f6"}`:"2px solid transparent",
                                color:tab===t.id?(t.id==="chaos"&&chaosN?"#f43f5e":"#e2e8f0"):"#6b7280",
                                cursor:"pointer",fontSize:11,fontFamily:"inherit",fontWeight:tab===t.id?600:400}}>{t.label}</button>
                ))}
            </div>

            <div style={{display:"flex",height:"calc(100vh - 97px)"}}>
                <div style={{flex:1,overflow:"auto",padding:14}}>

                    {/* ===== DASHBOARD ===== */}
                    {tab==="dashboard"&&(<div style={{display:"flex",flexDirection:"column",gap:10}}>
                        <div style={{display:"flex",gap:6,flexWrap:"wrap"}}>
                            {["solana","evm","bitcoin","ach"].map(r=>(<button key={r} onClick={()=>pay(r)} disabled={!flags[`rail.${r}.enabled`]} style={{...btn,padding:"5px 12px",border:`1px solid ${flags[`rail.${r}.enabled`]?"#2563eb":"#374151"}`,background:flags[`rail.${r}.enabled`]?"rgba(37,99,235,0.12)":"rgba(55,65,81,0.2)",color:flags[`rail.${r}.enabled`]?"#60a5fa":"#4b5563",cursor:flags[`rail.${r}.enabled`]?"pointer":"not-allowed",textTransform:"uppercase"}}>+{r}</button>))}
                            <button onClick={payout} style={{...btn,padding:"5px 12px",border:"1px solid #8b5cf6",background:"rgba(139,92,246,0.12)",color:"#a78bfa"}}>+Payout</button>
                            <button onClick={deposit} style={{...btn,padding:"5px 12px",border:"1px solid #10b981",background:"rgba(16,185,129,0.12)",color:"#34d399"}}>+Deposit</button>
                            <div style={{borderLeft:"1px solid #1e2d3d"}}/>
                            <button onClick={()=>setCfg(c=>({...c,failRate:Math.min(c.failRate+.15,.9)}))} style={{...btn,padding:"5px 10px",border:"1px solid #ef4444",background:"rgba(239,68,68,0.1)",color:"#f87171"}}>{"\u26A1"}+Fail</button>
                            <button onClick={()=>setCfg({failRate:.15,expireRate:.05})} style={{...btn,padding:"5px 8px",border:"1px solid #374151",background:"transparent",color:"#9ca3af",fontWeight:400}}>Reset</button>
                            <span style={{fontSize:10,color:"#64748b",alignSelf:"center"}}>{(cfg.failRate*100).toFixed(0)}%</span>
                        </div>
                        <div style={{display:"grid",gridTemplateColumns:"repeat(6, 1fr)",gap:6}}>
                            {Object.entries(sCounts).map(([s,c])=>(<div key={s} style={{...card,padding:"8px 10px",textAlign:"center"}}><div style={{fontSize:20,fontWeight:700,color:sc(s)}}>{c}</div><div style={{fontSize:9,color:"#6b7280",marginTop:1}}>{s}</div></div>))}
                        </div>
                        <div style={card}><div style={lbl}>Queues ({totalQ})</div>
                            <div style={{display:"grid",gridTemplateColumns:"repeat(4, 1fr)",gap:5}}>
                                {Object.entries(qd).map(([q,d])=>(<div key={q} style={{display:"flex",justifyContent:"space-between",padding:"4px 7px",background:d>5?"rgba(239,68,68,0.08)":"rgba(30,45,61,0.4)",borderRadius:3,border:`1px solid ${d>5?"rgba(239,68,68,0.2)":"#1e2d3d"}`}}><span style={{fontSize:9,color:"#94a3b8"}}>{q}</span><span style={{fontSize:11,fontWeight:700,color:d>5?"#f87171":d>0?"#fbbf24":"#4b5563"}}>{d}</span></div>))}
                            </div>
                        </div>
                        <div style={card}><div style={lbl}>KEDA Workers</div>
                            <div style={{display:"grid",gridTemplateColumns:"repeat(5, 1fr)",gap:5}}>
                                {Object.entries(wk).map(([q,w])=>(<div key={q} style={{padding:"5px 8px",background:"rgba(30,45,61,0.4)",borderRadius:3,border:"1px solid #1e2d3d"}}><div style={{fontSize:9,color:"#64748b"}}>{w.label}</div><div style={{display:"flex",alignItems:"center",gap:2,marginTop:2}}>{Array.from({length:Math.min(w.max,12)},(_,i)=>(<div key={i} style={{width:4,height:10,borderRadius:1,background:i<w.current?"#3b82f6":"#1e2d3d"}}/>))}<span style={{fontSize:9,color:"#94a3b8",marginLeft:2}}>{w.current}</span></div></div>))}
                            </div>
                        </div>
                        <div style={{...card,maxHeight:170,overflow:"auto"}}><div style={lbl}>Recent Payments</div>
                            {payments.length===0?<div style={{color:"#4b5563",fontSize:11,textAlign:"center",padding:12}}>No payments yet.</div>:(
                                <table style={{width:"100%",borderCollapse:"collapse",fontSize:10}}><thead><tr style={{color:"#64748b"}}>{["ID","Amt","Rail","Status","Batch"].map(h=><th key={h} style={{padding:"2px 4px",borderBottom:"1px solid #1e2d3d",textAlign:"left"}}>{h}</th>)}</tr></thead>
                                    <tbody>{[...payments].reverse().slice(0,10).map(p=>(<tr key={p.id}><td style={{padding:"2px 4px",color:"#94a3b8",fontSize:9}}>{p.id?.slice(0,14)}</td><td style={{padding:"2px 4px"}}>${p.amount?.toFixed(2)}</td><td style={{padding:"2px 4px",color:"#64748b",textTransform:"uppercase",fontSize:9}}>{p.rail}</td><td style={{padding:"2px 4px"}}><span style={{padding:"0 4px",borderRadius:2,fontSize:9,fontWeight:600,background:`${sc(p.status)}22`,color:sc(p.status)}}>{p.status}</span></td><td style={{padding:"2px 4px",fontSize:9,color:"#64748b"}}>{p.batch_id?p.batch_id.slice(0,10):"\u2014"}</td></tr>))}</tbody></table>)}
                        </div>
                    </div>)}

                    {/* ===== OPERATIONS ===== */}
                    {tab==="ops"&&(<div style={{display:"flex",flexDirection:"column",gap:12}}>
                        <div style={lbl}>Operations Center</div>

                        {/* -- Batch Creator -- */}
                        <div style={{...card,borderLeft:"3px solid #06b6d4"}}>
                            <div style={{...lbl,color:"#06b6d4",marginBottom:6}}>Batch Processing</div>
                            <div style={{fontSize:10,color:"#64748b",marginBottom:8}}>Create bulk payment, deposit, or payout batches. Each item is individually tracked through the saga.</div>
                            <div style={{display:"flex",gap:8,alignItems:"center",flexWrap:"wrap",marginBottom:10}}>
                                <div style={{display:"flex",alignItems:"center",gap:4}}>
                                    <span style={{fontSize:10,color:"#64748b"}}>Type:</span>
                                    {["payment","deposit","payout"].map(t=>(<button key={t} onClick={()=>setBatchCfg(c=>({...c,type:t}))} style={{...btn,padding:"2px 8px",fontSize:10,textTransform:"capitalize",border:`1px solid ${batchCfg.type===t?"#06b6d4":"#374151"}`,background:batchCfg.type===t?"rgba(6,182,212,0.15)":"transparent",color:batchCfg.type===t?"#06b6d4":"#94a3b8"}}>{t}</button>))}
                                </div>
                                <div style={{display:"flex",alignItems:"center",gap:4}}>
                                    <span style={{fontSize:10,color:"#64748b"}}>Size:</span>
                                    {[5,10,25,50,100].map(n=>(<button key={n} onClick={()=>setBatchCfg(c=>({...c,size:n}))} style={{...btn,padding:"2px 7px",fontSize:10,border:`1px solid ${batchCfg.size===n?"#06b6d4":"#374151"}`,background:batchCfg.size===n?"rgba(6,182,212,0.15)":"transparent",color:batchCfg.size===n?"#06b6d4":"#94a3b8"}}>{n}</button>))}
                                </div>
                                <div style={{display:"flex",alignItems:"center",gap:4}}>
                                    <span style={{fontSize:10,color:"#64748b"}}>Rail:</span>
                                    {["solana","evm","bitcoin","ach"].map(r=>(<button key={r} onClick={()=>setBatchCfg(c=>({...c,rail:r}))} style={{...btn,padding:"2px 7px",fontSize:10,textTransform:"uppercase",border:`1px solid ${batchCfg.rail===r?"#f59e0b":"#374151"}`,background:batchCfg.rail===r?"rgba(245,158,11,0.15)":"transparent",color:batchCfg.rail===r?"#f59e0b":"#94a3b8"}}>{r}</button>))}
                                </div>
                                <button onClick={createBatch} style={{...btn,padding:"5px 16px",border:"1px solid #06b6d4",background:"rgba(6,182,212,0.12)",color:"#06b6d4"}}>{"\u25B6"} Create Batch</button>
                            </div>

                            {/* Batch list */}
                            {batches.length>0&&(<div style={{maxHeight:200,overflow:"auto"}}>
                                {[...batches].reverse().map(b=>{
                                    const pct = b.total>0?(b.processed/b.total*100):0;
                                    return (<div key={b.id} style={{padding:"8px 0",borderBottom:"1px solid #1e2d3d"}}>
                                        <div style={{display:"flex",justifyContent:"space-between",alignItems:"center"}}>
                                            <div><span style={{fontSize:11,color:"#e2e8f0",fontWeight:600}}>{b.id.slice(0,16)}</span> <span style={{fontSize:9,color:"#64748b"}}>{b.type} \u00D7{b.total} via {b.metadata?.rail||"mixed"}</span></div>
                                            <span style={{padding:"1px 6px",borderRadius:3,fontSize:9,fontWeight:600,background:`${sc(b.status)}22`,color:sc(b.status)}}>{b.status}</span>
                                        </div>
                                        <div style={{width:"100%",height:4,background:"#1e2d3d",borderRadius:2,marginTop:5}}>
                                            <div style={{width:`${pct}%`,height:"100%",borderRadius:2,transition:"width 0.3s",background:b.status==="Completed"?"#10b981":b.status==="Failed"?"#ef4444":"#3b82f6"}}/>
                                        </div>
                                        <div style={{display:"flex",gap:12,marginTop:4,fontSize:9,color:"#64748b"}}>
                                            <span>{b.processed}/{b.total} processed</span>
                                            <span style={{color:"#10b981"}}>{b.succeeded} OK</span>
                                            <span style={{color:"#ef4444"}}>{b.failed} fail</span>
                                            {b.completed_at&&<span>in {((b.completed_at-b.started_at)/1000).toFixed(1)}s</span>}
                                        </div>
                                    </div>);
                                })}
                            </div>)}
                        </div>

                        {/* -- Deposit Sweep -- */}
                        <div style={{...card,borderLeft:"3px solid #10b981"}}>
                            <div style={{...lbl,color:"#10b981",marginBottom:6}}>Deposit Sweep</div>
                            <div style={{fontSize:10,color:"#64748b",marginBottom:8}}>Scan all blockchain rails for incoming deposits. Auto-detects and posts to ledger.</div>
                            <button onClick={runSweep} style={{...btn,padding:"5px 16px",border:"1px solid #10b981",background:"rgba(16,185,129,0.12)",color:"#34d399"}}>{"\u{1F50D}"} Run Deposit Sweep</button>
                        </div>

                        {/* -- Reprocessing -- */}
                        <div style={{...card,borderLeft:"3px solid #8b5cf6"}}>
                            <div style={{...lbl,color:"#8b5cf6",marginBottom:6}}>Reprocessing Orchestrator</div>
                            <div style={{fontSize:10,color:"#64748b",marginBottom:8}}>Pull failed messages from DLQ, reset attempts, and re-route to origin queues. DLQ has <strong style={{color:"#f87171"}}>{dlq.length}</strong> messages.</div>
                            <div style={{display:"flex",gap:8,marginBottom:10}}>
                                <button onClick={()=>reprocessDLQ(5)} disabled={dlq.length===0} style={{...btn,padding:"5px 14px",border:`1px solid ${dlq.length?"#8b5cf6":"#374151"}`,background:dlq.length?"rgba(139,92,246,0.12)":"transparent",color:dlq.length?"#a78bfa":"#4b5563",cursor:dlq.length?"pointer":"not-allowed"}}>{"\u{1F504}"} Reprocess 5</button>
                                <button onClick={()=>reprocessDLQ(25)} disabled={dlq.length===0} style={{...btn,padding:"5px 14px",border:`1px solid ${dlq.length?"#8b5cf6":"#374151"}`,background:dlq.length?"rgba(139,92,246,0.12)":"transparent",color:dlq.length?"#a78bfa":"#4b5563",cursor:dlq.length?"pointer":"not-allowed"}}>{"\u{1F504}"} Reprocess 25</button>
                                <button onClick={()=>reprocessDLQ(999)} disabled={dlq.length===0} style={{...btn,padding:"5px 14px",border:`1px solid ${dlq.length?"#ef4444":"#374151"}`,background:dlq.length?"rgba(239,68,68,0.08)":"transparent",color:dlq.length?"#f87171":"#4b5563",cursor:dlq.length?"pointer":"not-allowed"}}>{"\u{1F504}"} Drain All</button>
                            </div>
                            {reprRuns.length>0&&(<div style={{maxHeight:150,overflow:"auto"}}>
                                {[...reprRuns].reverse().slice(0,10).map(r=>(<div key={r.id} style={{fontSize:10,padding:"4px 0",borderBottom:"1px solid rgba(30,45,61,0.3)",color:"#a78bfa"}}>
                                    {r.id} \u2014 {r.results.routed}/{r.results.total} re-routed from {r.source}
                                </div>))}
                            </div>)}
                        </div>

                        {/* -- Reconciliation -- */}
                        <div style={{...card,borderLeft:"3px solid #f59e0b"}}>
                            <div style={{...lbl,color:"#f59e0b",marginBottom:6}}>Reconciliation Engine</div>
                            <div style={{fontSize:10,color:"#64748b",marginBottom:8}}>Compare settled payments vs ledger entries. Detects missing entries, double-posts, orphans, and amount mismatches.</div>
                            <div style={{display:"flex",gap:8,marginBottom:10}}>
                                <button onClick={runReconciliation} style={{...btn,padding:"5px 16px",border:"1px solid #f59e0b",background:"rgba(245,158,11,0.12)",color:"#fbbf24"}}>{"\u{1F50D}"} Run Reconciliation</button>
                                <div style={{display:"flex",alignItems:"center",gap:4}}>
                                    <span style={{fontSize:10,color:"#64748b"}}>Auto-fix:</span>
                                    <button onClick={()=>toggleFlag("reconciliation.auto_fix.enabled")} style={{width:40,height:20,borderRadius:10,border:"none",cursor:"pointer",position:"relative",background:flags["reconciliation.auto_fix.enabled"]?"#10b981":"#1e2d3d"}}>
                                        <div style={{width:14,height:14,borderRadius:7,background:"#fff",position:"absolute",top:3,transition:"left 0.2s",left:flags["reconciliation.auto_fix.enabled"]?23:3}}/>
                                    </button>
                                </div>
                            </div>
                            {reconRuns.length>0&&(<div style={{maxHeight:250,overflow:"auto"}}>
                                {[...reconRuns].reverse().map(r=>(<div key={r.id} style={{padding:"8px 0",borderBottom:"1px solid #1e2d3d"}}>
                                    <div style={{display:"flex",justifyContent:"space-between",alignItems:"center"}}>
                                        <span style={{fontSize:11,fontWeight:600,color:"#e2e8f0"}}>{r.id}</span>
                                        <span style={{padding:"1px 6px",borderRadius:3,fontSize:9,fontWeight:600,background:`${sc(r.status)}22`,color:sc(r.status)}}>{r.status}</span>
                                    </div>
                                    <div style={{fontSize:10,color:"#64748b",marginTop:3}}>{r.settled_count} settled / {r.total_payments} total payments</div>
                                    {r.issue_count>0&&(<div style={{marginTop:5,padding:8,background:"rgba(239,68,68,0.06)",borderRadius:4,border:"1px solid rgba(239,68,68,0.15)"}}>
                                        <div style={{fontSize:10,fontWeight:600,color:"#f87171",marginBottom:4}}>{r.issue_count} Issues Found:</div>
                                        {r.issues.missing_ledger.length>0&&<div style={{fontSize:9,color:"#fbbf24",marginBottom:2}}>{"\u26A0"} Missing ledger entries: {r.issues.missing_ledger.length} ({r.issues.missing_ledger.slice(0,3).map(id=>id.slice(0,10)).join(", ")}{r.issues.missing_ledger.length>3?"...":""})</div>}
                                        {r.issues.double_posts.length>0&&<div style={{fontSize:9,color:"#f87171",marginBottom:2}}>{"\u{1F4D2}"} Double-posts: {r.issues.double_posts.length}</div>}
                                        {r.issues.orphan_ledger.length>0&&<div style={{fontSize:9,color:"#f97316",marginBottom:2}}>{"\u{1F47B}"} Orphan ledger entries: {r.issues.orphan_ledger.length}</div>}
                                        {r.issues.amount_mismatches.length>0&&<div style={{fontSize:9,color:"#ef4444"}}>{"\u{1F4B0}"} Amount mismatches: {r.issues.amount_mismatches.length}</div>}
                                    </div>)}
                                </div>))}
                            </div>)}
                        </div>
                    </div>)}

                    {/* ===== CHAOS ===== */}
                    {tab==="chaos"&&(<div style={{display:"flex",flexDirection:"column",gap:10}}>
                        <div style={{display:"flex",justifyContent:"space-between"}}><div><div style={{...lbl,marginBottom:2}}>Chaos Engineering</div><div style={{fontSize:10,color:"#64748b"}}>Controlled failure experiments for resilience testing.</div></div>
                            {chaosN>0&&<button onClick={stopAllChaos} style={{...btn,padding:"5px 14px",border:"1px solid #ef4444",background:"rgba(239,68,68,0.12)",color:"#f87171"}}>{"\u25A0"} Stop All</button>}
                        </div>
                        <div style={{...card,display:"flex",gap:12,padding:"8px 12px",flexWrap:"wrap"}}>
                            <div style={{display:"flex",alignItems:"center",gap:4}}><span style={{fontSize:10,color:"#64748b"}}>Dur:</span>{[10,20,30,0].map(d=>(<button key={d} onClick={()=>setChaosDur(d)} style={{...btn,padding:"2px 6px",fontSize:10,border:`1px solid ${chaosDur===d?"#f43f5e":"#374151"}`,background:chaosDur===d?"rgba(244,63,94,0.15)":"transparent",color:chaosDur===d?"#f43f5e":"#94a3b8"}}>{d||"\u221E"}s</button>))}</div>
                            <div style={{display:"flex",alignItems:"center",gap:4}}><span style={{fontSize:10,color:"#64748b"}}>Rail:</span>{["solana","evm","bitcoin","ach"].map(r=>(<button key={r} onClick={()=>setChaosRail(r)} style={{...btn,padding:"2px 6px",fontSize:10,textTransform:"uppercase",border:`1px solid ${chaosRail===r?"#f59e0b":"#374151"}`,background:chaosRail===r?"rgba(245,158,11,0.15)":"transparent",color:chaosRail===r?"#f59e0b":"#94a3b8"}}>{r}</button>))}</div>
                        </div>
                        {/* Presets */}
                        <div style={card}><div style={{...lbl,marginBottom:6}}>Presets</div>
                            <div style={{display:"grid",gridTemplateColumns:"repeat(3,1fr)",gap:6}}>{PRESETS.map(p=>(<button key={p.id} onClick={()=>{p.exps.forEach(id=>startExp(id));}} style={{...btn,padding:"8px",textAlign:"left",border:"1px solid #1e2d3d",background:"rgba(30,45,61,0.3)",color:"#c9d1d9"}}><div style={{fontSize:11,fontWeight:600}}>{p.name}</div><div style={{fontSize:9,color:"#64748b",fontWeight:400,marginTop:2}}>{p.desc}</div></button>))}</div>
                        </div>
                        {chaosN>0&&(<div style={{...card,borderColor:"rgba(244,63,94,0.3)",background:"rgba(244,63,94,0.04)"}}><div style={{...lbl,color:"#f43f5e",marginBottom:4}}>Active ({chaosN})</div>
                            {Object.entries(chaosActive).map(([id,e])=>{const pct=e.duration>0?Math.min(100,(Date.now()-e.startedAt)/e.duration*100):50;return(<div key={id} style={{display:"flex",alignItems:"center",gap:8,padding:"5px 0",borderBottom:"1px solid rgba(244,63,94,0.1)"}}><span style={{fontSize:14}}>{e.experiment.icon}</span><div style={{flex:1}}><div style={{fontSize:11,fontWeight:600,color:"#e2e8f0"}}>{e.experiment.name}</div><div style={{width:"100%",height:3,background:"#1e2d3d",borderRadius:2,marginTop:3}}><div style={{width:`${pct}%`,height:"100%",background:SEV[e.experiment.sev]||"#f43f5e",borderRadius:2}}/></div></div><button onClick={()=>stopExp(id)} style={{...btn,padding:"3px 8px",fontSize:9,border:"1px solid #ef4444",background:"transparent",color:"#f87171"}}>Stop</button></div>);})}
                        </div>)}
                        {/* Catalog */}
                        {["infra","network","rail","compute","load","data"].map(cat=>(<div key={cat} style={{...card,borderLeft:`3px solid ${CAT[cat]}`}}><div style={{...lbl,color:CAT[cat],marginBottom:6}}>{cat}</div>
                            {EXPERIMENTS.filter(e=>e.cat===cat).map(exp=>{const on=!!chaosActive[exp.id];return(<div key={exp.id} style={{display:"flex",alignItems:"center",gap:8,padding:"6px 8px",marginBottom:3,borderRadius:4,background:on?"rgba(244,63,94,0.06)":"rgba(30,45,61,0.2)",border:`1px solid ${on?"rgba(244,63,94,0.2)":"transparent"}`}}><span style={{fontSize:15}}>{exp.icon}</span><div style={{flex:1}}><span style={{fontSize:11,fontWeight:600,color:"#e2e8f0"}}>{exp.name}</span> <span style={{fontSize:8,padding:"1px 4px",borderRadius:2,background:`${SEV[exp.sev]}20`,color:SEV[exp.sev]}}>{exp.sev}</span><div style={{fontSize:9,color:"#64748b",marginTop:1}}>{exp.desc}</div></div><button onClick={()=>on?stopExp(exp.id):startExp(exp.id)} style={{...btn,padding:"4px 10px",minWidth:48,border:`1px solid ${on?"#ef4444":"#f43f5e"}`,background:on?"rgba(239,68,68,0.12)":"rgba(244,63,94,0.08)",color:on?"#f87171":"#f43f5e"}}>{on?"\u25A0 Stop":"\u25B6 Run"}</button></div>);})}
                        </div>))}
                    </div>)}

                    {/* ===== PAYMENTS ===== */}
                    {tab==="payments"&&(<div>
                        <div style={lbl}>Payment State Machine</div>
                        <div style={{...card,marginBottom:10,display:"flex",alignItems:"center",justifyContent:"center",gap:6,flexWrap:"wrap"}}>
                            {Object.entries({Created:["PendingFunding"],PendingFunding:["InFlight","Failed"],InFlight:["Succeeded","Failed"],Succeeded:[],Failed:["Created"],Expired:[]}).map(([s,nx])=>(<div key={s} style={{display:"flex",alignItems:"center",gap:6}}><div style={{padding:"5px 10px",borderRadius:4,background:`${sc(s)}18`,border:`1px solid ${sc(s)}44`,color:sc(s),fontSize:10,fontWeight:600}}>{s}({sCounts[s]||0})</div>{nx.length>0&&<span style={{color:"#374151"}}>{"\u2192"}</span>}</div>))}
                        </div>
                        <div style={{...card,maxHeight:500,overflow:"auto"}}>
                            {payments.length===0?<div style={{color:"#4b5563",fontSize:11,textAlign:"center",padding:16}}>No payments.</div>:([...payments].reverse().slice(0,40).map(p=>(<div key={p.id} style={{padding:"5px 0",borderBottom:"1px solid #1e2d3d"}}><div style={{display:"flex",justifyContent:"space-between"}}><span style={{fontSize:10,color:"#94a3b8"}}>{p.id}{p.batch_id&&<span style={{color:"#06b6d4",marginLeft:6,fontSize:9}}>[batch]</span>}</span><span style={{padding:"1px 5px",borderRadius:2,fontSize:9,fontWeight:600,background:`${sc(p.status)}22`,color:sc(p.status)}}>{p.status}</span></div><div style={{fontSize:9,color:"#64748b",marginTop:2}}>${p.amount?.toFixed(2)} {p.currency} via {p.rail}</div><div style={{display:"flex",gap:3,marginTop:3}}>{p.history?.map((h,i)=>(<div key={i} style={{display:"flex",alignItems:"center",gap:3}}><span style={{fontSize:8,padding:"0 3px",borderRadius:2,background:`${sc(h.status)}18`,color:sc(h.status)}}>{h.status}</span>{i<p.history.length-1&&<span style={{color:"#374151",fontSize:8}}>{"\u2192"}</span>}</div>))}</div></div>)))}
                        </div>
                    </div>)}

                    {/* ===== MESSAGES ===== */}
                    {tab==="messages"&&(<div style={{display:"flex",flexDirection:"column",gap:10}}>
                        <div style={lbl}>RabbitMQ Message Flow</div>
                        <div style={{...card,maxHeight:380,overflow:"auto"}}>
                            {msgLog.length===0?<div style={{color:"#4b5563",fontSize:11,textAlign:"center",padding:16}}>No messages.</div>:([...msgLog].reverse().slice(0,80).map((m,i)=>{const dc={published:"#60a5fa",consumed:"#34d399",retry:"#fbbf24",dlq:"#f87171",poison:"#f43f5e",duplicated:"#c084fc",dropped:"#fb923c",reprocessed:"#8b5cf6"};return(<div key={i} style={{padding:"3px 0",borderBottom:"1px solid rgba(30,45,61,0.3)",display:"flex",gap:5,alignItems:"center",fontSize:9}}><span style={{padding:"1px 4px",borderRadius:2,fontWeight:600,minWidth:55,textAlign:"center",background:`${dc[m.direction]||"#94a3b8"}20`,color:dc[m.direction]||"#94a3b8"}}>{m.direction}</span><span style={{color:"#94a3b8",minWidth:90}}>{m.exchange}</span><span style={{color:"#64748b",flex:1}}>{m.routingKey}</span>{m.attempt>1&&<span style={{color:"#fbbf24"}}>#{m.attempt}</span>}{m._poison&&<span style={{color:"#f43f5e",fontWeight:700}}>POISON</span>}{m._duplicate&&<span style={{color:"#c084fc",fontWeight:700}}>DUP</span>}</div>);}))}
                        </div>
                        <div style={{...card,borderColor:"rgba(239,68,68,0.2)"}}><div style={{...lbl,color:"#f87171"}}>DLQ ({dlq.length})</div>
                            {dlq.length===0?<div style={{color:"#4b5563",fontSize:11}}>Empty</div>:(dlq.slice(-8).reverse().map((m,i)=>(<div key={i} style={{fontSize:9,padding:"2px 0",borderBottom:"1px solid rgba(239,68,68,0.1)",color:"#f87171"}}>{m.routingKey} \u2014 {m.dlq_reason}</div>)))}
                        </div>
                    </div>)}

                    {/* ===== FLAGS ===== */}
                    {tab==="flags"&&(<div style={{display:"flex",flexDirection:"column",gap:10}}>
                        <div style={lbl}>Flagsmith Feature Flags</div>
                        {[{g:"Rails",k:["rail.solana.enabled","rail.evm.enabled","rail.bitcoin.enabled","rail.ach.enabled"]},{g:"AI",k:["ai.risk_scoring.enabled","ai.anomaly_detection.enabled"]},{g:"Rollouts",k:["payout.new_flow.enabled","deposit.auto_sweep.enabled","rollout.solana_priority_fees","batch.parallel.enabled"]},{g:"Kill Switches",k:["killswitch.all_payments","killswitch.all_payouts"]},{g:"System",k:["reprocessing.auto.enabled","notification.webhook.enabled","reconciliation.auto_fix.enabled"]}].map(({g,k})=>(<div key={g} style={card}><div style={{...lbl,marginBottom:4}}>{g}</div>{k.map(f=>(<div key={f} style={{display:"flex",justifyContent:"space-between",alignItems:"center",padding:"3px 0",borderBottom:"1px solid rgba(30,45,61,0.3)"}}><span style={{fontSize:11,color:"#c9d1d9"}}>{f}</span><button onClick={()=>toggleFlag(f)} style={{width:38,height:19,borderRadius:10,border:"none",cursor:"pointer",position:"relative",background:f.includes("killswitch")?(flags[f]?"#ef4444":"#1e2d3d"):(flags[f]?"#10b981":"#1e2d3d")}}><div style={{width:13,height:13,borderRadius:7,background:"#fff",position:"absolute",top:3,left:flags[f]?22:3,transition:"left 0.2s"}}/></button></div>))}</div>))}
                    </div>)}

                    {/* ===== INFRA ===== */}
                    {tab==="infra"&&(<div style={{display:"flex",flexDirection:"column",gap:10}}>
                        <div style={lbl}>Platform Services</div>
                        {[{l:"Experience",i:["Merchant Portal","Operator Console","Admin UI"],c:"#3b82f6"},{l:"API & Edge",i:["API Gateway","Payments Edge","Operator API"],c:"#8b5cf6"},{l:"Core Domain",i:["Payments","Ledger","Quote","Treasury","Risk","Notification","QR","Tokenization"],c:"#10b981"},{l:"Orchestration",i:["Payment","Payout","Deposit","Reprocessing","Batch","Reconciliation"],c:"#f59e0b"},{l:"Adapters",i:Object.entries(I.adapters).map(([,v])=>`${v.name}${v.enabled()?"\u25CF":"\u25CB"}`),c:"#ef4444"},{l:"Workers",i:Object.entries(wk).map(([,w])=>`${w.label}(${w.current})`),c:"#06b6d4"},{l:"Platform",i:[`Redis${I.redis.isAvailable()?"\u25CF":"\u2717"}`,`PG${I.pg.isAvailable()?"\u25CF":"\u2717"}`,"RabbitMQ","KEDA","Flagsmith","Datadog","Sentry"],c:"#64748b"}].map(({l,i,c})=>(<div key={l} style={{...card,padding:10,borderLeft:`3px solid ${c}`}}><div style={{fontSize:10,fontWeight:600,color:c,marginBottom:4}}>{l}</div><div style={{display:"flex",flexWrap:"wrap",gap:4}}>{i.map((x,j)=><span key={j} style={{padding:"2px 7px",borderRadius:3,background:`${c}12`,border:`1px solid ${c}33`,color:`${c}cc`,fontSize:9}}>{x}</span>)}</div></div>))}
                        <div style={card}><div style={{...lbl,color:"#a78bfa"}}>KEDA Scaling</div>{scaleEvts.length===0?<div style={{color:"#4b5563",fontSize:11}}>No events.</div>:(scaleEvts.slice(0,10).map((e,i)=>(<div key={i} style={{fontSize:9,padding:"2px 0",borderBottom:"1px solid rgba(30,45,61,0.3)",color:"#a78bfa"}}>{e.queue}: {e.from}{"\u2192"}{e.to} (d:{e.depth})</div>)))}</div>
                    </div>)}

                    {/* ===== LEDGER ===== */}
                    {tab==="ledger"&&(<div>
                        <div style={lbl}>Double-Entry Ledger ({ledger.length} entries)</div>
                        <div style={{...card,maxHeight:500,overflow:"auto"}}>
                            {ledger.length===0?<div style={{color:"#4b5563",fontSize:11,textAlign:"center",padding:16}}>No entries.</div>:(<table style={{width:"100%",borderCollapse:"collapse",fontSize:10}}><thead><tr style={{color:"#64748b"}}>{["ID","Type","Amount","Rail"].map(h=><th key={h} style={{padding:"3px 5px",borderBottom:"1px solid #1e2d3d",textAlign:"left"}}>{h}</th>)}</tr></thead><tbody>{[...ledger].reverse().slice(0,60).map((e,i)=>(<tr key={i}><td style={{padding:"3px 5px",color:"#64748b",fontSize:9}}>{e.id?.slice(0,14)}</td><td style={{padding:"3px 5px"}}><span style={{padding:"0 5px",borderRadius:2,fontSize:9,background:e.type?.includes("CHAOS")?"rgba(244,63,94,0.15)":e.type==="payment_settled"?"rgba(16,185,129,0.15)":e.type==="deposit_detected"?"rgba(59,130,246,0.15)":"rgba(139,92,246,0.15)",color:e.type?.includes("CHAOS")?"#f43f5e":e.type==="payment_settled"?"#34d399":e.type==="deposit_detected"?"#60a5fa":"#a78bfa"}}>{e.type}{e.auto_fixed&&" \u2705"}</span></td><td style={{padding:"3px 5px"}}>${e.amount?.toFixed(2)}</td><td style={{padding:"3px 5px",color:"#64748b",textTransform:"uppercase",fontSize:9}}>{e.rail}</td></tr>))}</tbody></table>)}
                        </div>
                    </div>)}

                </div>

                {/* SIDEBAR */}
                <div style={{width:260,borderLeft:"1px solid #1e2d3d",background:"#0d1117",overflow:"auto",padding:8}}>
                    <div style={{fontSize:9,fontWeight:600,color:"#64748b",textTransform:"uppercase",letterSpacing:1,marginBottom:6}}>Live Feed</div>
                    {feed.length===0?<div style={{color:"#374151",fontSize:10,textAlign:"center",padding:16}}>Waiting{"\u2026"}</div>:(feed.map(e=>(<div key={e.id} style={{padding:"3px 0",borderBottom:"1px solid rgba(30,45,61,0.25)",animation:"fi .3s ease"}}><div style={{display:"flex",alignItems:"center",gap:4}}><span style={{width:5,height:5,borderRadius:3,background:ec(e.type),flexShrink:0}}/><span style={{fontSize:9,color:"#c9d1d9",lineHeight:1.3}}>{e.msg}</span></div>{e.detail&&<div style={{fontSize:8,color:"#4b5563",marginLeft:9}}>{e.detail}</div>}</div>)))}
                </div>
            </div>
            <style>{`@keyframes fi{from{opacity:0;transform:translateY(-3px)}to{opacity:1;transform:translateY(0)}}@keyframes pulse{0%,100%{opacity:1}50%{opacity:.6}}`}</style>
        </div>
    );
}
