const reasons = {
  NOT_SENT:'尚未投递', DEAD:'投递重试耗尽', INVALID_OUTBOX:'投递记录无效',
  CENTER_UNAVAILABLE:'调度中心不可达', NOT_FOUND_OR_PURGED:'任务缺失或已清理',
  CENTER_CONFLICT:'中心记录冲突', WAITING:'等待触发', ACTIVE:'执行中', UNKNOWN:'执行结果未知',
  FAILED:'执行失败', TERMINAL:'任务已终止', OUTBOX_MISSING:'缺少投递记录',
  RECEIPT_CONFLICT:'回执不一致', RECEIPT_UNCONFIRMED:'回执待确认',
  SUCCESS_WITHOUT_RECEIPT:'成功但缺少业务回执', CONFIRMED:'已核实一致'
};

export function timeline(events,scheduledAt,esc,date,statuses) {
  const labels = {...statuses,SUBMITTED:'已提交',LEASE_EXPIRED:'执行租约到期',LATE_RESULT:'收到迟到结果',
    DELIVERY_REJECTED:'执行器拒收',DEADLINE_EXCEEDED:'超过时限',RECOVERY_BUDGET_EXHAUSTED:'核查次数耗尽'};
  const rows = [...events].sort((a,b)=>a.createdAt-b.createdAt).map(event=>{
    const ms = Number(event.createdAt)-Number(scheduledAt);
    const delta = Number.isFinite(ms) && scheduledAt ? (ms<0?'提前 '+(-ms):'计划后 '+ms)+' ms' : '';
    return `<li><time class="mono">${date(event.createdAt)}<small>${delta}</small></time>
      <strong>${esc(labels[event.eventType]||event.eventType)}</strong>
      <span>${esc(event.detail)}${event.attemptId?`<small>尝试 ${esc(event.attemptId)}</small>`:''}</span></li>`;
  });
  return `<ol class="event-list trace">${rows.join('')||'<li>暂无事件</li>'}</ol>`;
}

export function operationsPages({$,state,api,table,heading,empty,esc,can,query,date,groupOptions,toast,showError}) {
  let generation = 0;
  const refresh = '<button class="quiet compact" id="ops-refresh">刷新</button>';
  const ref = id => `<span class="mono" title="${esc(id)}">${esc(id.slice(0,8))}…${esc(id.slice(-4))}</span>`;

  function row(issue,open) {
    const link = issue.taskId ? `<a href="#task/${encodeURIComponent(issue.taskId)}" data-task="${esc(issue.taskId)}">${ref(issue.taskId)}</a>` : '尚未关联';
    const take = open && can('task:resolve') && !issue.assignee
      ? `<button class="quiet compact" data-take="${esc(issue.outboxId)}">认领</button>` : esc(issue.assignee||'—');
    return `<tr><td><strong>${esc(reasons[issue.finding]||issue.finding)}</strong><small>工单 ${ref(issue.outboxId)}</small></td>
      <td>${link}</td><td>${date(issue.firstSeenAt)}<small>最近 ${date(issue.lastSeenAt)}</small></td><td>${take}</td></tr>`;
  }

  async function board() {
    if (!state.operationsEnabled || !can('task:read')) throw Error('请确认已开启运维功能并拥有任务读取权限。');
    if (!state.groups.length) {
      $('#page').innerHTML=empty('暂无授权分组','请联系管理员分配执行器分组。');
      return;
    }
    const page = state.issuePage ??= {groupId:state.groups[0].id,status:'OPEN',offset:0};
    const {groupId,status,offset} = page;
    const seq = ++generation;
    const data = await api('/operations?'+query({groupId,state:status,offset}));
    if (seq!==generation || state.page!=='operations' || state.issuePage!==page) return;
    const open = status==='OPEN';
    const total = open ? data.open : data.resolved;
    const stale = !data.feed || data.now-data.feed.receivedAt>30000;
    const feed = data.feed ? `上报于 ${date(data.feed.receivedAt)} · 最近完成对账 ${date(data.feed.completedAt)}` : '尚未收到该应用的对账上报';
    const rows = data.items.map(item=>row(item,open));
    $('#page').innerHTML = heading('异常与对账','认领后由负责人跟进。点击任务 ID 查看执行时间线。',refresh)
      + `<div class="toolbar ops-tools"><label>执行器分组<select id="issue-group">${groupOptions()}</select></label>
        <div class="ops-tabs"><button aria-pressed="${open}" data-filter="OPEN">待处理 ${Number(data.open)}</button>
        <button aria-pressed="${!open}" data-filter="RESOLVED">已收敛 ${Number(data.resolved)}</button></div></div>
        <div class="ops-feed"><span class="badge ${stale?'warn':'good'}">${stale?'上报待检查':'近期有上报'}</span>${feed}</div>
        <div class="issues">${rows.length ? table(['对账差异','任务 ID','首次发现','负责人'],rows)
        : empty(stale?'当前没有记录，数据可能不完整':open?'暂无待处理工单':'暂无已收敛工单',
          stale?'请检查业务端的对账和上报配置。':'这里只展示已同步的差异。')}</div>
        <div class="ops-pager"><span>共 ${Number(total)} 条</span>
        <button class="quiet compact" id="older" ${offset?'':'disabled'}>上一页</button>
        <button class="quiet compact" id="newer" ${offset+20<total && offset<100000?'':'disabled'}>下一页</button></div>`;
    const reload = changes=>{
      Object.assign(page,changes);
      board().catch(showError);
    };
    $('#issue-group').value=groupId;
    $('#issue-group').onchange=e=>reload({groupId:e.target.value,offset:0});
    $('#ops-refresh').onclick=()=>reload({});
    $('#older').onclick=()=>reload({offset:offset-20});
    $('#newer').onclick=()=>reload({offset:offset+20});
    document.querySelectorAll('[data-filter]').forEach(b=>b.onclick=()=>reload({status:b.dataset.filter,offset:0}));
    document.querySelectorAll('[data-task]').forEach(a=>a.onclick=()=>{page.task=a.dataset.task;});
    document.querySelectorAll('[data-take]').forEach(b=>b.onclick=async()=>{
      const item = data.items.find(i=>i.outboxId===b.dataset.take);
      b.disabled=true;
      try {
        await api('/operations/take',{method:'POST',body:{groupId,outboxId:item.outboxId,revision:item.revision}});
        toast('已认领工单');
      } catch (err) { toast(err.message); }
      if (state.page==='operations' && state.issuePage===page) reload({});
    });
  }

  async function cluster() {
    if (!state.user?.admin || !state.operationsEnabled) throw Error('查看集群拓扑需要开启运维功能并使用管理员账号。');
    const seq=++generation;
    const [data,workers]=await Promise.all([api('/operations/cluster'),api('/executors')]);
    if(seq!==generation || state.page!=='cluster' || !state.user) return;
    const live=s=>s.owner && s.leaseUntil>data.now;
    const slots=data.slots.filter(live);
    const nodes=data.nodes.map(n=>{
      const stale=data.now-n.heartbeat>15000;
      return `<tr><td>${ref(n.id)}</td><td><span class="badge ${stale?'warn':'good'}">${stale?'心跳过期':'近期在线'}</span></td>
        <td>${date(n.lastScan)}</td><td>${Number(n.pending)}</td><td>${Number(n.failures)}</td>
        <td>${n.sharded?slots.filter(s=>s.owner===n.id).length:'共享'}</td></tr>`;
    });
    const cells=data.slots.map(s=>`<button class="slot" data-slot="${Number(s.id)}" aria-pressed="false"
      aria-label="分片 ${Number(s.id)}，${live(s)?'有效':'无有效租约'}" data-live="${!!live(s)}">${Number(s.id)}</button>`);
    $('#page').innerHTML=heading('集群拓扑','中心近 24 小时的心跳记录，最多展示 256 个节点。',refresh)
      + `<div class="section-heading"><h2>调度中心</h2><a href="#executors">查看执行器实例（${workers.length}）</a></div>`
      + table(['节点','心跳','最近扫描','轮内任务','派发失败累计','分片'],nodes)
      + (data.sharded ? `<div class="section-heading"><h2>分片租约</h2><span>${slots.length} / 64 有效</span></div>
        <div class="slots">${cells.join('')}</div><p id="slot-info" role="status">选择分片查看持有节点、任期和租约截止时间。</p>`
        : '<p class="muted">当前为共享调度模式，未启用分片租约。</p>');
    $('#ops-refresh').onclick=()=>cluster().catch(showError);
    document.querySelectorAll('[data-slot]').forEach(b=>b.onclick=()=>{
      const slot=data.slots.find(s=>s.id===Number(b.dataset.slot));
      document.querySelectorAll('[data-slot]').forEach(el=>el.setAttribute('aria-pressed',String(el===b)));
      $('#slot-info').textContent=`分片 ${slot.id} · ${live(slot)?slot.owner:'无有效持有者'} · 任期 ${slot.epoch} · 到期 ${date(slot.leaseUntil)}`;
    });
  }
  return {board,cluster};
}
