const { invoke } = window.__TAURI__.core;
const byId = id => document.getElementById(id);
let busy = false;
let srvEditingId = null;
let lastSrvStructure = '';
const recentViewState = new Map();
const RECENT_PAGE_SIZE = 20;

function describe(bytes) {
  const index = Math.min(4, Math.floor(Math.log(Math.max(bytes, 1)) / Math.log(1024)));
  return `${(bytes / 1024 ** index).toFixed(index ? 1 : 0)} ${['B','KiB','MiB','GiB','TiB'][index]}`;
}

function status(message, error = false) {
  byId('status').textContent = message;
  byId('status').classList.toggle('error', error);
}

function node(tag, text) {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
}

function ask(title, text) {
  const dialog = byId('taskConfirm');
  byId('taskTitle').textContent = title;
  byId('taskDetails').textContent = text;
  dialog.returnValue = '';
  return new Promise(resolve => {
    dialog.onclose = () => resolve(dialog.returnValue === 'yes');
    dialog.showModal();
  });
}

function setupTheme() {
  const select = byId('theme');
  const system = matchMedia('(prefers-color-scheme: dark)');
  function applyColors() {
    const preferred = system.matches ? 'dark' : 'light';
    document.documentElement.dataset.theme = select.value === 'system' ? preferred : select.value;
  }
  function applyWindowTheme() {
    const theme = select.value === 'system' ? null : select.value;
    invoke('set_theme', { theme }).catch(error => status(String(error), true));
  }
  try {
    const saved = localStorage.getItem('theme');
    if (saved === 'light' || saved === 'dark') select.value = saved;
  } catch (error) { status(String(error), true); }
  applyColors();
  if (select.value !== 'system') applyWindowTheme();
  system.addEventListener('change', applyColors);
  select.onchange = () => {
    applyColors();
    applyWindowTheme();
    try {
      localStorage.setItem('theme', select.value);
    } catch (error) { status(`配色偏好保存失败：${error}`, true); }
  };
}

async function refreshLog() {
  const rows = byId('logRows');
  byId('refreshLog').disabled = true;
  try {
    const entries = await invoke('sync_log');
    rows.replaceChildren(...entries.map(entry => {
      const row = document.createElement('article');
      const title = document.createElement('div');
      const time = node('small', new Date(entry.time * 1000).toLocaleString());
      const label = node('strong', `${entry.failed ? '失败' : '完成'} · ${entry.label}`);
      if (entry.failed) label.className = 'error';
      title.append(time, label);
      row.append(title, node('p', entry.message));
      return row;
    }));
    if (!entries.length) rows.append(node('p', '暂无同步日志'));
    rows.scrollTop = 0;
  } catch (error) {
    rows.replaceChildren(node('p', `读取日志失败：${error}`));
  } finally {
    byId('refreshLog').disabled = false;
  }
}

byId('showLog').onclick = () => {
  byId('history').showModal();
  refreshLog();
};
byId('refreshLog').onclick = refreshLog;
byId('history').onclose = () => byId('logRows').replaceChildren();

function resetServerFormFields() {
  srvEditingId = null;
  byId('formTitle').textContent = '新建双向任务';
  byId('srvName').value = '';
  byId('srvBundle').value = '';
  byId('srvAuto').checked = true;
  byId('srvPoll').value = '2000';
  byId('srvDlLimit').value = '0';
  byId('local').value = '';
  byId('scan').textContent = '保存任务';
  byId('srvBundleHint').textContent = '由服务端管理员运行 hoping-sync-server client invite --out 生成。令牌只从注册文件读取，不写入本机数据库。';
  byId('hint').textContent = '保存后请先「预览差异」核对两端差异，确认无误后再同步。删除策略跟随服务端 Space 设置。';
}

function openTaskForm(task = null) {
  resetServerFormFields();
  if (task) {
    const { job } = task;
    srvEditingId = task.id;
    byId('formTitle').textContent = '修改任务配置';
    byId('scan').textContent = '保存修改';
    byId('srvName').value = job.name;
    byId('srvBundle').value = job.bundle_path;
    byId('local').value = job.local_root;
    byId('srvAuto').checked = job.auto;
    byId('srvPoll').value = String(job.poll_ms);
    byId('srvDlLimit').value = String((job.download_limit_kbps || 0) / 1000);
    inspectTypedBundle();
  }
  byId('job').hidden = false;
  byId('newTaskBtn').hidden = true;
  byId('main').classList.add('form-open');
  byId('job').scrollIntoView({ block: 'nearest' });
  byId('srvName').focus();
}

function closeTaskForm(resetStatus = false) {
  resetServerFormFields();
  byId('job').hidden = true;
  byId('newTaskBtn').hidden = false;
  byId('main').classList.remove('form-open');
  if (resetStatus) status('已关闭表单。点击右上角「新建任务」创建新任务，或在卡片上修改配置。');
}

byId('newTaskBtn').onclick = () => openTaskForm();
byId('cancelTaskForm').onclick = () => closeTaskForm(true);

byId('job').onsubmit = async event => {
  event.preventDefault();
  if (busy) return;
  const input = {
    name: byId('srvName').value.trim(),
    bundle_path: byId('srvBundle').value.trim(),
    local_root: byId('local').value.trim(),
    auto: byId('srvAuto').checked,
    poll_ms: Number(byId('srvPoll').value) || 2000,
    download_limit_kbps: Math.round(Math.max(0, Number(byId('srvDlLimit').value) || 0) * 1000),
  };
  busy = true;
  byId('settings').disabled = true;
  byId('serverTasks').inert = true;
  try {
    const id = await invoke('save_server_task', { id: srvEditingId, input });
    closeTaskForm();
    await refreshServerTasks();
    status('任务已保存并收起表单。请点击卡片「预览差异」核对后再同步。');
    byId('serverTasks').querySelector(`[data-sid="${id}"]`)?.scrollIntoView({ block: 'nearest' });
  } catch (error) {
    status(String(error), true);
  } finally {
    busy = false;
    byId('settings').disabled = false;
    byId('serverTasks').inert = false;
  }
};



async function pickFolder(targetId) {
  try {
    const path = await invoke('folder');
    if (path) byId(targetId).value = path;
  } catch (error) { status(String(error), true); }
}

byId('pickLocal').onclick = () => pickFolder('local');

async function inspectTypedBundle() {
  const path = byId('srvBundle').value.trim();
  if (!path) return;
  try {
    const info = await invoke('inspect_server_bundle', { path });
    byId('srvBundleHint').textContent = `服务器 ${info.server_addr} · Space「${info.space_name}」 · 登记设备 ${info.device_name}。令牌不会写入数据库。`;
  } catch (error) {
    byId('srvBundleHint').textContent = `注册文件无效：${error}`;
  }
}

byId('pickSrvBundle').onclick = async () => {
  try {
    const info = await invoke('pick_server_bundle');
    if (info) {
      byId('srvBundle').value = info.path;
      byId('srvBundleHint').textContent = `服务器 ${info.server_addr} · Space「${info.space_name}」 · 登记设备 ${info.device_name}。令牌不会写入数据库。`;
    }
  } catch (error) { status(String(error), true); }
};
byId('srvBundle').addEventListener('change', inspectTypedBundle);

function srvPreviewText(preview) {
  return `待上传 ${preview.upload_files} 个（${describe(preview.upload_bytes)}） · 待下载 ${preview.download_files} 个（${describe(preview.download_bytes)}） · 冲突保留两份 ${preview.conflict_files} · 内容一致 ${preview.unchanged_files} 个`;
}

function formatRecentTime(sec) {
  if (!(Number(sec) > 0)) return '';
  const d = new Date(Number(sec) * 1000);
  const pad = n => String(n).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function recentAction(item) {
  if (item.direction === 'del_up') return { text: '删除 ↑', cls: 'del', title: '本机删除已同步到服务器' };
  if (item.direction === 'del_down') return { text: '删除 ↓', cls: 'del', title: '远端删除已在本机生效，本地副本移入回收目录' };
  if (item.direction === 'down') return { text: '下载 ↓', cls: 'down', title: '从服务器下载' };
  return { text: '上传 ↑', cls: 'up', title: '上传到服务器' };
}

const RECENT_META_COL_SPECS = [
  { label: '时间', cls: 'rtTime', width: 136, min: 126, max: 280 },
  { label: '来源', cls: 'rtSource', width: 120, min: 64, max: 360 },
  { label: '大小', cls: 'rtSize', width: 92, min: 76, max: 200 },
  { label: '操作', cls: 'rtActHead', width: 82, min: 78, max: 200 },
];
const RECENT_COL_WIDTHS_KEY = 'recentMetaColWidthsV1';
let recentMetaWidths = loadRecentMetaWidths();

function loadRecentMetaWidths() {
  const defaults = RECENT_META_COL_SPECS.map(s => s.width);
  try {
    const saved = JSON.parse(localStorage.getItem(RECENT_COL_WIDTHS_KEY) || 'null');
    if (Array.isArray(saved) && saved.length === defaults.length) {
      return RECENT_META_COL_SPECS.map((s, i) => {
        const n = Number(saved[i]);
        return Number.isFinite(n) ? Math.min(s.max, Math.max(s.min, Math.round(n))) : defaults[i];
      });
    }
  } catch (_) {}
  return defaults;
}

function applyMetaWidthsToTables(tables, widths) {
  const total = widths.reduce((a, b) => a + b, 0);
  for (const table of tables) {
    table.style.width = `${total}px`;
    const cols = table.querySelectorAll('colgroup col');
    widths.forEach((w, i) => { if (cols[i]) cols[i].style.width = `${w}px`; });
  }
}

function saveRecentMetaWidths() {
  try { localStorage.setItem(RECENT_COL_WIDTHS_KEY, JSON.stringify(recentMetaWidths)); } catch (_) {}
}

function buildRecentBox(task, view) {
  const all = Array.isArray(task.recent_files) ? task.recent_files : [];
  const box = document.createElement('div');
  box.className = 'srvRecent';

  const makeColgroup = () => {
    const colgroup = document.createElement('colgroup');
    for (let i = 0; i < RECENT_META_COL_SPECS.length; i++) colgroup.append(document.createElement('col'));
    return colgroup;
  };

  const head = document.createElement('div');
  head.className = 'srvRecentHead';
  const headPathClip = document.createElement('div');
  headPathClip.className = 'rtHeadPathClip';
  const headPathInner = node('div', '文件路径');
  headPathInner.className = 'rtHeadPathInner';
  headPathClip.append(headPathInner);
  const headMetaTable = document.createElement('table');
  headMetaTable.className = 'srvRecentTable rtMetaTable';
  const thead = document.createElement('thead');
  const headRow = document.createElement('tr');
  const startColResize = (e, handle, index, side) => {
    e.preventDefault();
    e.stopPropagation();
    const spec = RECENT_META_COL_SPECS[index];
    const startX = e.clientX;
    const startW = recentMetaWidths[index];
    const containerWidth = box.clientWidth;
    document.body.classList.add('rt-resizing');
    try { handle.setPointerCapture(e.pointerId); } catch (_) {}
    const onMove = ev => {
      const dx = ev.clientX - startX;
      const otherTotal = recentMetaWidths.reduce((sum, w, idx) => sum + (idx === index ? 0 : w), 0);
      const maxBySpace = Math.max(spec.min, containerWidth - 96 - otherTotal);
      const raw = side === 'left' ? startW - dx : startW + dx;
      const next = Math.min(spec.max, maxBySpace, Math.max(spec.min, Math.round(raw)));
      if (next === recentMetaWidths[index]) return;
      const updated = recentMetaWidths.slice();
      updated[index] = next;
      recentMetaWidths = updated;
      applyMetaWidthsToTables(document.querySelectorAll('.rtMetaTable'), recentMetaWidths);
    };
    const finish = () => {
      window.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', finish);
      window.removeEventListener('pointercancel', finish);
      document.body.classList.remove('rt-resizing');
      saveRecentMetaWidths();
    };
    window.addEventListener('pointermove', onMove);
    window.addEventListener('pointerup', finish);
    window.addEventListener('pointercancel', finish);
  };

  RECENT_META_COL_SPECS.forEach((spec, index) => {
    const th = node('th', spec.label);
    th.className = spec.cls;
    th.scope = 'col';
    const leftGrip = document.createElement('span');
    leftGrip.className = 'rtColResizer left';
    leftGrip.title = `拖动调整「${spec.label}」列宽（双击恢复默认）`;
    leftGrip.addEventListener('pointerdown', e => startColResize(e, leftGrip, index, 'left'));
    leftGrip.addEventListener('dblclick', e => {
      e.stopPropagation();
      const updated = recentMetaWidths.slice();
      updated[index] = spec.width;
      recentMetaWidths = updated;
      applyMetaWidthsToTables(document.querySelectorAll('.rtMetaTable'), recentMetaWidths);
      saveRecentMetaWidths();
    });
    th.append(leftGrip);
    if (index === RECENT_META_COL_SPECS.length - 1) {
      const rightGrip = document.createElement('span');
      rightGrip.className = 'rtColResizer right';
      rightGrip.title = `拖动调整「${spec.label}」列宽`;
      rightGrip.addEventListener('pointerdown', e => startColResize(e, rightGrip, index, 'right'));
      th.append(rightGrip);
    }
    headRow.append(th);
  });
  thead.append(headRow);
  headMetaTable.append(makeColgroup(), thead);
  head.append(headPathClip, headMetaTable);

  const body = document.createElement('div');
  body.className = 'srvRecentBody';
  const bodyRow = document.createElement('div');
  bodyRow.className = 'srvRecentBodyRow';
  const pathScroll = document.createElement('div');
  pathScroll.className = 'srvRecentPathScroll';
  const pathTable = document.createElement('table');
  pathTable.className = 'srvRecentTable rtPathTable';
  const pathBody = document.createElement('tbody');
  pathTable.append(pathBody);
  pathScroll.append(pathTable);

  const metaTable = document.createElement('table');
  metaTable.className = 'srvRecentTable rtMetaTable';
  metaTable.append(makeColgroup());
  const metaBody = document.createElement('tbody');
  metaTable.append(metaBody);

  bodyRow.append(pathScroll, metaTable);
  const more = node('div', '');
  more.className = 'srvRecentMore';
  body.append(bodyRow, more);
  box.append(head, body);
  applyMetaWidthsToTables([headMetaTable, metaTable], recentMetaWidths);

  const renderRows = () => {
    const slice = all.slice(0, view.count);
    const pathRows = [];
    const metaRows = [];
    for (const item of slice) {
      const ptr = document.createElement('tr');
      const nameTd = node('td', item.name);
      nameTd.className = 'rtPath';
      nameTd.title = item.name;
      ptr.append(nameTd);
      pathRows.push(ptr);

      const mtr = document.createElement('tr');
      const timeTd = node('td', formatRecentTime(item.time) || '—');
      timeTd.className = 'rtTime';
      const sourceTd = node('td', item.source || '—');
      sourceTd.className = 'rtSource';
      sourceTd.title = item.source || '';
      const sizeTd = node('td', describe(Number(item.size) || 0));
      sizeTd.className = 'rtSize';
      const action = recentAction(item);
      const actTd = node('td', action.text);
      actTd.className = `rtAct ${action.cls}`;
      actTd.title = action.title;
      mtr.append(timeTd, sourceTd, sizeTd, actTd);
      metaRows.push(mtr);
    }
    pathBody.replaceChildren(...pathRows);
    metaBody.replaceChildren(...metaRows);
    more.hidden = slice.length >= all.length;
    more.textContent = more.hidden ? '' : `向下滚动加载更多（已加载 ${slice.length} / ${all.length} 条）`;
  };

  const syncPathHead = () => {
    headPathInner.style.transform = `translateX(${-pathScroll.scrollLeft}px)`;
  };
  renderRows();
  let loadingMore = false;
  pathScroll.addEventListener('scroll', () => {
    view.scrollLeft = pathScroll.scrollLeft;
    syncPathHead();
  }, { passive: true });
  body.addEventListener('scroll', () => {
    view.scrollTop = body.scrollTop;
    if (!loadingMore && view.count < all.length && body.scrollTop + body.clientHeight >= body.scrollHeight - 48) {
      loadingMore = true;
      view.count = Math.min(all.length, view.count + RECENT_PAGE_SIZE);
      const top = body.scrollTop;
      const left = pathScroll.scrollLeft;
      renderRows();
      body.scrollTop = top;
      pathScroll.scrollLeft = left;
      syncPathHead();
      loadingMore = false;
    }
  }, { passive: true });
  requestAnimationFrame(() => {
    body.scrollTop = view.scrollTop;
    pathScroll.scrollLeft = view.scrollLeft;
    syncPathHead();
  });
  return box;
}

function recentViewFor(id) {
  if (!recentViewState.has(id)) {
    recentViewState.set(id, { count: RECENT_PAGE_SIZE, scrollTop: 0, scrollLeft: 0 });
  }
  return recentViewState.get(id);
}

function srvRow(task) {
  const row = document.createElement('article');
  row.dataset.sid = task.id;
  const job = task.job;
  const state = task.auto_running ? '自动同步中' : task.busy ? '处理中' : task.previewed ? '预览待确认' : task.initialized ? '已暂停' : '待首次预览';
  row.append(
    node('h2', `${job.name} · ${state}`),
    node('small', `${task.server_addr} · Space「${task.space_name}」 ⇄ ${job.local_root}${job.download_limit_kbps > 0 ? ` · 下载限速 ${(job.download_limit_kbps / 1000).toFixed(2)} Mbps` : ''}`),
    node('p', `${new Date(task.updated * 1000).toLocaleString()} · ${task.message}`),
  );
  if (task.summary) row.append(node('strong', task.summary));
  const recent = Array.isArray(task.recent_files) ? task.recent_files : [];
  if (recent.length) row.append(buildRecentBox(task, recentViewFor(task.id)));
  if (task.preview) {
    const box = document.createElement('div');
    box.className = 'srvPreview';
    box.append(node('div', `只读预览（未改动两端文件）：${srvPreviewText(task.preview)}`));
    if (task.preview.items.length) {
      const details = document.createElement('details');
      const names = { upload: '上传', download: '下载', conflict: '保留两份' };
      details.append(node('summary', `查看部分明细（前 ${task.preview.items.length} / ${task.preview.total_actions} 项）`));
      details.append(node('div', task.preview.items.slice(0, 15).map(i => `${names[i.action] || i.action} · ${i.path}（${describe(i.size)}）`).join('\n')));
      box.append(details);
    }
    row.append(box);
  }
  const actions = document.createElement('div');
  actions.className = 'actions';
  const addBtn = (label, action, primary = false, handler = null) => {
    const b = node('button', label);
    b.dataset.action = action;
    if (primary) b.className = 'primary';
    b.disabled = task.busy && !task.auto_running;
    b.onclick = () => handler ? handler() : srvAction(task, action, label);
    actions.append(b);
  };

  if (task.auto_running) {
    addBtn('暂停', 'srv-pause', false, () => srvAction(task, 'pause', '暂停'));
  } else if (task.busy) {
    addBtn('后台处理中…', 'srv-wait');
  } else {
    addBtn('预览差异', 'srv-preview', !task.previewed, () => srvAction(task, 'preview', '预览差异'));
    if (task.previewed) {
      const label = job.auto ? '确认并开启自动同步' : '确认并同步';
      addBtn(label, 'srv-confirm', true, () => srvAction(task, 'confirm', label));
      addBtn('取消预览', 'srv-cancel-preview', false, () => srvAction(task, 'cancel_preview', '取消预览'));
    } else if (task.initialized) {
      addBtn('启动自动同步', 'srv-start', true, () => srvAction(task, 'start', '启动自动同步'));
      addBtn('立即同步一次', 'srv-once', false, () => srvAction(task, 'once', '立即同步一次'));
    }
    addBtn('修改配置', 'srv-edit', false, () => openTaskForm(task));
    addBtn('移除任务', 'srv-remove', false, () => srvAction(task, 'remove', '移除任务'));
  }
  row.append(actions);
  return row;
}

async function srvAction(task, action, label) {
  let note = '';
  if (action === 'confirm') note = '开始双向同步；冲突保留两份，删除是否传播由服务端 Space 策略决定。';
  if (action === 'remove') note = '仅移除本任务及其本机索引，不删除两端文件。';
  if (note && !await ask(label, `${task.job.name}\n${task.job.local_root}\n${note}`)) return;
  try {
    await invoke('server_task_action', { id: task.id, action });
    await refreshServerTasks();
    status(action === 'preview' ? '正在只读预览对齐差异…' : `已执行「${label}」`);
  } catch (error) {
    status(String(error), true);
  }
}

async function refreshServerTasks() {
  try {
    const tasks = await invoke('list_server_tasks');
    const structure = JSON.stringify(tasks.map(task => {
      const { message, updated, ...rest } = task;
      return rest;
    }));
    if (structure !== lastSrvStructure) {
      const ids = new Set(tasks.map(task => task.id));
      for (const id of recentViewState.keys()) if (!ids.has(id)) recentViewState.delete(id);
      byId('serverTasks').replaceChildren(...tasks.map(srvRow));
      byId('srvCount').textContent = `${tasks.length} 项 · 自动运行 ${tasks.filter(t => t.auto_running).length}`;
      lastSrvStructure = structure;
    } else {
      for (const task of tasks) {
        const p = byId('serverTasks').querySelector(`[data-sid="${task.id}"] p`);
        if (p) {
          const text = `${new Date(task.updated * 1000).toLocaleString()} · ${task.message}`;
          if (p.textContent !== text) p.textContent = text;
        }
      }
    }
  } catch (error) {
    status(String(error), true);
  }
}

setInterval(() => { if (!byId('settings').disabled) refreshServerTasks(); }, 900);

closeTaskForm();
setupTheme();
invoke('app_version').then(version => {
  byId('appDesc').textContent = `自研内置引擎 · 跨设备文件同步 · v${version}`;
}).catch(() => {});
refreshServerTasks();
