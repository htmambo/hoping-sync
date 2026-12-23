const { invoke } = window.__TAURI__.core;
const byId = id => document.getElementById(id);
let busy = false;
let srvEditingId = null;
let lastSrvSerialized = '';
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

function buildRecentBox(task, view) {
  const all = Array.isArray(task.recent_files) ? task.recent_files : [];
  const box = document.createElement('div');
  box.className = 'srvRecent';
  const table = document.createElement('table');
  table.className = 'srvRecentTable';
  const thead = document.createElement('thead');
  const headRow = document.createElement('tr');
  for (const [label, cls] of [['文件路径', 'rtPath'], ['时间', 'rtTime'], ['版本', 'rtRev'], ['来源', 'rtSource'], ['大小', 'rtSize'], ['操作', 'rtActHead']]) {
    const th = node('th', label);
    th.className = cls;
    th.scope = 'col';
    headRow.append(th);
  }
  thead.append(headRow);
  const tbody = document.createElement('tbody');

  const renderRows = () => {
    const slice = all.slice(0, view.count);
    const rows = slice.map(item => {
      const tr = document.createElement('tr');
      const nameTd = node('td', item.name);
      nameTd.className = 'rtPath';
      const timeText = formatRecentTime(item.time);
      const revText = Number(item.rev) > 0 ? `rev ${item.rev}` : '—';
      nameTd.title = `${item.name}\n时间：${timeText || '—'} · 版本：${revText} · 来源：${item.source || '—'}`;
      const action = recentAction(item);
      const actTd = node('td', action.text);
      actTd.className = `rtAct ${action.cls}`;
      actTd.title = action.title;
      const sizeTd = node('td', describe(Number(item.size) || 0));
      sizeTd.className = 'rtSize';
      tr.append(nameTd, node('td', timeText || '—'), node('td', revText), node('td', item.source || '—'), sizeTd, actTd);
      return tr;
    });
    if (slice.length < all.length) {
      const moreRow = document.createElement('tr');
      moreRow.className = 'srvRecentMore';
      const td = node('td', `向下滚动加载更多（已加载 ${slice.length} / ${all.length} 条）`);
      td.colSpan = 6;
      moreRow.append(td);
      rows.push(moreRow);
    }
    tbody.replaceChildren(...rows);
  };

  renderRows();
  table.append(thead, tbody);
  box.append(table);
  let loadingMore = false;
  box.addEventListener('scroll', () => {
    view.scrollTop = box.scrollTop;
    view.scrollLeft = box.scrollLeft;
    if (!loadingMore && view.count < all.length && box.scrollTop + box.clientHeight >= box.scrollHeight - 48) {
      loadingMore = true;
      view.count = Math.min(all.length, view.count + RECENT_PAGE_SIZE);
      const top = box.scrollTop;
      const left = box.scrollLeft;
      renderRows();
      box.scrollTop = top;
      box.scrollLeft = left;
      loadingMore = false;
    }
  }, { passive: true });
  requestAnimationFrame(() => {
    box.scrollTop = view.scrollTop;
    box.scrollLeft = view.scrollLeft;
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
    node('small', `${task.server_addr} · Space「${task.space_name}」 ⇄ ${job.local_root}`),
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
    const serialized = JSON.stringify(tasks);
    if (serialized !== lastSrvSerialized) {
      const ids = new Set(tasks.map(task => task.id));
      for (const id of recentViewState.keys()) if (!ids.has(id)) recentViewState.delete(id);
      byId('serverTasks').replaceChildren(...tasks.map(srvRow));
      byId('srvCount').textContent = `${tasks.length} 项 · 自动运行 ${tasks.filter(t => t.auto_running).length}`;
      lastSrvSerialized = serialized;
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
