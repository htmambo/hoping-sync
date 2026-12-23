const { invoke, Channel } = window.__TAURI__.core;
const byId = id => document.getElementById(id);
const mode = () => byId('job').elements.mode.value;
const policy = byId('status').textContent;
const emptyText = byId('empty').textContent;
let planned = null;
let matches = [];
let shown = 0;
let busy = false;
const both = () => mode() === 'both';
const isServer = () => mode() === 'server';
const taskPolicy = '双端修改不同时，对端版本保留原名，本机版本按设备名另存到同一目录并同步。历史版本在 .hoping-sync-versions。';
let lastTasks = '';
let refreshVersion = 0;
let initialLoad = true;
let selectedTask = null;
let editing = false;
let wasServerMode = false;
let srvEditingId = null;
let srvMigrateFrom = null;
let lastSrvSerialized = "";
const newFilters = { system: true, temporary: true, empty: false, dot_files: true, dot_dirs: true, exclude: [] };
let filters = newFilters;
const filterInputs = { system: 'system', temporary: 'temporary', empty: 'emptyFiles', dot_files: 'dotFiles', dot_dirs: 'dotDirs' };

byId('openFilters').onclick = () => {
  const viewing = selectedTask !== null && !editing;
  for (const [key, id] of Object.entries(filterInputs)) {
    byId(id).checked = filters[key];
    byId(id).disabled = viewing;
  }
  byId('exclude').value = filters.exclude.join('\n');
  byId('exclude').readOnly = viewing;
  byId('applyFilters').hidden = viewing;
  byId('cancelFilters').textContent = viewing ? '关闭' : '取消';
  byId('filters').returnValue = '';
  byId('filters').showModal();
};

byId('filters').onclose = () => {
  if (byId('filters').returnValue !== 'apply') return;
  const exclude = byId('exclude').value.split('\n').map(line => line.trim()).filter(Boolean);
  filters = { exclude: [...new Set(exclude)] };
  for (const [key, id] of Object.entries(filterInputs)) filters[key] = byId(id).checked;
  initialLoad = false;
  invalidate();
};

function readJob() {
  return { mode: mode(), local: byId('local').value, other: byId('other').value,
    user: byId('user').value.trim(), host: byId('host').value.trim(), port: Number(byId('port').value) || 22 };
}

function describe(bytes) {
  const index = Math.min(4, Math.floor(Math.log(Math.max(bytes, 1)) / Math.log(1024)));
  return `${(bytes / 1024 ** index).toFixed(index ? 1 : 0)} ${['B','KiB','MiB','GiB','TiB'][index]}`;
}

function status(message, error = false) {
  byId('status').textContent = message;
  byId('status').classList.toggle('error', error);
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

function showMore() {
  for (const entry of matches.slice(shown, shown + 150)) {
    const row = document.createElement('div');
    row.className = 'row';
    const name = document.createElement('bdi');
    name.textContent = entry.path;
    const size = document.createElement('small');
    size.textContent = describe(entry.bytes);
    row.append(name, size);
    byId('rows').append(row);
    shown++;
  }
  byId('more').hidden = shown >= matches.length;
}

function render() {
  const query = byId('filter').value.toLowerCase();
  matches = planned?.entries.filter(entry => entry.path.toLowerCase().includes(query)) || [];
  shown = 0;
  byId('rows').replaceChildren();
  byId('list').scrollTop = 0;
  byId('empty').hidden = matches.length > 0;
  byId('empty').textContent = !planned ? emptyText : planned.count ? '未找到匹配项' : '没有待新增的普通文件。已有文件未比较内容。';
  byId('stats').textContent = planned ? `共 ${planned.count} 个 · ${describe(planned.bytes)}` : '';
  byId('filter').hidden = !planned?.count;
  byId('copy').disabled = busy || !planned?.count;
  byId('copy').textContent = planned?.count ? `复制全部 ${planned.count} 项` : '开始复制';
  showMore();
}

function invalidate() {
  planned = null;
  byId('filter').value = '';
  status(both() ? taskPolicy : policy);
  render();
}

function changeMode() {
  if (isServer()) {
    if (!wasServerMode && !srvMigrateFrom && !srvEditingId) resetServerFormFields();
    wasServerMode = true;
    changeServerView();
    return;
  }
  if (wasServerMode) resetServerFormFields();
  wasServerMode = false;
  byId('serverOptions').hidden = true;
  byId('serverTaskPanel').hidden = true;
  byId('otherPath').hidden = false;
  const viewing = selectedTask !== null && !editing;
  const offline = mode() === 'local' || (both() && byId('peer').value === 'local');
  const download = mode() === 'download';
  byId('taskOptions').hidden = byId('taskPanel').hidden = !both();
  byId('oneWay').hidden = byId('copy').hidden = both();
  for (const radio of byId('job').elements.mode) radio.disabled = editing;
  for (const input of byId('taskOptions').querySelectorAll('input,select')) input.disabled = viewing || !both();
  for (const input of byId('settings').querySelectorAll('.path input, .path button')) input.disabled = viewing;
  byId('taskName').required = byId('interval').required = both();
  byId('auditHours').parentElement.hidden = offline;
  byId('auditHours').disabled = viewing || offline || !both();
  byId('auditHours').required = both() && !offline;
  for (const id of ['packSmall', 'chunkLarge']) {
    byId(id).parentElement.hidden = offline;
    byId(id).disabled = viewing || offline || !both();
  }
  byId('watch').parentElement.hidden = !offline;
  byId('useDevice').hidden = viewing || !byId('device').defaultValue;
  byId('cancelEdit').hidden = !editing;
  byId('scan').textContent = both() ? '保存任务' : '预览差异';
  byId('connection').hidden = offline;
  for (const input of byId('connection').querySelectorAll('input')) input.disabled = viewing || offline;
  byId('pickOther').hidden = !offline;
  byId('localLabel').textContent = download ? '本机目标' : '本机来源';
  byId('otherLabel').textContent = offline ? '本机目标' : download ? 'NAS 来源' : 'NAS 目标';
  byId('other').value = '';
  byId('other').placeholder = offline ? '选择另一个目录' : '例如 /vol1/1000/备份';
  byId('hint').textContent = offline ? '离线模式 · 将来源文件夹里的内容复制到目标文件夹。' : 'SSH + rsync · 请先核实主机密钥，按系统提示认证。请使用已存在的目录。';
  if (both()) {
    byId('localLabel').textContent = '本机目录';
    byId('otherLabel').textContent = offline ? '对端目录' : 'NAS 目录';
    if (viewing) {
      byId('scan').textContent = '新建任务';
      byId('hint').textContent = '已保存的任务配置。点击任务卡片的「修改配置」可编辑。';
    } else if (editing) {
      byId('scan').textContent = '保存修改';
      byId('hint').textContent = `正在修改「${selectedTask.job.name}」。保存后原预览将失效。`;
      if (selectedTask.enabled) byId('hint').textContent += ' 编辑期间按原配置自动同步。';
    } else {
      byId('hint').textContent = '默认恢复误删，各端请使用相同的删除策略。';
    }
    if (!offline) byId('hint').textContent += ' 预览和同步时会通过 SSH 自动安装、更新并启动 NAS Agent。自动同步需配置免交互认证。';
    updateSchedule();
  }
  invalidate();
}

function updateSchedule() {
  if (!both()) return;
  const viewing = selectedTask !== null && !editing;
  const automatic = byId('automatic').checked;
  for (const field of ['interval', 'auditHours', 'watch']) {
    const input = byId(field);
    input.disabled = viewing || !automatic || input.parentElement.hidden;
  }
  if (!viewing && automatic) {
    byId('scan').textContent = selectedTask?.initialized && !endpointsChanged(readJob())
      ? '保存并自动同步' : '保存并预览';
  } else if (!viewing) {
    byId('scan').textContent = editing ? '保存修改' : '保存任务';
  }
}

function showTask(task, edit = false) {
  const job = task?.job;
  selectedTask = task ?? null;
  filters = job?.filters ?? newFilters;
  editing = edit;
  for (const button of byId('tasks').querySelectorAll('button')) {
    button.disabled = lockAction(button.closest('article').dataset.id, button.dataset.action);
  }
  byId('taskName').value = job?.name ?? '';
  byId('device').value = job?.device ?? byId('device').defaultValue;
  byId('automatic').checked = !job || job.sync_mode === 'automatic';
  byId('interval').value = job?.minutes ?? byId('interval').defaultValue;
  byId('auditHours').value = job?.audit_hours ?? byId('auditHours').defaultValue;
  byId('watch').checked = job?.watch ?? false;
  byId('propagate').checked = job?.delete_propagation ?? false;
  byId('packSmall').checked = job?.pack_small_files ?? false;
  byId('chunkLarge').checked = job?.chunk_large_files ?? false;
  byId('local').value = job?.local ?? '';
  if (job) {
    byId('peer').value = job.nas ? 'nas' : 'local';
    if (job.nas) {
      for (const field of ['host', 'user', 'port']) byId(field).value = job[field];
    }
  }
  changeMode();
  byId('other').value = job?.other ?? '';
  updateSchedule();
}

function lockAction(id, action) {
  return editing && (String(selectedTask.id) === id || action === 'view' || action === 'edit');
}

async function loadDeviceName() {
  try {
    const device = await invoke('device_name');
    byId('device').defaultValue = device;
    if (!selectedTask && !byId('device').value) byId('device').value = device;
    byId('useDevice').hidden = !!selectedTask && !editing;
  } catch (error) { status(String(error), true); }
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

function reportText(report) {
  if (!report) return '';
  let text = `本机 → 对端 ${report.uploaded} · 对端 → 本机 ${report.downloaded} · ${describe(report.bytes)} · 冲突 ${report.conflicts} · 保护删除 ${report.protected_deletions} · 回收 ${report.recycled}`;
  if (report.planned_dirs) text += ` · 待检查空目录 ${report.planned_dirs}`;
  if (report.removed_dirs) text += ` · 清理空目录 ${report.removed_dirs}`;
  if (report.corrected_times) text += ` · 校正 NAS 修改时间 ${report.corrected_times}`;
  return text;
}

function paths(job) {
  return `${job.local} ⇄ ${job.nas ? `${job.user}@${job.host}:${job.port} ` : ''}${job.other}`;
}

function endpointsChanged(job) {
  const previous = selectedTask?.job;
  if (!previous) return false;
  const nas = byId('peer').value === 'nas';
  const fields = nas ? ['local', 'other', 'host', 'user', 'port'] : ['local', 'other'];
  return nas !== previous.nas || fields.some(field => job[field] !== previous[field]);
}

function scheduleText(job) {
  return `每 ${job.minutes} 分钟${job.nas ? '查询 NAS 变更' : '同步一次'}。${job.nas || job.watch ? '同时监听本机变化。' : ''}关闭窗口后继续运行，下次启动应用时自动恢复。`;
}

async function saveTask() {
  const previous = selectedTask?.job;
  const automatic = byId('automatic').checked;
  const inactiveMode = previous?.sync_mode === 'paused' ? 'paused' : 'manual';
  const job = { ...readJob(), name: byId('taskName').value.trim(), device: byId('device').value.trim(), nas: byId('peer').value === 'nas',
    sync_mode: automatic ? 'automatic' : inactiveMode, filters,
    watch: byId('peer').value === 'nas' || byId('watch').checked, delete_propagation: byId('propagate').checked,
    pack_small_files: byId('packSmall').checked, chunk_large_files: byId('chunkLarge').checked,
    minutes: Number(byId('interval').value), audit_hours: byId('peer').value === 'nas' ? Number(byId('auditHours').value) : 24 };
  const moved = endpointsChanged(job);
  const needsPreview = !selectedTask?.initialized || moved;
  if (moved && selectedTask.initialized) {
    const detail = `${paths(previous)}\n改为\n${paths(job)}\n保存会清除原同步基线。新位置需重新预览并确认首次同步。`;
    if (!await ask('更改同步位置？', detail)) return;
  }
  if (job.delete_propagation && (moved || !previous?.delete_propagation)) {
    const detail = `${paths(job)}\n单端删除后，对端未修改的文件会移入隐藏的 .hoping-sync-trash 目录。删除整个目录时，对端对应的目录会在清空后移除。`;
    if (!await ask('开启删除传播？', detail)) return;
  }
  if (automatic && !needsPreview && !selectedTask.enabled) {
    if (!await ask('保存并启动自动同步？', `${paths(job)}\n${scheduleText(job)}${job.delete_propagation ? '\n已开启删除传播。' : ''}`)) return;
  }
  byId('settings').disabled = true;
  byId('tasks').inert = true;
  try {
    const id = await invoke('save_task', { id: selectedTask?.id ?? null, job, previousMode: previous?.sync_mode ?? null });
    await refreshTasks(id);
    if (automatic) status(needsPreview ? '请核对预览结果。首次确认同步成功后将自动运行。' : `自动同步已启用。${scheduleText(job)}`);
    else status('任务已保存。点击「预览差异」核对操作。');
    byId('tasks').querySelector(`[data-id="${id}"]`)?.scrollIntoView({ block: 'nearest' });
  } catch (error) { status(String(error), true); }
  finally {
    byId('settings').disabled = false;
    byId('tasks').inert = false;
  }
}

async function taskAction(task, action, title) {
  const { job, id, report } = task;
  let note = '';
  if (action === 'sync') note = `执行全部预览操作（包括未展示的路径）。\n${reportText(report)}\n${taskPolicy}`;
  if (action === 'sync' && job.sync_mode === 'automatic') note += `\n本次成功后启动自动同步。${scheduleText(job)}`;
  if (action === 'start') note = scheduleText(job);
  if (action === 'remove') note = '仅移除任务、同步基线和记录，不删除两端文件。';
  if (note && !await ask(title, `${job.name}\n${paths(job)}\n${note}\n${job.delete_propagation && action !== 'remove' ? '已开启删除传播，文件可能移入回收目录。' : ''}`)) return;
  try {
    await invoke('task_action', { id, action });
    status(taskPolicy);
    await refreshTasks();
  } catch (error) { status(String(error), true); }
}

function node(tag, text) {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
}

function taskRow(task) {
  const { job, report, busy, enabled, previewed, initialized } = task;
  const row = document.createElement('article');
  row.dataset.id = task.id;
  const automatic = job.sync_mode === 'automatic';
  const paused = job.sync_mode === 'paused';
  let state = paused ? '已暂停' : '手动同步';
  if (automatic) {
    const discovery = job.nas ? ' + 双端监听' : job.watch ? ' + 监听' : '';
    state = `${enabled ? '自动同步中' : '自动同步 · 待首次确认'} · 每 ${job.minutes} 分钟${discovery}`;
  }
  row.append(node('h2', `${job.name} · ${state} · ${job.delete_propagation ? '传播删除' : '删除保护'}`),
    node('small', `${job.device} · ${paths(job)}`), node('p', busy ? task.message : `${new Date(task.updated * 1000).toLocaleString()} · ${task.message}`));
  let details;
  if (!busy && report) {
    row.append(node('strong', reportText(report)));
    if (report.messages.length) {
      details = document.createElement('details');
      details.open = previewed || !!byId('tasks').querySelector(`[data-id="${task.id}"] details[open]`);
      details.append(node('summary', '操作明细'), node('div', report.messages.join('\n')));
    }
  }
  const actions = document.createElement('div');
  actions.className = 'actions';
  function button(label, action, primary = false) {
    const control = node('button', label);
    control.dataset.action = action;
    control.disabled = lockAction(row.dataset.id, action);
    if (primary) control.className = 'primary';
    control.onclick = () => {
      if (action === 'migrate') { switchToMigration(task); return; }
      if (action !== 'view' && action !== 'edit') return taskAction(task, action, label);
      showTask(task, action === 'edit');
      byId('taskOptions').scrollIntoView({ block: 'nearest' });
    };
    actions.append(control);
  }
  if (busy) button('停止并暂停', 'pause');
  else if (enabled) {
    button('立即同步', 'now', true);
    button('暂停', 'pause');
    button('修改配置', 'edit');
  } else {
    button('预览差异', 'preview', !previewed);
    if (previewed) {
      button(automatic ? '确认同步并开启自动同步' : '确认并立即同步', 'sync', true);
      button('取消预览', 'cancel_preview');
    } else if (initialized) button(paused ? '恢复自动同步' : '启动自动同步', 'start');
    if (job.nas) button('迁移到服务器', 'migrate');
    button('修改配置', 'edit');
    button('移除任务', 'remove');
  }
  button('查看配置', 'view');
  row.append(actions);
  if (details) row.append(details);
  return row;
}

async function refreshTasks(savedId = null) {
  if (!both()) return;
  const version = ++refreshVersion;
  try {
    const tasks = await invoke('list_tasks');
    if (!both() || version !== refreshVersion) return;
    const serialized = JSON.stringify(tasks.map(task => task.busy ? { ...task, message: null, report: null } : task));
    if (savedId !== null) showTask(tasks.find(task => task.id === savedId));
    else if (initialLoad && tasks.length) showTask(tasks.at(-1));
    else if (selectedTask) {
      const current = tasks.find(task => task.id === selectedTask.id);
      if (!current) showTask(null);
      else if (!editing) {
        selectedTask = current;
        byId('automatic').checked = current.job.sync_mode === 'automatic';
      }
    }
    initialLoad = false;
    if (serialized === lastTasks) {
      for (const task of tasks) {
        if (!task.busy) continue;
        const message = byId('tasks').querySelector(`[data-id="${task.id}"] p`);
        if (message.textContent !== task.message) message.textContent = task.message;
      }
      return;
    }
    byId('tasks').replaceChildren(...tasks.map(taskRow));
    byId('taskCount').textContent = `${tasks.length} 项 · 已启用 ${tasks.filter(task => task.enabled).length}`;
    lastTasks = serialized;
  } catch (error) {
    if (savedId !== null) throw error;
    status(String(error), true);
  }
}

setInterval(() => { if (!byId('settings').disabled) refreshTasks(); }, 900);
setInterval(() => { if (!byId('settings').disabled && isServer()) refreshServerTasks(); }, 900);

async function pick(input) {
  initialLoad = false;
  try {
    const path = await invoke('folder');
    if (path) {
      byId(input).value = path;
      if (isServer()) {
        status('已选择本机目录，可保存任务后预览对齐差异');
        return;
      }
      if (both()) updateSchedule();
      invalidate();
    }
  } catch (error) { status(String(error), true); }
}

async function run(copy) {
  if (busy || (copy && !planned?.count)) return;
  const job = readJob();
  busy = true;
  if (!copy) invalidate();
  byId('settings').disabled = true;
  byId('copy').disabled = true;
  const bar = byId('progress');
  bar.hidden = false;
  bar.removeAttribute('value');
  status(copy ? '正在复制，请勿关闭窗口…' : '正在比对目录，不会写入文件…');
  try {
    if (!copy) {
      planned = await invoke('preview', { job });
      status(policy);
    } else {
      const total = planned.count;
      const progress = new Channel();
      progress.onmessage = current => {
        bar.max = total;
        bar.value = current.count;
        status(`已传输 ${current.count} / ${total} · ${describe(current.bytes)} · ${current.entries[0].path}`);
      };
      const result = await invoke('transfer', { job, progress });
      status(`复制完成：新增 ${result.count} 个文件 · ${describe(result.bytes)}。${total !== result.count ? '部分路径已跳过，请重新预览。' : ''}`);
    }
  } catch (error) {
    status(`${copy ? '部分文件可能已复制，请重新预览。\n' : ''}${error}`, true);
  } finally {
    if (copy) { planned = null; byId('filter').value = ''; }
    busy = false;
    bar.hidden = true;
    byId('settings').disabled = false;
    render();
  }
}

byId('job').oninput = event => {
  initialLoad = false;
  if (event.target.name === 'mode') {
    if (selectedTask) showTask(null);
    else changeMode();
    if (isServer()) refreshServerTasks();
    else if (both()) refreshTasks();
    return;
  }
  if (isServer()) return;
  if (event.target.id === 'peer') changeMode();
  else {
    if (both()) updateSchedule();
    invalidate();
  }
};
byId('pickLocal').onclick = () => pick('local');
byId('pickOther').onclick = () => pick('other');
byId('useDevice').onclick = () => {
  initialLoad = false;
  byId('device').value = byId('device').defaultValue;
  invalidate();
};
byId('cancelEdit').onclick = () => showTask(selectedTask);
byId('job').onsubmit = event => {
  event.preventDefault();
  if (isServer()) { saveServerTask(); return; }
  if (!both()) run(false);
  else if (selectedTask && !editing) showTask(null);
  else saveTask();
};
byId('filter').oninput = render;
byId('more').onclick = showMore;
byId('copy').onclick = () => {
  const job = readJob();
  const other = job.mode === 'local' ? job.other : `${job.user}@${job.host}:${job.port} ${job.other}`;
  const [from, to] = job.mode === 'download' ? [other, job.local] : [job.local, other];
  byId('details').textContent = `来源：${from}\n目标：${to}\n全部 ${planned.count} 个文件 · ${describe(planned.bytes)}（筛选仅影响显示）`;
  byId('confirm').returnValue = '';
  byId('confirm').showModal();
};
byId('confirm').onclose = () => { if (byId('confirm').returnValue === 'yes') run(true); };
byId('showLog').onclick = () => {
  byId('history').showModal();
  refreshLog();
};
byId('refreshLog').onclick = refreshLog;
byId('history').onclose = () => byId('logRows').replaceChildren();

function resetServerFormFields() {
  srvEditingId = null;
  srvMigrateFrom = null;
  byId('srvName').value = '';
  byId('srvBundle').value = '';
  byId('srvAuto').checked = true;
  byId('srvPoll').value = '2000';
  byId('srvMigrationBanner').hidden = true;
  byId('srvMigrationBanner').textContent = '';
  byId('cancelSrvEdit').hidden = true;
  byId('srvBundleHint').textContent = '由服务端管理员运行 hoping-sync-server client invite --out 生成。令牌只从注册文件读取，不写入本机数据库。';
}

function changeServerView() {
  byId('serverOptions').hidden = false;
  byId('serverTaskPanel').hidden = false;
  for (const id of ['taskOptions', 'taskPanel', 'oneWay', 'connection', 'otherPath', 'cancelEdit']) byId(id).hidden = true;
  byId('localPath').hidden = false;
  byId('copy').hidden = true;
  for (const input of byId('taskOptions').querySelectorAll('input,select')) input.disabled = true;
  for (const input of byId('connection').querySelectorAll('input')) input.disabled = true;
  byId('other').disabled = true;
  byId('local').disabled = false;
  byId('local').required = true;
  byId('pickLocal').disabled = false;
  byId('localLabel').textContent = '本机目录';
  byId('scan').disabled = false;
  byId('scan').textContent = srvEditingId ? '保存修改' : (srvMigrateFrom ? '创建迁移任务' : '保存服务器任务');
  byId('cancelSrvEdit').hidden = !srvEditingId && !srvMigrateFrom;
  byId('hint').textContent = '服务器高速模式：TLS 1.3 加密、断点续传、长轮询推送。';
  byId('srvMigrationBanner').hidden = !srvMigrateFrom;
  refreshServerTasks();
}

function switchToMigration(task) {
  document.querySelector('input[name="mode"][value="server"]').checked = true;
  resetServerFormFields();
  srvMigrateFrom = task.id;
  byId('srvName').value = `${task.job.name}（高速）`.slice(0, 64);
  byId('local').value = task.job.local;
  const banner = byId('srvMigrationBanner');
  banner.textContent = `正在从旧 NAS 任务「${task.job.name}」迁移\n本机目录锁定为：${task.job.local}\n保存后旧任务自动暂停并完整保留原同步基线。请在新卡片先点「预览差异」（只读）再确认同步；迁移后也可随时点击「回退迁移」。`;
  banner.hidden = false;
  changeMode();
  byId('serverOptions').scrollIntoView({ block: 'nearest' });
}

async function saveServerTask() {
  const input = {
    name: byId('srvName').value.trim(),
    bundle_path: byId('srvBundle').value.trim(),
    local_root: byId('local').value.trim(),
    auto: byId('srvAuto').checked,
    poll_ms: Number(byId('srvPoll').value) || 2000,
  };
  byId('settings').disabled = true;
  byId('serverTasks').inert = true;
  try {
    const id = await invoke('save_server_task', { id: srvEditingId, input, migrateFrom: srvMigrateFrom });
    const wasMigrate = srvMigrateFrom !== null;
    resetServerFormFields();
    byId('local').value = '';
    changeServerView();
    await refreshServerTasks();
    status(wasMigrate ? '迁移任务已创建且旧任务已暂停（基线保留）。请点击新卡片的「预览差异」。' : '服务器任务已保存。请点击卡片「预览差异」核对后再同步。');
    byId('serverTasks').querySelector(`[data-sid="${id}"]`)?.scrollIntoView({ block: 'nearest' });
  } catch (error) {
    status(String(error), true);
  } finally {
    byId('settings').disabled = false;
    byId('serverTasks').inert = false;
  }
}

async function inspectTypedBundle() {
  const path = byId('srvBundle').value.trim();
  if (!path || !isServer()) return;
  try {
    const info = await invoke('inspect_server_bundle', { path });
    byId('srvBundleHint').textContent = `服务器 ${info.server_addr} · Space「${info.space_name}」 · 登记设备 ${info.device_name}。令牌不会写入数据库。`;
  } catch (error) {
    byId('srvBundleHint').textContent = `注册文件无效：${error}`;
  }
}

function srvPreviewText(preview) {
  return `待上传 ${preview.upload_files} 个（${describe(preview.upload_bytes)}） · 待下载 ${preview.download_files} 个（${describe(preview.download_bytes)}） · 冲突保留两份 ${preview.conflict_files} · 内容一致 ${preview.unchanged_files} 个`;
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
  const recent = Array.isArray(task.recent_files) ? task.recent_files.slice(0, 5) : [];
  if (recent.length) {
    const box = document.createElement('div');
    box.className = 'srvRecent';
    for (const item of recent) {
      const line = document.createElement('div');
      line.className = 'srvRecentItem';
      const name = node('span', item.name);
      name.className = 'srvRecentName';
      name.title = item.name;
      const meta = node('span', `${describe(Number(item.size) || 0)} ${item.direction === 'down' ? '↓' : '↑'}`);
      meta.className = `srvRecentMeta ${item.direction === 'down' ? 'down' : 'up'}`;
      line.append(name, meta);
      box.append(line);
    }
    row.append(box);
  }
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
    if (task.migrated_from !== null) addBtn('回退迁移', 'srv-rollback', false, () => srvAction(task, 'rollback', '回退迁移'));
  } else if (task.busy) {
    addBtn('后台处理中…', 'srv-wait');
  } else {
    addBtn('预览差异', 'srv-preview', !task.previewed, () => srvAction(task, 'preview', '预览差异'));
    if (task.previewed) {
      const label = task.migrated_from !== null ? '确认迁移并同步' : (job.auto ? '确认并开启自动同步' : '确认并同步');
      addBtn(label, 'srv-confirm', true, () => srvAction(task, 'confirm', label));
      addBtn('取消预览', 'srv-cancel-preview', false, () => srvAction(task, 'cancel_preview', '取消预览'));
    } else if (task.initialized) {
      addBtn('启动自动同步', 'srv-start', true, () => srvAction(task, 'start', '启动自动同步'));
      addBtn('立即同步一次', 'srv-once', false, () => srvAction(task, 'once', '立即同步一次'));
    }
    if (task.migrated_from !== null) {
      addBtn('回退迁移', 'srv-rollback', false, () => srvAction(task, 'rollback', '回退迁移'));
    } else {
      addBtn('修改配置', 'srv-edit', false, () => {
        resetServerFormFields();
        srvEditingId = task.id;
        byId('srvName').value = job.name;
        byId('srvBundle').value = job.bundle_path;
        byId('local').value = job.local_root;
        byId('srvAuto').checked = job.auto;
        byId('srvPoll').value = String(job.poll_ms);
        inspectTypedBundle();
        changeServerView();
        byId('serverOptions').scrollIntoView({ block: 'nearest' });
      });
    }
    addBtn('移除任务', 'srv-remove', false, () => srvAction(task, 'remove', '移除任务'));
  }
  row.append(actions);
  return row;
}

async function srvAction(task, action, label) {
  let note = '';
  if (action === 'confirm') note = task.migrated_from !== null ? '开始按服务器高速引擎同步。同名不同内容会保留两份，旧任务保持暂停。' : '执行首次/后续同步并启用后台循环。';
  if (action === 'remove') note = '仅移除本高速任务及其索引，不删除两端文件；关联的旧任务仍保持暂停。';
  if (action === 'rollback') note = '停止并移除该高速任务，恢复旧任务配置（保持暂停，原同步基线未改动）。请核对后再手动启动旧任务。';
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
  if (!isServer()) return;
  try {
    const tasks = await invoke('list_server_tasks');
    if (!isServer()) return;
    const serialized = JSON.stringify(tasks);
    if (serialized !== lastSrvSerialized) {
      byId('serverTasks').replaceChildren(...tasks.map(srvRow));
      byId('srvCount').textContent = `${tasks.length} 项 · 自动运行 ${tasks.filter(t => t.auto_running).length}`;
      lastSrvSerialized = serialized;
    } else {
      // Keep live status line fresh during long running rounds.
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
byId('cancelSrvEdit').onclick = () => {
  resetServerFormFields();
  byId('local').value = '';
  changeServerView();
};

changeMode();
setupTheme();
loadDeviceName();
refreshTasks();
