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
const taskPolicy = '双端修改不同时，对端版本保留原名，本机版本按设备名另存到同一目录并同步。历史版本在 .hoping-sync-versions。';
let lastTasks = '';
let refreshVersion = 0;
let initialLoad = true;
let viewedId = null;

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
  const viewing = viewedId !== null;
  const offline = mode() === 'local' || (both() && byId('peer').value === 'local');
  const download = mode() === 'download';
  byId('taskOptions').hidden = byId('taskPanel').hidden = !both();
  byId('oneWay').hidden = byId('copy').hidden = both();
  for (const input of byId('taskOptions').querySelectorAll('input,select')) input.disabled = viewing || !both();
  for (const input of byId('settings').querySelectorAll('.path input, .path button')) input.disabled = viewing;
  byId('taskName').required = byId('interval').required = both();
  byId('scan').textContent = viewing ? '新建任务' : both() ? '保存任务' : '预览差异';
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
    byId('hint').textContent = viewing ? '已保存的任务配置（只读）。在下方任务列表中查看其他配置或执行同步。' :
      '新建任务 · ' + (offline ? '' : '多台电脑请填写同一 NAS 目录，各自选本机目录。rsync 通过 SSH 传输，自动同步需免交互认证。') + '默认恢复误删；各端请使用相同的删除策略。';
  }
  invalidate();
}

function showTask(task) {
  const job = task?.job;
  viewedId = task?.id ?? null;
  byId('taskName').value = job?.name ?? '';
  byId('interval').value = job?.minutes ?? byId('interval').defaultValue;
  byId('watch').checked = job?.watch ?? false;
  byId('propagate').checked = job?.delete_propagation ?? false;
  byId('local').value = job?.local ?? '';
  if (job) {
    byId('device').value = job.device;
    byId('peer').value = job.nas ? 'nas' : 'local';
    if (job.nas) {
      for (const field of ['host', 'user', 'port']) byId(field).value = job[field];
    }
  }
  changeMode();
  byId('other').value = job?.other ?? '';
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
  return `本机 → 对端 ${report.uploaded} · 对端 → 本机 ${report.downloaded} · ${describe(report.bytes)} · 冲突 ${report.conflicts} · 保护删除 ${report.protected_deletions} · 回收 ${report.recycled}`;
}

function paths(job) {
  return `${job.local} ⇄ ${job.nas ? `${job.user}@${job.host}:${job.port} ` : ''}${job.other}`;
}

async function saveTask() {
  const job = { ...readJob(), name: byId('taskName').value.trim(), device: byId('device').value.trim(), nas: byId('peer').value === 'nas',
    watch: byId('watch').checked, delete_propagation: byId('propagate').checked, minutes: Number(byId('interval').value) };
  if (job.delete_propagation && !await ask('开启删除传播？', `${paths(job)}\n单端删除会让对端未修改的文件从原路径消失，转入隐藏的 .hoping-sync-trash 目录。`)) return;
  byId('settings').disabled = true;
  try {
    const id = await invoke('save_task', { job });
    await refreshTasks(id);
    status('任务已保存，尚未同步。点击任务下方的「预览差异」核对操作。');
    byId('tasks').lastElementChild?.scrollIntoView({ block: 'nearest' });
  } catch (error) { status(String(error), true); }
  finally { byId('settings').disabled = false; }
}

async function taskAction(task, action, title) {
  const { job, id, report } = task;
  let note = '';
  if (action === 'sync') note = `执行全部预览操作（包括未展示的路径）。\n${reportText(report)}\n${taskPolicy}`;
  if (action === 'start') note = `每 ${job.minutes} 分钟自动同步，${job.watch ? '同时监听本机变化，' : ''}以后无需逐次确认。关闭窗口仍会运行，重新打开应用后继续。`;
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
  row.append(node('h2', `${job.name} · ${enabled ? '自动同步中' : '手动'} · 每 ${job.minutes} 分钟${job.watch ? ' + 监听' : ''} · ${job.delete_propagation ? '传播删除' : '删除保护'}`),
    node('small', `${job.device} · ${paths(job)}`), node('p', busy ? task.message : `${new Date(task.updated * 1000).toLocaleString()} · ${task.message}`));
  if (!busy && report) {
    row.append(node('strong', reportText(report)));
    if (report.messages.length) {
      const details = document.createElement('details');
      details.open = previewed || !!byId('tasks').querySelector(`[data-id="${task.id}"] details[open]`);
      details.append(node('summary', '操作明细'), node('div', report.messages.join('\n')));
      row.append(details);
    }
  }
  const actions = document.createElement('div');
  actions.className = 'actions';
  function button(label, action, primary = false) {
    const control = node('button', label);
    control.dataset.action = action;
    if (primary) control.className = 'primary';
    control.onclick = () => {
      if (action !== 'view') return taskAction(task, action, label);
      showTask(task);
      byId('taskOptions').scrollIntoView({ block: 'nearest' });
    };
    actions.append(control);
  }
  if (busy) button('停止并暂停', 'pause');
  else if (enabled) {
    button('立即同步', 'now', true);
    button('暂停', 'pause');
  } else {
    button('预览差异', 'preview', !previewed);
    if (previewed) {
      button('确认并立即同步', 'sync', true);
      button('取消预览', 'pause');
    } else if (initialized) button('启动自动同步', 'start');
    button('移除任务', 'remove');
  }
  button('查看配置', 'view');
  row.append(actions);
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
    else if (viewedId !== null && !tasks.some(task => task.id === viewedId)) showTask(null);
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

async function pick(input) {
  initialLoad = false;
  try {
    const path = await invoke('folder');
    if (path) { byId(input).value = path; invalidate(); }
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
  if (event.target.name === 'mode' && viewedId !== null) showTask(null);
  else if (event.target.name === 'mode' || event.target.id === 'peer') changeMode();
  else invalidate();
  if (event.target.name === 'mode' && both()) refreshTasks();
};
byId('pickLocal').onclick = () => pick('local');
byId('pickOther').onclick = () => pick('other');
byId('job').onsubmit = event => {
  event.preventDefault();
  if (!both()) run(false);
  else if (viewedId !== null) showTask(null);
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
changeMode();
refreshTasks();
